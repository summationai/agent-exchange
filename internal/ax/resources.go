package ax

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const resourcePeriod = 2 * time.Second
const resourceWindow = 10 * time.Second
const resourceCooldown = time.Minute
const resourceReportMethod = "ax.resource.report"
const resourcePausedCode = -32004

// Each helper remembers an observed cooldown even when the broker could not
// persist it, so its own reconnect loop observes the same deadline.
var localCooldowns = struct {
	sync.Mutex
	until map[string]int64
}{until: map[string]int64{}}

func rememberCooldown(dir string, until int64) {
	localCooldowns.Lock()
	defer localCooldowns.Unlock()
	localCooldowns.until[dir] = max(localCooldowns.until[dir], until)
}

type cpuBucket struct {
	Second int64 `json:"second"`
	CPU    int64 `json:"cpu_ns"`
}

// Only AX helper processes report their own CPU. No native child is sampled,
// signalled, or charged to this budget, and no PID registry can target a reused PID.
type resourceBudget struct {
	Started     int64         `json:"started"`
	Updated     int64         `json:"updated"`
	PausedUntil int64         `json:"paused_until"`
	Buckets     [10]cpuBucket `json:"buckets"`
}

type resourcePaused struct{ Until time.Time }

func (e *resourcePaused) Error() string {
	return "AX messaging paused until " + e.Until.Format(time.RFC3339) + " (shared CPU budget); coding sessions remain running"
}

func readBudget(dir string) (resourceBudget, error) {
	var s resourceBudget
	f, err := privateFile(filepath.Join(dir, "resource-budget.json"), syscall.O_RDONLY)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	defer f.Close()
	err = json.NewDecoder(io.LimitReader(f, 4096)).Decode(&s)
	return s, err
}

func resourcePause(dir string, now time.Time) error {
	localCooldowns.Lock()
	until := localCooldowns.until[dir]
	if until <= now.UnixMilli() {
		delete(localCooldowns.until, dir)
	}
	localCooldowns.Unlock()
	if until > now.UnixMilli() {
		return &resourcePaused{Until: time.UnixMilli(until)}
	}
	s, err := readBudget(dir)
	if err != nil {
		return fmt.Errorf("AX resource protection unavailable: %w", err)
	}
	if s.PausedUntil > now.UnixMilli() {
		return &resourcePaused{Until: time.UnixMilli(s.PausedUntil)}
	}
	return nil
}

func (s *resourceBudget) add(now time.Time, cpu time.Duration) bool {
	second := now.Unix()
	if s.Started == 0 || second < s.Updated || second-s.Updated > 10 {
		*s = resourceBudget{Started: second, PausedUntil: s.PausedUntil}
	}
	s.Updated = second
	if now.UnixMilli() < s.PausedUntil {
		return true
	}
	b := &s.Buckets[second%int64(len(s.Buckets))]
	if b.Second != second {
		*b = cpuBucket{Second: second}
	}
	b.CPU += int64(min(max(cpu, 0), resourceWindow))
	var total int64
	for _, bucket := range s.Buckets {
		if bucket.Second > second-10 && bucket.Second <= second {
			total += bucket.CPU
		}
	}
	if second-s.Started >= 10 && total >= int64(resourceWindow/2) {
		s.PausedUntil = now.Add(resourceCooldown).UnixMilli()
		s.Buckets = [10]cpuBucket{}
		s.Started = second + int64(resourceCooldown/time.Second)
		return true
	}
	return false
}

type resourceMonitor struct {
	mu         sync.Mutex
	budget     resourceBudget
	now        func() time.Time
	save       func(int64) error
	readFailed atomic.Bool
}

func (m *resourceMonitor) pausedUntil() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.budget.PausedUntil
}

func (m *resourceMonitor) pauseError() *rpcError {
	if until := m.pausedUntil(); until > m.now().UnixMilli() {
		pause := (&resourcePaused{Until: time.UnixMilli(until)}).Error()
		return &rpcError{Code: resourcePausedCode, Message: pause, Data: object{"paused_until_ms": until}}
	}
	if m.readFailed.Load() {
		return &rpcError{Code: -32000, Message: "AX messaging paused because its CPU cooldown file could not be read"}
	}
	return nil
}

func (m *resourceMonitor) observeCooldown(until int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if until > m.budget.PausedUntil {
		m.budget = resourceBudget{Started: until / 1000, PausedUntil: until}
	}
}

func (m *resourceMonitor) report(cpu time.Duration) int64 {
	m.mu.Lock()
	now := m.now()
	before := m.budget.PausedUntil
	if cpu > 0 {
		m.budget.add(now, cpu)
	}
	until := m.budget.PausedUntil
	m.mu.Unlock()
	if until > before && m.save != nil {
		go m.saveCooldown(until)
	}
	return until
}

func (m *resourceMonitor) saveCooldown(until int64) {
	warned := false
	for _, delay := range []time.Duration{0, time.Second, 5 * time.Second} {
		if delay != 0 {
			time.Sleep(delay)
		}
		if err := m.save(until); err != nil {
			if !warned {
				fmt.Fprintln(os.Stderr, "AX could not persist the CPU cooldown (active in memory):", err)
				warned = true
			}
			continue
		}
		return
	}
}

// Share the cooldown with restarts and older helpers. Ordinary samples never
// change this file. The legacy writer lock prevents overwriting a newer pause.
func writeResourceCooldown(dir string, until int64) error {
	lock, err := lockFile(filepath.Join(dir, "resource-budget.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	s, err := readBudget(dir)
	if err != nil || s.PausedUntil >= until {
		return err
	}
	path := filepath.Join(dir, "resource-budget.json")
	tmp := path + "." + randomID("")
	out, err := privateFile(tmp, syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	err = json.NewEncoder(out).Encode(resourceBudget{Started: until / 1000, PausedUntil: until})
	if err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	return err
}

func reportCPU(dir string, cpu time.Duration) (int64, error) {
	const timeout = 150 * time.Millisecond
	deadline := time.Now().Add(timeout)
	conn, err := net.DialTimeout("unix", socketPath(dir), timeout)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	if err = conn.SetDeadline(deadline); err != nil {
		return 0, err
	}
	if err = writeFrame(conn, packet{ID: raw(1), Method: resourceReportMethod, Params: raw(int64(cpu))}); err != nil {
		return 0, err
	}
	reply, err := readFrame(conn)
	if err != nil {
		return 0, err
	}
	if reply.Error != nil {
		return 0, reply.Error
	}
	var until int64
	err = json.Unmarshal(reply.Result, &until)
	return until, err
}

func processCPU() (time.Duration, error) {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		return 0, err
	}
	return time.Duration(r.Utime.Nano() + r.Stime.Nano()), nil
}

// pause only touches messaging. Hard stops never signal a parent or child.
func watchResources(ctx context.Context, dir string, pause func(), hardStop func()) func() {
	delay := resourcePeriod
	var retryAt time.Time
	return watchCPU(ctx, dir, pause, hardStop, true, func(now time.Time, cpu time.Duration) int64 {
		if now.Before(retryAt) {
			return 0
		}
		until, err := reportCPU(dir, cpu)
		if err != nil {
			retryAt = now.Add(delay)
			delay = min(delay*2, 10*time.Second)
		} else {
			delay = resourcePeriod
		}
		return until
	})
}

func watchCPU(ctx context.Context, dir string, pause, hardStop func(), localFallback bool, report func(time.Time, time.Duration) int64) func() {
	ctx, stop := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(resourcePeriod)
		defer t.Stop()
		watchResourceSamples(ctx, dir, pause, hardStop, t.C, processCPU, localFallback, report)
	}()
	return stop
}

func watchResourceSamples(ctx context.Context, dir string, pause, hardStop func(), ticks <-chan time.Time, readCPU func() (time.Duration, error), localFallback bool, report func(time.Time, time.Duration) int64) {
	var previous time.Duration
	var local resourceBudget
	var until int64
	wasPaused, warned := false, false
	hotSamples := 0
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticks:
			cpu, err := readCPU()
			if err != nil {
				continue
			}
			delta := max(cpu-previous, 0)
			previous = cpu
			s, readErr := readBudget(dir)
			// Never resend a sample whose shared receipt was lost. Keep the
			// local window across failed reports and subsequent recovery.
			until = max(until, s.PausedUntil, report(now, delta))
			if localFallback && until <= now.UnixMilli() {
				local.add(now, delta)
				until = max(until, local.PausedUntil)
			}
			paused := until > now.UnixMilli()
			if paused && wasPaused && delta >= resourcePeriod/2 {
				hotSamples++
			} else {
				hotSamples = 0
			}
			if paused {
				rememberCooldown(dir, until)
			}
			if paused || readErr != nil {
				pause()
				if !warned {
					if paused {
						fmt.Fprintln(os.Stderr, (&resourcePaused{Until: time.UnixMilli(until)}).Error())
					} else {
						fmt.Fprintln(os.Stderr, "AX could not read the CPU cooldown:", readErr)
					}
				}
				if hotSamples >= 2 && hardStop != nil {
					hardStop()
				}
			}
			wasPaused, warned = paused, paused || readErr != nil
		}
	}
}

func resourceStatus(dir string) string {
	if err := resourcePause(dir, time.Now()); err != nil {
		return err.Error()
	}
	if until, _ := reportCPU(dir, 0); until > time.Now().UnixMilli() {
		return (&resourcePaused{Until: time.UnixMilli(until)}).Error()
	}
	return "CPU protection: shared helper budget, 50% of one CPU over 10s, 60s cooldown. OS CPU quota: not configured."
}

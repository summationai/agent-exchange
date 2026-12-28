# Agent Exchange 0.9.1

## CPU watchdog

AX now aggregates CPU samples in the broker’s memory. The shared resource budget file is written only to persist a cooldown, eliminating continuous filesystem churn from routine sampling.

The running broker still enforces cooldowns when the disk is full. It logs the persistence failure once and backs off before retrying.

## Install and update

```sh
curl -fsSL https://useax.dev/install.sh | sh
```

Restart the AX broker and relaunch named sessions to load the new watchdog. Saved conversations and mail are preserved. Follow the [running-session update guide](https://useax.dev/docs/installation#updating-running-sessions).

# Background Scheduler Example

Demonstrates running periodic interval tasks and 6-field (second-precision) cron jobs with jitter, per-execution timeouts, overlap protection, and graceful in-flight job drain on shutdown.

## Packages Used

- `github.com/holligen/gmsf` — Service lifecycle & graceful shutdown
- `github.com/holligen/gmsf/scheduler` — `Scheduler`, declarative `JobConfig` (`AddJob`), and `AddCron`
- `github.com/holligen/gmsf/logging` — Structured `slog` logging

## Run

From the repository root:

```bash
go run ./examples/scheduler
```

## What It Runs

1. **`heartbeat` (`sched.AddJob`):** Fires immediately on startup (`WithRunImmediately()`) and every `2s` thereafter with up to `250ms` of random jitter (`MaxJitter`) and a `5s` per-run context deadline (`Timeout`). Returns a `*scheduler.Job` handle that can be bound directly to `config.Bind` for live schedule/pause hot-reloading.
2. **`minute-report` (`sched.AddCron`):** Fires at the top of every minute (`"0 * * * * *"`, 6-field cron with leading seconds) using `scheduler.SkipIfRunning` so slow runs never stack concurrently.

Press `Ctrl+C` to stop: the scheduler immediately halts future triggers and waits for any in-flight job execution to finish within the `15s` shutdown timeout.

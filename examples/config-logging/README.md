# Config & Logging Example

Demonstrates typed YAML/JSON configuration loading, environment variable overrides, and zero-scaffolding runtime hot-reloading across **all** `logging.Config` parameters and a custom worker component.

## Packages Used

- `github.com/holligen/gmsf` — Service lifecycle kernel
- `github.com/holligen/gmsf/config` — `Load`, `SetLogger`, `Bind`, `NewSection`, `WarnImmutable`
- `github.com/holligen/gmsf/logging` — Structured `log/slog` logger with full `Reconfigure(logging.Config)` & pure-Go file rotation

## Run

From the repository root:

```bash
go run ./examples/config-logging
```

Pass a custom config path or override any field via `GMSF_*` environment variables (precedence: **defaults → file → env**):

```bash
GMSF_LOG_LEVEL=debug GMSF_HEARTBEAT=500ms go run ./examples/config-logging -config=examples/config-logging/config.yaml
```

## Try Live Hot-Reloading

While the process is running, edit and save [`config.yaml`](./config.yaml):

1. **Change worker cadence:** Update `heartbeat: 2s` → `heartbeat: 500ms`. `heartbeatWorker.Reconfigure` resets the live ticker immediately.
2. **Reconfigure logging outputs & formats:**
   - Set `log.level: debug` and `log.add_source: true`.
   - Switch `log.console.format: text` → `json`.
   - Enable file logging (`log.file.enabled: true`) and tune `log.file.rotation.*` (`max_size_mb`, `max_backups`, `compress`).
   All changes apply atomically in-place without restarting the process.
3. **Edit an immutable field:** Change `service_name` and observe the structured `WARN` emitted by `config.WarnImmutable`.
4. **Test last-known-good safety:** Set `log.console.format: invalid` or `heartbeat: -1s` and save. `config.Manager` logs the validation failure and continues running with the previous valid configuration.

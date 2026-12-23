# Native OS-Service Example

Demonstrates how a single compiled `gmsf` binary runs interactively in a terminal **and** acts as its own native daemon installer and controller on Linux (`systemd` + `sd_notify`), Windows (Service Control Manager), and macOS (`launchd`).

## Packages Used

- `github.com/holligen/gmsf` — `WithName`, `WithDisplayName`, `WithDescription`, `WithStartup`, `Builder`
- `github.com/holligen/gmsf/osservice` — Host detection (`IsInteractive`) and built-in `-service` CLI management
- `github.com/holligen/gmsf/logging` — Structured `slog` logging

## Run Interactively

From the repository root:

```bash
# Auto-detects interactive terminal session
go run ./examples/os-service -env=dev

# Force foreground console mode (bypasses SCM / systemd / launchd integration)
go run ./examples/os-service -env=dev -service=run
```

## Install & Control as a Native OS Daemon

Compile the binary first:

```bash
go build -o bin/gmsf-demo-svc ./examples/os-service
```

Manage the OS service (requires elevated privileges for system-level daemon registration):

```bash
# Install and persist application flags (-env=prod) into the OS service definition
sudo ./bin/gmsf-demo-svc -env=prod -service=install

# Start, inspect, stop, and remove the service
sudo ./bin/gmsf-demo-svc -service=start
sudo ./bin/gmsf-demo-svc -service=status
sudo ./bin/gmsf-demo-svc -service=stop
sudo ./bin/gmsf-demo-svc -service=uninstall
```

## Key Pattern: Deferred Setup with `gmsf.WithStartup`

Application flag parsing (`b.Args()`, with `-service` already stripped), logger creation, and component assembly live inside `gmsf.WithStartup`. When you run `-service=install` or `-service=status`, `svc.Run` executes the management command and exits cleanly without running application startup code.

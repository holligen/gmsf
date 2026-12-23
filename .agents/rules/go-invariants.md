---
trigger: glob
globs: "**/*.go, **/go.mod"
---

# gmsf Go Engineering Invariants

- **Module & Toolchain:** Single root `go.mod` (`github.com/holligen/gmsf`, `go 1.27`). Never add nested `go.mod` files.
- **Pure Go / Zero CGO:** Never import CGO-dependent packages. All code must cross-compile cleanly via `CGO_ENABLED=0 GOOS=linux|windows|darwin go build ./...`. (Keep default host CGO enabled when running `go test -race ./...`.)
- **Standard Errors Only:** Use standard Go `error` values, `fmt.Errorf("context: %w", err)`, `errors.Is`, and `errors.As`. Do not introduce a custom framework error struct or error-code taxonomy.
- **Explicit Wiring & Small Interfaces:** Use functional options (`With...`), narrow consumer-defined interfaces, and `context.Context` as the first parameter on blocking/I/O methods. No reflection DI containers and no mutable package-level globals.
- **Goroutine Lifecycle Discipline:** Every background goroutine spawned in `Start(ctx)` must terminate and be joined before `Stop(ctx)` returns (or when `ctx` expires).
- **Logging:** Accept or derive `*slog.Logger` (with dynamic level via `*slog.LevelVar`); never write unstructured output to `fmt.Println` or global `log.Printf` in library packages.

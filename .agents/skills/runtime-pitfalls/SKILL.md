---
name: runtime-pitfalls
description: >-
  Distilled Go stdlib, franz-go, and OS-service runtime pitfalls for gmsf
  (ServeMux r.Pattern across WithContext, DST-safe time.Date cron stepping,
  franz-go Err0/CommitRecords semantics, and Windows SCM / systemd nuances).
  Load when editing scheduler, transport/*, observability, or osservice.
---

# Runtime Pitfalls & Library Quirks (`gmsf`)

- **Verified Context:** `go 1.27.4`, `github.com/twmb/franz-go v1.22.4`, `golang.org/x/sys v0.48.0` (`2026-12-22`).

## 1. `net/http`: `ServeMux` `r.Pattern` & `ServeTLS` HTTP/2 ALPN
- **`r.Pattern` across `r.WithContext`:** `http.ServeMux.ServeHTTP` mutates `r.Pattern` only on the innermost `*http.Request` passed directly to it. Outer middleware (e.g. `observability.HTTPMiddleware`) will see `req.Pattern == ""` if any inner middleware (like `middleware.Timeout`) calls `r.WithContext`. Propagate the matched pattern back via a context-stored `*string` holder (`observability.SetMatchedRoute`), and never fall back to raw `r.URL.Path` in Prometheus labels.
- **HTTP/2 with dynamic TLS:** Wrapping `tls.NewListener(ln, tlsCfg)` manually and calling `srv.Serve(ln)` skips `net/http`'s ALPN `"h2"` setup. Pass the raw TCP `net.Listener` to `srv.ServeTLS(ln, "", "")` with `srv.TLSConfig.GetCertificate` set so both HTTP/2 and live cert hot-reload work.
- **gRPC `GetConfigForClient` ALPN & Interceptor Order (`transport/grpc`):** When returning a dynamically reloaded `*tls.Config` from `tls.Config.GetConfigForClient`, include `"h2"` in `NextProtos` and watch `ClientCAFile` alongside cert/key files. Always place `Recovery*Interceptor` **innermost** (after custom `WithUnaryInterceptors` / `WithStreamInterceptors`) so metrics and tracing interceptors observe the recovered `codes.Internal` error.
- **`log/slog` `WithGroup` + Swappable Handlers (`logging`):** `slog.Logger.With(...)` / `WithGroup(...)` eagerly invokes `Handler().WithAttrs` / `WithGroup` and caches the returned `slog.Handler` on the child `*slog.Logger`. To hot-reload underlying outputs/formats across existing child loggers, record the `[]handlerOp` derivation chain on a wrapper handler and lazily replay it when the root handler generation advances; note that any attributes added to `slog.Record` inside `Handle` are automatically nested under active `WithGroup` scopes.

## 2. `time.Date` DST Monotonicity (`scheduler`)
- During **spring-forward** gaps (e.g. `02:00` doesn't exist), `time.Date(..., 2, 0, ...)` normalizes *backward* to `01:00`, causing `t.Hour()+1` loops to hang indefinitely.
- During **fall-back** repeated hours, `time.Date` always chooses the *first* (DST) occurrence, rewinding ~1 hour into the past when called during the second (standard-time) hour.
- **Pattern:** Step hours, minutes, and seconds monotonically with `t.Add(...)` and guard day/month `time.Date` jumps with `for !next.After(t) || sameUnit { next = next.Add(...) }`.

## 3. `twmb/franz-go`: `Fetches.Err0` & Offset Watermarks (`transport/kafka`)
- `fetches.Err0()` inspects only fetch `[0]`, topic `[0]`, partition `[0]` and includes informational auto-recovering errors (`*kgo.ErrDataLoss`, `*kgo.ErrGroupSession`) and retryable `*kerr.Error`. Check `pollCtx.Err()` and `fetches.IsClientClosed()` first, then classify all errors via `fetches.EachError`.
- Committing offset `N+1` commits all offsets `<= N` on that `(topic, partition)`. With concurrent workers, track a per-partition contiguous offset watermark, serialize `CommitRecords` under a per-partition commit mutex with a monotonic `lastCommitted` guard so preempted goroutines cannot regress offsets, pause/rewind failed partitions (`PauseFetchPartitions` + `SetOffsets` + `ResumeFetchPartitions`), and purge revoked partitions via `kgo.OnPartitionsRevoked` / `OnPartitionsLost`.

## 4. `osservice`: `systemd` & Windows SCM
- **`systemd` units:** `ExecStart=` supports C-style double quotes, expands `%` specifiers (`%%`), and expands `$VAR`/`${VAR}` even inside double quotes (`$$`). `WorkingDirectory=` (`systemd.exec(5)`) does **not** unquote `"..."` strings—never wrap paths with spaces in literal quotes, reject leading `-`/`~`, and strip trailing `\` on single-line fields so `systemd.syntax(7)` cannot join directives. Verify `$WATCHDOG_PID` matches `os.Getpid()` before honoring `$WATCHDOG_USEC`.
- **Windows SCM (`x/sys/windows/svc`):** Serialize `svc.Interrogate` status writes under the same mutex as `Ready`/`Stopping`, populate `WaitHint`/`CheckPoint` on `StartPending`/`StopPending`, return `(true, 1)` (`ERROR_SERVICE_SPECIFIC_ERROR`) on service errors rather than `(false, 1)` (`ERROR_INVALID_FUNCTION`), and fail fast if `os.Chdir(WorkingDirectory)` fails when `!IsInteractive()`.

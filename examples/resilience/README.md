# Resilience Example

Demonstrates composing `gmsf`'s pure-Go token-bucket `RateLimiter`, `CircuitBreaker`, and exponential-backoff `Retryer` around an HTTP endpoint.

## Packages Used

- `github.com/holligen/gmsf` — Service lifecycle kernel
- `github.com/holligen/gmsf/resilience` — `NewRateLimiter`, `NewCircuitBreaker`, `NewRetryer` (all backed by pure-data hot-reloadable `Config` structs)
- `github.com/holligen/gmsf/transport/http`, `github.com/holligen/gmsf/middleware`, `github.com/holligen/gmsf/health`, `github.com/holligen/gmsf/logging`

## Run

From the repository root (listens on `:8080`):

```bash
go run ./examples/resilience
```

## Try It Out

```bash
# 1. Normal request (succeeds on attempt 1)
curl -s http://localhost:8080/api/work

# 2. Simulate transient upstream failures (?flaky=1 fails the first attempt on every 3rd call,
#    which Retryer automatically recovers via exponential backoff)
curl -s "http://localhost:8080/api/work?flaky=1"
curl -s "http://localhost:8080/api/work?flaky=1"
curl -s "http://localhost:8080/api/work?flaky=1"
# -> {"attempts":2,"breaker":"closed","status":"ok"}

# 3. Exhaust the 20-request rate-limit burst to trigger 429 Too Many Requests
for i in $(seq 1 25); do
  curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8080/api/work
done
```

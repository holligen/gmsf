# gRPC Server Example

Demonstrates running a gRPC server alongside an HTTP server under one `gmsf` lifecycle, sharing a single `health.Registry` across HTTP (`/healthz`, `/readyz`) and standard gRPC health checking (`grpc.health.v1`) with server reflection enabled.

## Packages Used

- `github.com/holligen/gmsf` — Multi-component startup & reverse-order graceful drain
- `github.com/holligen/gmsf/transport/grpc` — gRPC server with unary/stream interceptors, `grpc.health.v1`, and reflection
- `github.com/holligen/gmsf/transport/http` — Companion HTTP probe server
- `github.com/holligen/gmsf/health` — Unified readiness/liveness state machine
- `github.com/holligen/gmsf/middleware` & `github.com/holligen/gmsf/logging`

## Run

From the repository root (HTTP on `:8080`, gRPC on `:9090`):

```bash
go run ./examples/grpc-server
```

## Inspect HTTP & gRPC Endpoints

```bash
# HTTP readiness probe
curl -s http://localhost:8080/readyz

# List gRPC services via server reflection (requires grpcurl)
grpcurl -plaintext localhost:9090 list

# Query standard grpc.health.v1.Health/Check
grpcurl -plaintext localhost:9090 grpc.health.v1.Health/Check
```

## Registering Your Own Protobuf Services

Register generated gRPC handlers on `grpcSrv.GRPCServer()` prior to calling `svc.Run(ctx)`:

```go
pb.RegisterGreeterServer(grpcSrv.GRPCServer(), &greeterImpl{})
```

Built-in unary and stream interceptors automatically attach/validate `x-request-id` metadata, emit structured `slog` RPC logs, and recover handler panics into `codes.Internal`.

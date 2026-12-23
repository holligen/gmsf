package grpc

import (
	"context"
	"time"

	"github.com/holligen/gmsf/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

const defaultHealthWatchInterval = 500 * time.Millisecond

// healthAdapter bridges a gmsf health.Registry to the standard grpc.health.v1.HealthServer.
type healthAdapter struct {
	grpc_health_v1.UnimplementedHealthServer
	registry      *health.Registry
	watchInterval time.Duration
}

func newHealthAdapter(reg *health.Registry) *healthAdapter {
	return &healthAdapter{
		registry:      reg,
		watchInterval: defaultHealthWatchInterval,
	}
}

func (h *healthAdapter) evaluate(ctx context.Context, service string) grpc_health_v1.HealthCheckResponse_ServingStatus {
	if h.registry == nil {
		return grpc_health_v1.HealthCheckResponse_SERVING
	}
	var ok bool
	if service == "liveness" {
		_, ok = h.registry.CheckLiveness(ctx)
	} else {
		_, ok = h.registry.CheckReadiness(ctx)
	}
	if ok {
		return grpc_health_v1.HealthCheckResponse_SERVING
	}
	return grpc_health_v1.HealthCheckResponse_NOT_SERVING
}

func (h *healthAdapter) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{
		Status: h.evaluate(ctx, req.GetService()),
	}, nil
}

func (h *healthAdapter) Watch(req *grpc_health_v1.HealthCheckRequest, stream grpc_health_v1.Health_WatchServer) error {
	ctx := stream.Context()
	last := h.evaluate(ctx, req.GetService())
	if err := stream.Send(&grpc_health_v1.HealthCheckResponse{Status: last}); err != nil {
		return err
	}

	ticker := time.NewTicker(h.watchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			cur := h.evaluate(ctx, req.GetService())
			if cur != last {
				last = cur
				if err := stream.Send(&grpc_health_v1.HealthCheckResponse{Status: cur}); err != nil {
					return err
				}
			}
		}
	}
}

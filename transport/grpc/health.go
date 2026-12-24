package grpc

import (
	"context"
	"time"

	"github.com/holligen/gmsf/health"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const defaultHealthWatchInterval = 500 * time.Millisecond

// healthAdapter bridges a gmsf health.Registry to the standard grpc.health.v1.HealthServer.
type healthAdapter struct {
	grpc_health_v1.UnimplementedHealthServer
	registry       *health.Registry
	isKnownService func(string) bool
	watchInterval  time.Duration
}

func newHealthAdapter(reg *health.Registry, isKnownService func(string) bool) *healthAdapter {
	return &healthAdapter{
		registry:       reg,
		isKnownService: isKnownService,
		watchInterval:  defaultHealthWatchInterval,
	}
}

func (h *healthAdapter) isRecognized(service string) bool {
	switch service {
	case "", "readiness", "liveness":
		return true
	}
	if h.isKnownService != nil && h.isKnownService(service) {
		return true
	}
	return false
}

func (h *healthAdapter) evaluate(ctx context.Context, service string) (grpc_health_v1.HealthCheckResponse_ServingStatus, bool) {
	if !h.isRecognized(service) {
		return grpc_health_v1.HealthCheckResponse_SERVICE_UNKNOWN, false
	}
	if h.registry == nil {
		return grpc_health_v1.HealthCheckResponse_SERVING, true
	}
	var ok bool
	if service == "liveness" {
		_, ok = h.registry.CheckLiveness(ctx)
	} else {
		_, ok = h.registry.CheckReadiness(ctx)
	}
	if ok {
		return grpc_health_v1.HealthCheckResponse_SERVING, true
	}
	return grpc_health_v1.HealthCheckResponse_NOT_SERVING, true
}

func (h *healthAdapter) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	st, known := h.evaluate(ctx, req.GetService())
	if !known {
		return nil, status.Errorf(codes.NotFound, "unknown service %q", req.GetService())
	}
	return &grpc_health_v1.HealthCheckResponse{Status: st}, nil
}

func (h *healthAdapter) Watch(req *grpc_health_v1.HealthCheckRequest, stream grpc_health_v1.Health_WatchServer) error {
	ctx := stream.Context()
	last, _ := h.evaluate(ctx, req.GetService())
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
			cur, _ := h.evaluate(ctx, req.GetService())
			if cur != last {
				last = cur
				if err := stream.Send(&grpc_health_v1.HealthCheckResponse{Status: cur}); err != nil {
					return err
				}
			}
		}
	}
}

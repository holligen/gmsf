package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/middleware"
	grpctransport "github.com/holligen/gmsf/transport/grpc"
	httptransport "github.com/holligen/gmsf/transport/http"
)

func main() {
	log, err := logging.New(logging.DefaultConfig())
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Close() }()

	// Shared health registry drives both HTTP /healthz+/readyz and gRPC grpc.health.v1.
	healthReg := health.New()

	httpCfg := httptransport.DefaultConfig()
	httpCfg.Addr = ":8080"
	httpSrv, err := httptransport.New(
		httpCfg,
		httptransport.WithLogger(log.Slog()),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.AccessLog(log.Slog()),
			middleware.Recovery(log.Slog()),
		),
	)
	if err != nil {
		log.Slog().Error("failed to initialize http server", "error", err)
		os.Exit(1)
	}
	healthReg.RegisterRoutes(httpSrv.Mux())

	grpcCfg := grpctransport.DefaultConfig()
	grpcCfg.Addr = ":9090"
	grpcSrv, err := grpctransport.New(
		grpcCfg,
		grpctransport.WithLogger(log.Slog()),
		grpctransport.WithHealth(healthReg),
		grpctransport.WithReflection(true),
	)
	if err != nil {
		log.Slog().Error("failed to initialize grpc server", "error", err)
		os.Exit(1)
	}
	// Register your protobuf services here, e.g.:
	// pb.RegisterGreeterServer(grpcSrv.GRPCServer(), &greeterImpl{})

	svc := gmsf.New(
		gmsf.WithName("grpc-server-demo"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithHealth(healthReg),
		gmsf.WithDrainDelay(2*time.Second),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(httpSrv, grpcSrv),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

package grpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"github.com/holligen/gmsf/logging"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// DefaultRequestIDMetadataKey is the default gRPC metadata key inspected and set for request IDs.
const DefaultRequestIDMetadataKey = "x-request-id"

const maxRequestIDLen = 128

type requestIDCtxKey struct{}

// RequestIDFromContext returns the gRPC request ID stored in ctx, or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDCtxKey{}).(string)
	return id
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

// RequestIDUnaryInterceptor ensures every unary RPC has a correlation ID,
// reusing incoming metadata[key] if present or generating a random 128-bit hex ID.
// The ID is sent back in response header metadata and attached to ctx and slog.
func RequestIDUnaryInterceptor(key string) grpc.UnaryServerInterceptor {
	mdKey := normalizeMDKey(key)
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = attachRequestID(ctx, mdKey)
		return handler(ctx, req)
	}
}

// RequestIDStreamInterceptor ensures every streaming RPC has a correlation ID,
// propagating it via wrapped grpc.ServerStream.Context() and response headers.
func RequestIDStreamInterceptor(key string) grpc.StreamServerInterceptor {
	mdKey := normalizeMDKey(key)
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := attachRequestID(ss.Context(), mdKey)
		return handler(srv, &wrappedServerStream{ServerStream: ss, ctx: ctx})
	}
}

func normalizeMDKey(key string) string {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return DefaultRequestIDMetadataKey
	}
	return k
}

func attachRequestID(ctx context.Context, mdKey string) context.Context {
	var id string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(mdKey); len(vals) > 0 && isValidRequestID(vals[0]) {
			id = vals[0]
		}
	}
	if id == "" {
		id = generateRequestID()
	}
	_ = grpc.SetHeader(ctx, metadata.Pairs(mdKey, id))
	ctx = context.WithValue(ctx, requestIDCtxKey{}, id)
	ctx = logging.WithAttrs(ctx, slog.String("request_id", id))
	return ctx
}

func isValidRequestID(id string) bool {
	if len(id) == 0 || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().UTC().Format("20060102150405.000000000")))
	}
	return hex.EncodeToString(b[:])
}

// RecoveryUnaryInterceptor catches panics in unary handlers, logs the stack trace,
// and returns codes.Internal.
func RecoveryUnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if rec := recover(); rec != nil {
				logPanic(ctx, logger, info.FullMethod, "unary", rec)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// RecoveryStreamInterceptor catches panics in stream handlers, logs the stack trace,
// and returns codes.Internal.
func RecoveryStreamInterceptor(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				logPanic(ss.Context(), logger, info.FullMethod, "stream", rec)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(srv, ss)
	}
}

func logPanic(ctx context.Context, logger *slog.Logger, method, rpcType string, rec any) {
	log := logger
	if log == nil {
		log = logging.FromContext(ctx)
	}
	log.ErrorContext(
		ctx,
		"grpc handler panic recovered",
		"rpc_type", rpcType,
		"method", method,
		"panic", rec,
		"stack", string(debug.Stack()),
	)
}

// LoggingUnaryInterceptor emits a structured slog record after each unary RPC completes.
func LoggingUnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logRPC(ctx, logger, info.FullMethod, "unary", time.Since(start), err)
		return resp, err
	}
}

// LoggingStreamInterceptor emits a structured slog record after each streaming RPC completes.
func LoggingStreamInterceptor(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		logRPC(ss.Context(), logger, info.FullMethod, "stream", time.Since(start), err)
		return err
	}
}

func logRPC(ctx context.Context, logger *slog.Logger, method, rpcType string, dur time.Duration, err error) {
	log := logger
	if log == nil {
		log = logging.FromContext(ctx)
	}

	code := status.Code(err)
	attrs := []any{
		"rpc_type", rpcType,
		"method", method,
		"code", code.String(),
		"duration_ms", dur.Milliseconds(),
	}
	if id := RequestIDFromContext(ctx); id != "" && !logging.HandlesContextAttrs(log) {
		attrs = append(attrs, "request_id", id)
	}
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		attrs = append(attrs, "peer", p.Addr.String())
	}
	if err != nil {
		attrs = append(attrs, "error", err.Error())
	}

	switch code {
	case codes.OK, codes.Canceled:
		log.InfoContext(ctx, "grpc request", attrs...)
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable, codes.DeadlineExceeded:
		log.ErrorContext(ctx, "grpc request", attrs...)
	default:
		log.WarnContext(ctx, "grpc request", attrs...)
	}
}

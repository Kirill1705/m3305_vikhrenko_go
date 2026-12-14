package observe

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccode "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const rpcCode = "rpc.grpc.status_code"

type carrier struct{ metadata.MD }

func (c carrier) Get(key string) string {
	values := c.MD.Get(key)
	if len(values) > 0 {
		return values[0]
	}
	return ""
}

func (c carrier) Set(key, value string) { c.MD.Set(key, value) }

func (c carrier) Keys() []string {
	keys := make([]string, 0, len(c.MD))
	for key := range c.MD {
		keys = append(keys, key)
	}
	return keys
}

type Server struct {
	logger   *slog.Logger
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewServer(logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Server, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC server histogram: %w", err)
	}
	return &Server{logger: logger, tracer: tracer, duration: duration}, nil
}

func (s *Server) start(ctx context.Context, method string) (context.Context, trace.Span) {
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = propagation.TraceContext{}.Extract(ctx, carrier{md})
	return s.tracer.Start(ctx, strings.TrimPrefix(method, "/"), trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("rpc.method", method)))
}

func (s *Server) finish(ctx context.Context, span trace.Span, method string, started time.Time, err *error) {
	defer span.End()
	level := slog.LevelInfo
	var stack []byte
	if recovered := recover(); recovered != nil {
		*err = status.Error(grpccode.Internal, "internal server error")
		stack = debug.Stack()
		span.RecordError(fmt.Errorf("panic: %v", recovered))
	}
	code := status.Code(*err)
	if code == grpccode.Internal || code == grpccode.Unavailable || code == grpccode.DataLoss {
		level = slog.LevelError
	}
	elapsed := time.Since(started).Seconds()
	span.SetAttributes(attribute.Int64(rpcCode, int64(code)))
	if *err != nil {
		span.SetStatus(codes.Error, code.String())
		span.RecordError(*err)
	}
	s.duration.Record(ctx, elapsed, metric.WithAttributes(attribute.String("rpc.method", method),
		attribute.Int64(rpcCode, int64(code))))
	if stack != nil {
		s.logger.Log(ctx, level, "gRPC request handled", "method", method, "code", code.String(),
			"duration_seconds", elapsed, "stack", string(stack))
		return
	}
	if cause := errors.Unwrap(*err); cause != nil && code == grpccode.Internal {
		s.logger.Log(ctx, level, "gRPC request handled", "method", method, "code", code.String(),
			"duration_seconds", elapsed, "error", cause)
		return
	}
	s.logger.Log(ctx, level, "gRPC request handled", "method", method, "code", code.String(), "duration_seconds", elapsed)
}

func (s *Server) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
	ctx, span := s.start(ctx, info.FullMethod)
	defer s.finish(ctx, span, info.FullMethod, time.Now(), &err)
	return next(ctx, req)
}

type streamContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (stream streamContext) Context() context.Context { return stream.ctx }

func (s *Server) Stream(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
	ctx, span := s.start(stream.Context(), info.FullMethod)
	defer s.finish(ctx, span, info.FullMethod, time.Now(), &err)
	return next(service, streamContext{ServerStream: stream, ctx: ctx})
}

func Client(tracer trace.Tracer, meter metric.Meter) (grpc.UnaryClientInterceptor, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC client histogram: %w", err)
	}
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := tracer.Start(ctx, strings.TrimPrefix(method, "/"), trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		start := time.Now()
		md, _ := metadata.FromOutgoingContext(ctx)
		if md == nil {
			md = metadata.MD{}
		}
		propagation.TraceContext{}.Inject(ctx, carrier{md})
		err := next(metadata.NewOutgoingContext(ctx, md), method, req, reply, conn, opts...)
		code := status.Code(err)
		attrs := []attribute.KeyValue{attribute.String("rpc.method", method), attribute.Int64(rpcCode, int64(code))}
		span.SetAttributes(attrs...)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, code.String())
		}
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
		return err
	}, nil
}

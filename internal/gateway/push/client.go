package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
	pushv1 "github.com/Kirill1705/m3305_vikhrenko_go/internal/generated/push/v1"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
)

const operation = "push.send"

var (
	errCircuitOpen = errors.New("push circuit breaker is open")
	errThrottled   = errors.New("push rate limit reached")
)

type Client struct {
	conn           *grpc.ClientConn
	stub           pushv1.PushServiceClient
	timeout        time.Duration
	attemptTimeout time.Duration
	retry          retry.Policy
	limiter        *tokenBucket
	breaker        *breaker
	decisions      metric.Int64Counter
}

func New(positions config.Positions, resilience config.Resilience, observe grpc.UnaryClientInterceptor, meter metric.Meter, logger *slog.Logger) (*Client, error) {
	policy, err := retry.New(resilience.Backoff, meter, logger, operation)
	if err != nil {
		return nil, err
	}
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, fmt.Errorf("create rate limit counter: %w", err)
	}
	transitions, err := meter.Int64Counter("tripgo.circuitbreaker.transitions")
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker counter: %w", err)
	}
	conn, err := grpc.NewClient(positions.PushAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(observe))
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Client{
		conn: conn, stub: pushv1.NewPushServiceClient(conn), timeout: positions.PushTimeout,
		attemptTimeout: resilience.PushAttemptTimeout, retry: policy, decisions: decisions,
		limiter: newTokenBucket(resilience.PushRPS, resilience.PushBurst, time.Now()),
		breaker: newBreaker(BreakerSettings{
			Failures: resilience.BreakerFailures, OpenFor: resilience.BreakerOpenFor,
			ProbeSuccesses: resilience.BreakerProbeSuccesses,
		}, transitions),
	}, nil
}

func (client *Client) RequestPosition(ctx context.Context, trip domain.StaleTrip) error {
	ctx, cancel := context.WithTimeout(ctx, client.timeout)
	defer cancel()
	id, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request ID: %w", err)
	}
	req := &pushv1.SendPushRequest{
		RequestId: id.String(), RecipientId: trip.DriverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": trip.TripID.String()},
	}
	var after *time.Duration
	err = client.retry.Do(ctx, func() error {
		var callErr error
		after, callErr = client.send(ctx, req)
		return callErr
	}, func(err error) retry.Decision {
		return retry.Decision{Retry: retryable(err), After: after}
	})
	if err != nil {
		return fmt.Errorf("send position request: %w", err)
	}
	return nil
}

func (client *Client) send(ctx context.Context, req *pushv1.SendPushRequest) (*time.Duration, error) {
	generation, ok := client.breaker.allow(ctx, time.Now())
	if !ok {
		return nil, errCircuitOpen
	}
	result := ignored
	defer func() { client.breaker.complete(ctx, time.Now(), generation, result) }()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !client.limiter.allow(time.Now()) {
		client.countDecision(ctx, "throttled")
		return nil, errThrottled
	}
	client.countDecision(ctx, "allowed")

	attempt, cancel := context.WithTimeout(ctx, client.attemptTimeout)
	defer cancel()
	var header metadata.MD
	var trailer metadata.MD
	_, err := client.stub.SendPush(attempt, req, grpc.Header(&header), grpc.Trailer(&trailer))
	result = classifyAttempt(ctx, err)
	if status.Code(err) == codes.ResourceExhausted {
		return retryAfter(time.Now(), header, trailer), err
	}
	return nil, err
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Unavailable, codes.ResourceExhausted, codes.Internal:
		return true
	default:
		return errors.Is(err, context.DeadlineExceeded)
	}
}

func classifyAttempt(ctx context.Context, err error) attemptResult {
	switch {
	case err == nil:
		return reached
	case errors.Is(ctx.Err(), context.Canceled) || status.Code(err) == codes.Canceled:
		return ignored
	case retryable(err):
		return failed
	default:
		return reached
	}
}

func retryAfter(now time.Time, metadataSets ...metadata.MD) *time.Duration {
	for _, md := range metadataSets {
		for _, raw := range md.Get("retry-after") {
			value := strings.TrimSpace(raw)
			if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
				delay := time.Duration(min(seconds, uint64(math.MaxInt64/int64(time.Second)))) * time.Second
				return &delay
			}
			if date, err := http.ParseTime(value); err == nil {
				delay := max(0, date.Sub(now))
				return &delay
			}
		}
	}
	return nil
}

func (client *Client) countDecision(ctx context.Context, result string) {
	client.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("result", result)))
}

func (client *Client) Close() error { return client.conn.Close() }

package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
	"github.com/Kirill1705/m3305_vikhrenko_go/internal/infra/retry"
)

const destination = "messaging.destination.name"

type headers struct{ record *kgo.Record }

func (h headers) Get(key string) string {
	for _, header := range h.record.Headers {
		if strings.EqualFold(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

func (h headers) Set(key, value string) {
	for index := range h.record.Headers {
		if strings.EqualFold(h.record.Headers[index].Key, key) {
			h.record.Headers[index].Value = []byte(value)
			return
		}
	}
	h.record.Headers = append(h.record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h headers) Keys() []string {
	keys := make([]string, 0, len(h.record.Headers))
	for _, header := range h.record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}

func Extract(ctx context.Context, record *kgo.Record) context.Context {
	return propagation.TraceContext{}.Extract(ctx, headers{record})
}

type Publisher struct {
	client         *kgo.Client
	timeout        time.Duration
	attemptTimeout time.Duration
	retry          retry.Policy
	tracer         trace.Tracer
	duration       metric.Float64Histogram
}

func NewPublisher(cfg config.Messaging, resilience config.Resilience, tracer trace.Tracer, meter metric.Meter, logger *slog.Logger) (*Publisher, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish histogram: %w", err)
	}
	policy, err := retry.New(resilience.Backoff, meter, logger, "kafka.publish")
	if err != nil {
		return nil, err
	}
	attemptTimeout := resilience.BrokerAttemptTimeout
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(attemptTimeout), kgo.ProduceRequestTimeout(attemptTimeout),
		kgo.RequestTimeoutOverhead(attemptTimeout))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Publisher{client: client, timeout: cfg.Timeout, attemptTimeout: attemptTimeout, retry: policy, tracer: tracer, duration: duration}, nil
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	attr := attribute.String(destination, record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attr))
	defer span.End()
	started := time.Now()
	err := p.retry.Do(ctx, func() error { return p.publishAttempt(ctx, record) }, kafkaRetry)
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attr))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Kafka publish failed")
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}

func (p *Publisher) publishAttempt(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.attemptTimeout)
	defer cancel()
	attempt := *record
	attempt.Key = slices.Clone(record.Key)
	attempt.Value = slices.Clone(record.Value)
	attempt.Headers = slices.Clone(record.Headers)
	for i := range attempt.Headers {
		attempt.Headers[i].Value = slices.Clone(attempt.Headers[i].Value)
	}
	propagation.TraceContext{}.Inject(ctx, headers{&attempt})
	result := make(chan error, 1)
	p.client.Produce(ctx, &attempt, func(_ *kgo.Record, err error) { result <- err })
	select {
	case err := <-result:
		if err == nil {
			*record = attempt
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func kafkaRetry(err error) retry.Decision {
	_, networkError := errors.AsType[net.Error](err)
	return retry.Decision{Retry: kerr.IsRetriable(err) || networkError ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries)}
}

func (p *Publisher) Close() { p.client.Close() }

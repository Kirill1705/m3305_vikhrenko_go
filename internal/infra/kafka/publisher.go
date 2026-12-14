package kafka

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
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
	client   *kgo.Client
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewPublisher(brokers []string, timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (*Publisher, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish histogram: %w", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(timeout), kgo.ProduceRequestTimeout(timeout))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Publisher{client: client, timeout: timeout, tracer: tracer, duration: duration}, nil
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	attr := attribute.String(destination, record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attr))
	defer span.End()
	propagation.TraceContext{}.Inject(ctx, headers{record})
	started := time.Now()
	err := p.client.ProduceSync(ctx, record).FirstErr()
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attr))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "Kafka publish failed")
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}

func (p *Publisher) Close() { p.client.Close() }

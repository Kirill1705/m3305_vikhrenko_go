package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"go.opentelemetry.io/otel/metric"
)

func (p *Publisher) ObserveLag(meter metric.Meter, group, topic string) error {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return fmt.Errorf("create consumer lag gauge: %w", err)
	}
	admin := kadm.NewClient(p.client)
	_, err = meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, p.timeout)
		defer cancel()
		lags, err := admin.Lag(ctx, group)
		if err != nil {
			return nil
		}
		lag, found := lags[group]
		if !found || lag.Error() != nil {
			return nil
		}
		var total int64
		for _, partition := range lag.Lag[topic] {
			if partition.Err != nil {
				return nil
			}
			total += partition.Lag
		}
		if len(lag.Lag[topic]) > 0 {
			observer.ObserveInt64(gauge, total)
		}
		return nil
	}, gauge)
	return err
}

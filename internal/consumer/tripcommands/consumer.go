package tripcommands

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/Kirill1705/m3305_vikhrenko_go/internal/config"
)

const (
	batchSize   = 16
	maxWorkers  = 4
	brokerPause = 250 * time.Millisecond
)

type Consumer struct {
	client  *kgo.Client
	handler handler
	timeout time.Duration

	stopPoll context.CancelFunc
	stopWork context.CancelFunc
	done     chan struct{}
}

func New(cfg config.Messaging, creator tripCreator, writer publisher, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Consumer, error) {
	total, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("create commands counter: %w", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.CommandsTopic), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{
		client: client, timeout: cfg.Timeout,
		handler: handler{creator: creator, publisher: writer, topic: cfg.DLQTopic, logger: logger, tracer: tracer, total: total},
	}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	workCtx, stopWork := context.WithCancel(ctx)
	pollCtx, stopPoll := context.WithCancel(workCtx)
	c.stopWork = stopWork
	c.stopPoll = stopPoll
	c.done = make(chan struct{})
	go c.run(pollCtx, workCtx)
}

func (c *Consumer) Stop(ctx context.Context) error {
	if c.done == nil {
		c.client.CloseAllowingRebalance()
		return nil
	}
	c.stopPoll()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.stopWork()
		return ctx.Err()
	}
}

func (c *Consumer) run(pollCtx, workCtx context.Context) {
	defer close(c.done)
	defer c.stopWork()
	defer c.stopPoll()
	defer c.client.CloseAllowingRebalance()

	for pollCtx.Err() == nil {
		fetches := c.client.PollRecords(pollCtx, batchSize)
		if fetches.IsClientClosed() {
			return
		}
		if !c.pollBatch(pollCtx, workCtx, fetches) {
			timer := time.NewTimer(brokerPause)
			select {
			case <-timer.C:
			case <-pollCtx.Done():
			}
			timer.Stop()
		}
	}
}

type partitionBatch struct {
	records []*kgo.Record
	handled int
}

func (c *Consumer) pollBatch(pollCtx, workCtx context.Context, fetches kgo.Fetches) bool {
	defer c.client.AllowRebalance()
	fetchErrors := fetches.Errors()
	for _, failure := range fetchErrors {
		if pollCtx.Err() == nil {
			c.handler.logger.WarnContext(pollCtx, "Kafka poll failed", "topic", failure.Topic, "error", failure.Err)
		}
	}
	byPartition := make(map[int32][]*kgo.Record)
	fetches.EachRecord(func(record *kgo.Record) {
		byPartition[record.Partition] = append(byPartition[record.Partition], record)
	})
	partitions := make([]partitionBatch, 0, len(byPartition))
	for _, records := range byPartition {
		slices.SortFunc(records, func(a, b *kgo.Record) int { return cmp.Compare(a.Offset, b.Offset) })
		partitions = append(partitions, partitionBatch{records: records})
	}
	c.processPartitions(pollCtx, workCtx, partitions)
	return c.commit(workCtx, partitions) && len(fetchErrors) == 0
}

func (c *Consumer) processPartitions(pollCtx, workCtx context.Context, partitions []partitionBatch) {
	var workers sync.WaitGroup
	count := min(maxWorkers, len(partitions))
	for index := range count {
		workers.Go(func() {
			for step := index; step < len(partitions); step += count {
				c.processPartition(pollCtx, workCtx, &partitions[step])
			}
		})
	}
	workers.Wait()
}

func (c *Consumer) processPartition(pollCtx, workCtx context.Context, partition *partitionBatch) {
	for _, record := range partition.records {
		if pollCtx.Err() != nil {
			return
		}
		if err := c.handler.handle(workCtx, record); err != nil {
			c.handler.logger.ErrorContext(workCtx, "command offset left uncommitted",
				"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err)
			return
		}
		partition.handled++
	}
}

func (c *Consumer) commit(ctx context.Context, partitions []partitionBatch) bool {
	last := make([]*kgo.Record, 0, len(partitions))
	for _, partition := range partitions {
		if partition.handled > 0 {
			last = append(last, partition.records[partition.handled-1])
		}
	}

	var commitErr error
	if len(last) > 0 {
		commitCtx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		commitErr = c.client.CommitRecords(commitCtx, last...)
		if commitErr != nil {
			c.handler.logger.WarnContext(ctx, "commit Kafka offsets failed", "error", commitErr)
		}
	}
	rewind := make(map[string]map[int32]kgo.EpochOffset)
	for _, partition := range partitions {
		first := partition.handled
		if commitErr != nil {
			first = 0
		}
		if first < len(partition.records) {
			record := partition.records[first]
			if rewind[record.Topic] == nil {
				rewind[record.Topic] = make(map[int32]kgo.EpochOffset)
			}
			rewind[record.Topic][record.Partition] = kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
		}
	}
	c.client.SetOffsets(rewind)
	return len(rewind) == 0
}

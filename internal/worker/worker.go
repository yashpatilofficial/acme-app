// Package worker consumes item.created, records an audit row per item (idempotently) and sends
// events it cannot process to item.dlq with the reason in a header. Offsets are committed only
// after a batch is fully handled, so a crash replays rather than loses events.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpatilofficial/acme-app/internal/events"
	"github.com/yashpatilofficial/acme-app/internal/store"
)

// Auditor persists processed events; *store.Store implements it.
type Auditor interface {
	RecordAudit(ctx context.Context, it store.Item, producer string) (bool, error)
}

// RecordProducer is the subset of *kgo.Client used to dead-letter events.
type RecordProducer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

type Worker struct {
	client *kgo.Client
	dlq    RecordProducer
	admin  *kadm.Client
	group  string
	audit  Auditor
	log    *slog.Logger

	processed *prometheus.CounterVec
	lag       prometheus.Gauge
}

// NewForTest builds a Worker without a Kafka client (Handle only).
func NewForTest(dlq RecordProducer, audit Auditor, log *slog.Logger, reg prometheus.Registerer) *Worker {
	w := New(nil, "test", audit, log, reg)
	w.dlq = dlq
	return w
}

func New(client *kgo.Client, group string, audit Auditor, log *slog.Logger, reg prometheus.Registerer) *Worker {
	w := &Worker{
		client: client, dlq: client, admin: kadm.NewClient(client), group: group, audit: audit, log: log,
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "acme_worker_events_total",
			Help: "Events handled, by result: stored, duplicate, dead_lettered.",
		}, []string{"result"}),
		lag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "acme_worker_consumer_lag",
			Help: "Total consumer-group lag on item.created (messages).",
		}),
	}
	reg.MustRegister(w.processed, w.lag)
	return w
}

// Handle processes one record. It returns an error only for failures worth retrying (DB/Kafka down);
// bad payloads are dead-lettered and treated as handled.
func (w *Worker) Handle(ctx context.Context, rec *kgo.Record) error {
	ev, err := events.Decode(rec.Value)
	if err != nil {
		return w.deadLetter(ctx, rec, err)
	}
	inserted, err := w.audit.RecordAudit(ctx, store.Item{
		ID: ev.ID, Name: ev.Name, Quantity: ev.Quantity, CreatedAt: ev.CreatedAt,
	}, ev.Producer)
	if err != nil {
		return fmt.Errorf("record audit for item %d: %w", ev.ID, err)
	}
	if inserted {
		w.processed.WithLabelValues("stored").Inc()
	} else {
		w.processed.WithLabelValues("duplicate").Inc()
	}
	return nil
}

func (w *Worker) deadLetter(ctx context.Context, rec *kgo.Record, reason error) error {
	dlq := &kgo.Record{
		Topic: events.TopicItemDLQ,
		Key:   rec.Key,
		Value: rec.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(reason.Error())},
			{Key: "source-topic", Value: []byte(rec.Topic)},
			{Key: "source-partition", Value: []byte(fmt.Sprint(rec.Partition))},
			{Key: "source-offset", Value: []byte(fmt.Sprint(rec.Offset))},
		},
	}
	if err := w.dlq.ProduceSync(ctx, dlq).FirstErr(); err != nil {
		return fmt.Errorf("produce to DLQ: %w", err)
	}
	w.processed.WithLabelValues("dead_lettered").Inc()
	w.log.Warn("dead-lettered event", "partition", rec.Partition, "offset", rec.Offset, "reason", reason)
	return nil
}

// Run polls until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	go w.trackLag(ctx)
	// With BlockRebalanceOnPoll, leaving the group on shutdown waits for this; never exit holding it.
	defer w.client.AllowRebalance()
	for {
		fetches := w.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				w.log.Error("fetch", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
			}
			time.Sleep(time.Second)
			continue
		}

		var failed error
		fetches.EachRecord(func(rec *kgo.Record) {
			if failed != nil {
				return
			}
			failed = w.Handle(ctx, rec)
		})
		if failed != nil {
			// Do not commit: the batch is re-delivered after the group rebalances or we restart.
			w.log.Error("batch failed, will retry", "err", failed)
			if errors.Is(failed, context.Canceled) {
				return nil
			}
			time.Sleep(2 * time.Second)
			w.client.AllowRebalance()
			continue
		}
		if err := w.client.CommitUncommittedOffsets(ctx); err != nil {
			w.log.Error("commit offsets", "err", err)
		}
		w.client.AllowRebalance()
	}
}

func (w *Worker) trackLag(ctx context.Context) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			lags, err := w.admin.Lag(ctx, w.group)
			if err != nil {
				w.log.Debug("lag lookup", "err", err)
				continue
			}
			var total int64
			for _, gl := range lags {
				for topic, parts := range gl.Lag {
					if topic != events.TopicItemCreated {
						continue
					}
					for _, p := range parts {
						if p.Lag > 0 {
							total += p.Lag
						}
					}
				}
			}
			w.lag.Set(float64(total))
		}
	}
}

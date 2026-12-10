package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpatilofficial/acme-app/internal/store"
)

type fakeAudit struct {
	seen map[int64]bool
	err  error
}

func (f *fakeAudit) RecordAudit(_ context.Context, it store.Item, _ string) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	if f.seen[it.ID] {
		return false, nil
	}
	f.seen[it.ID] = true
	return true, nil
}

type fakeDLQ struct{ records []*kgo.Record }

func (f *fakeDLQ) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.records = append(f.records, rs...)
	out := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		out = append(out, kgo.ProduceResult{Record: r})
	}
	return out
}

const good = `{"schema_version":1,"id":5,"name":"probe","quantity":1,"created_at":"2026-01-02T03:04:05Z","producer":"acme-api@t"}`

func newWorker(a *fakeAudit, d *fakeDLQ) *Worker {
	return NewForTest(d, a, slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry())
}

func TestHandleStoresOnceAndCountsDuplicates(t *testing.T) {
	a, d := &fakeAudit{seen: map[int64]bool{}}, &fakeDLQ{}
	w := newWorker(a, d)
	rec := &kgo.Record{Topic: "item.created", Value: []byte(good)}

	for i := 0; i < 2; i++ {
		if err := w.Handle(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	if got := testutil.ToFloat64(w.processed.WithLabelValues("stored")); got != 1 {
		t.Fatalf("stored=%v", got)
	}
	if got := testutil.ToFloat64(w.processed.WithLabelValues("duplicate")); got != 1 {
		t.Fatalf("duplicate=%v", got)
	}
	if len(d.records) != 0 {
		t.Fatalf("valid event must not be dead-lettered")
	}
}

func TestHandleDeadLettersInvalidEvents(t *testing.T) {
	a, d := &fakeAudit{seen: map[int64]bool{}}, &fakeDLQ{}
	w := newWorker(a, d)
	rec := &kgo.Record{Topic: "item.created", Partition: 2, Offset: 9, Value: []byte(`{"schema_version":1,"id":0}`)}

	if err := w.Handle(context.Background(), rec); err != nil {
		t.Fatalf("invalid payload must be handled, got %v", err)
	}
	if len(d.records) != 1 || d.records[0].Topic != "item.dlq" {
		t.Fatalf("expected one DLQ record, got %v", d.records)
	}
	headers := map[string]string{}
	for _, h := range d.records[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["source-offset"] != "9" || headers["source-partition"] != "2" || headers["error"] == "" {
		t.Fatalf("DLQ headers incomplete: %v", headers)
	}
}

func TestHandleReturnsRetryableErrorWhenDatabaseFails(t *testing.T) {
	w := newWorker(&fakeAudit{err: errors.New("db down")}, &fakeDLQ{})
	if err := w.Handle(context.Background(), &kgo.Record{Value: []byte(good)}); err == nil {
		t.Fatal("database failure must be returned so the batch is retried, not committed")
	}
}

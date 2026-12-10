// End-to-end test of the event flow against real PostgreSQL and Redpanda (Kafka API) containers:
// POST /items -> items row -> item.created -> worker -> item_audit row; bad events -> item.dlq.
package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpatilofficial/acme-app/internal/events"
	"github.com/yashpatilofficial/acme-app/internal/httpapi"
	"github.com/yashpatilofficial/acme-app/internal/store"
	"github.com/yashpatilofficial/acme-app/internal/worker"
)

func TestItemFlow(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test needs Docker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	log := slog.New(slog.NewTextHandler(testWriter(t), &slog.HandlerOptions{Level: slog.LevelDebug}))

	pg, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("acme"), tcpostgres.WithUsername("acme"), tcpostgres.WithPassword("acme"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.Terminate(context.Background()) })
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v24.3.6", redpanda.WithAutoCreateTopics())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rp.Terminate(context.Background()) })
	broker, err := rp.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}

	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := kadm.NewClient(admin).CreateTopics(ctx, 1, 1, nil, events.TopicItemCreated, events.TopicItemDLQ); err != nil {
		t.Fatal(err)
	}

	// Each service gets its own schema set, as in the real deployment (separate databases).
	apiDB, err := store.Open(ctx, dsn, "api")
	if err != nil {
		t.Fatal(err)
	}
	defer apiDB.Close()
	workerDB, err := store.Open(ctx, dsn, "worker")
	if err != nil {
		t.Fatal(err)
	}
	defer workerDB.Close()

	producer, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	api := httpapi.New(apiDB, &events.Producer{Client: producer, Producer: "acme-api@it"}, "it", log, prometheus.NewRegistry())
	srv := httptest.NewServer(api.Router())
	defer srv.Close()

	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker),
		kgo.ConsumerGroup("acme-worker-it"), kgo.ConsumeTopics(events.TopicItemCreated),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	wctx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	go func() { _ = worker.New(consumer, "acme-worker-it", workerDB, log, prometheus.NewRegistry()).Run(wctx) }()

	// Happy path: the API call ends up as an audit row written by the worker.
	resp, err := http.Post(srv.URL+"/items", "application/json", strings.NewReader(`{"name":"probe","quantity":3}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /items: %d", resp.StatusCode)
	}
	waitFor(t, 60*time.Second, func() bool {
		n, err := workerDB.CountAudit(ctx)
		return err == nil && n == 1
	}, "audit row written by worker")

	// Poison message: must land in the DLQ, and must not block later events.
	if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.TopicItemCreated, Value: []byte(`{"schema_version":1}`)}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	dlq, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(events.TopicItemDLQ),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer dlq.Close()
	pctx, pcancel := context.WithTimeout(ctx, 60*time.Second)
	defer pcancel()
	fetches := dlq.PollRecords(pctx, 1)
	if fetches.NumRecords() != 1 {
		t.Fatalf("expected 1 DLQ record, got %d (errors: %v)", fetches.NumRecords(), fetches.Errors())
	}

	resp, err = http.Post(srv.URL+"/items", "application/json", strings.NewReader(`{"name":"after-poison","quantity":1}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	waitFor(t, 60*time.Second, func() bool {
		n, err := workerDB.CountAudit(ctx)
		return err == nil && n == 2
	}, "worker keeps processing after a poison message")
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

type tw struct{ t *testing.T }

func (w tw) Write(p []byte) (int, error) { w.t.Log(strings.TrimSpace(string(p))); return len(p), nil }

func testWriter(t *testing.T) io.Writer { return tw{t} }

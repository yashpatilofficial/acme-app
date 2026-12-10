// acme-api: HTTP items API. Writes to PostgreSQL, then publishes item.created to Kafka.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/yashpatilofficial/acme-app/internal/config"
	"github.com/yashpatilofficial/acme-app/internal/events"
	"github.com/yashpatilofficial/acme-app/internal/httpapi"
	"github.com/yashpatilofficial/acme-app/internal/store"
	"github.com/yashpatilofficial/acme-app/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("acme-api exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load("acme-api")
	if err != nil {
		return err
	}
	log := telemetry.NewLogger(cfg.Service, cfg.Version, cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, cfg.DatabaseURL, "api")
	if err != nil {
		return err
	}
	defer db.Close()

	opts, err := events.ClientOptions(ctx, cfg.KafkaBrokers, cfg.KafkaAuth)
	if err != nil {
		return err
	}
	kc, err := kgo.NewClient(append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))...)
	if err != nil {
		return err
	}
	defer kc.Close()

	reg := telemetry.NewRegistry(cfg.Service, cfg.Version)
	api := httpapi.New(db, &events.Producer{Client: kc, Producer: cfg.Service + "@" + cfg.Version}, cfg.Version, log, reg)

	appSrv := &http.Server{Addr: cfg.HTTPAddr, Handler: api.Router(), ReadHeaderTimeout: 5 * time.Second}
	adminSrv := telemetry.AdminServer(cfg.AdminAddr, reg, db.Ping)

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return telemetry.Serve(gctx, appSrv, cfg.ShutdownGrace, log) })
	g.Go(func() error { return telemetry.Serve(gctx, adminSrv, cfg.ShutdownGrace, log) })
	log.Info("started")
	return g.Wait()
}

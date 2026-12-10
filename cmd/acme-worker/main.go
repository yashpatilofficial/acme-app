// acme-worker: consumes item.created, writes an audit row per item, dead-letters bad events.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/yashpatilofficial/acme-app/internal/config"
	"github.com/yashpatilofficial/acme-app/internal/events"
	"github.com/yashpatilofficial/acme-app/internal/store"
	"github.com/yashpatilofficial/acme-app/internal/telemetry"
	"github.com/yashpatilofficial/acme-app/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("acme-worker exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load("acme-worker")
	if err != nil {
		return err
	}
	log := telemetry.NewLogger(cfg.Service, cfg.Version, cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, cfg.DatabaseURL, "worker")
	if err != nil {
		return err
	}
	defer db.Close()

	opts, err := events.ClientOptions(ctx, cfg.KafkaBrokers, cfg.KafkaAuth)
	if err != nil {
		return err
	}
	kc, err := kgo.NewClient(append(opts,
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(events.TopicItemCreated),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)...)
	if err != nil {
		return err
	}
	defer kc.Close()

	reg := telemetry.NewRegistry(cfg.Service, cfg.Version)
	w := worker.New(kc, cfg.ConsumerGroup, db, log, reg)
	adminSrv := telemetry.AdminServer(cfg.AdminAddr, reg, func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		return kc.Ping(ctx)
	})

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return w.Run(gctx) })
	g.Go(func() error { return telemetry.Serve(gctx, adminSrv, cfg.ShutdownGrace, log) })
	log.Info("started", "group", cfg.ConsumerGroup)
	return g.Wait()
}

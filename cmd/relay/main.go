package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres"
	redisadapter "github.com/farhanalimohammadi/GO-WebHook/internal/adapters/redis"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/relay"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/buildinfo"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/clock"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/lifecycle"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

const serviceName = "webhook-relay"

func main() {
	os.Exit(mainExit())
}

func mainExit() int {
	healthcheck := flag.Bool("healthcheck", false, "probe local admin /healthz endpoint and exit")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *healthcheck {
		cfg, err := config.Load[config.BaseConfig]()
		if err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck config error: %v\n", err)
			return 1
		}
		if err = lifecycle.RunHealthcheck(ctx, cfg.AdminAddr); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			return 1
		}
		return 0
	}

	if err := run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "%s exited with error: %v\n", serviceName, err)
		return 1
	}
	return 0
}

func run(ctx context.Context) error {
	cfg, err := config.Load[config.RelayConfig]()
	if err != nil {
		return err
	}

	log := logger.New(logger.Options{
		Service: serviceName,
		Env:     cfg.Base.Env,
		Level:   cfg.Base.LogLevel,
	})

	info := buildinfo.Get(serviceName)
	log.Info("booting service",
		slog.String("version", info.Version),
		slog.String("commit", info.GitCommit),
		slog.String("build_time", info.BuildTime),
		slog.String("admin_addr", cfg.Base.AdminAddr),
		slog.Int("batch_size", cfg.BatchSize),
		slog.Int("stream_shards", cfg.Stream.ShardCount),
	)

	pgPool, err := postgres.NewPool(ctx, cfg.Postgres)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}

	rdb := redisadapter.NewClient(cfg.Redis)
	if err = redisadapter.HealthCheck(ctx, rdb); err != nil {
		pgPool.Close()
		_ = rdb.Close()
		return fmt.Errorf("connect redis: %w", err)
	}

	streamClient := redisadapter.NewStreamClient(rdb, cfg.Stream)
	if err = streamClient.EnsureGroups(ctx); err != nil {
		pgPool.Close()
		_ = rdb.Close()
		return fmt.Errorf("ensure redis stream groups: %w", err)
	}

	relaySvc := relay.NewService(relay.Config{
		Tx:             postgres.NewTxManager(pgPool),
		Outbox:         postgres.NewOutboxRepo(pgPool),
		Producer:       streamClient,
		Clock:          clock.NewReal(),
		Logger:         log,
		BatchSize:      cfg.BatchSize,
		MinPollWait:    cfg.MinPollWait,
		MaxPollWait:    cfg.MaxPollWait,
		PublishTimeout: cfg.PublishTimeout,
	})

	mgr := lifecycle.NewManager(serviceName, cfg.Base.AdminAddr, cfg.Base.ShutdownTimeout, log)

	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "postgres",
		Fn:        func(c context.Context) error { return postgres.HealthCheck(c, pgPool) },
	})
	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "redis",
		Fn:        func(c context.Context) error { return redisadapter.HealthCheck(c, rdb) },
	})

	// LIFO teardown: Redis closes first, PostgreSQL last, strictly after relay draining completes.
	mgr.AddCleanup("postgres-pool", func(_ context.Context) error {
		pgPool.Close()
		return nil
	})
	mgr.AddCleanup("redis-client", func(_ context.Context) error {
		return rdb.Close()
	})

	mgr.AddRunner("outbox-relay", relaySvc.Run)

	return mgr.Run(ctx)
}

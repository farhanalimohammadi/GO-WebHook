package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/buildinfo"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/lifecycle"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

const serviceName = "webhook-scheduler"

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
	cfg, err := config.Load[config.SchedulerConfig]()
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
		slog.Duration("retry_poll_interval", cfg.RetryPollInterval),
	)

	mgr := lifecycle.NewManager(serviceName, cfg.Base.AdminAddr, cfg.Base.ShutdownTimeout, log)

	// Phase 0 steel-thread runner: replaced in Phase 4 with Retry Mover, PG Reconciler & Partition Manager.
	mgr.AddRunner("scheduler-standby", func(intakeCtx context.Context, _ context.Context) error {
		<-intakeCtx.Done()
		return nil
	})

	return mgr.Run(ctx)
}

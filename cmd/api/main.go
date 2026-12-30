package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/httpapi"
	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres"
	redisadapter "github.com/farhanalimohammadi/GO-WebHook/internal/adapters/redis"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/ingest"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/buildinfo"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/clock"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/crypto"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/id"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/lifecycle"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

const serviceName = "webhook-api"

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
	cfg, err := config.Load[config.APIConfig]()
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
		slog.String("http_addr", cfg.HTTP.Addr),
		slog.String("admin_addr", cfg.Base.AdminAddr),
	)

	cipher, err := crypto.NewAESCipherFromHex(cfg.Crypto.SigningMasterKeyHex.Value())
	if err != nil {
		return fmt.Errorf("init signing secret cipher: %w", err)
	}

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

	// Wire repositories and adapters.
	txMgr := postgres.NewTxManager(pgPool)
	tenantRepo := postgres.NewTenantRepo(pgPool)
	endpointRepo := postgres.NewEndpointRepo(pgPool)
	eventRepo := postgres.NewEventRepo(pgPool)
	deliveryRepo := postgres.NewDeliveryRepo(pgPool)
	outboxRepo := postgres.NewOutboxRepo(pgPool)

	idemCache := redisadapter.NewIdempotencyCache(rdb)
	configBus := redisadapter.NewConfigBus(rdb)
	clk := clock.NewReal()
	idGen := id.NewUUIDv7()

	// Wire application services.
	ingestSvc := ingest.NewService(ingest.Config{
		Tx:             txMgr,
		Events:         eventRepo,
		Endpoints:      endpointRepo,
		Deliveries:     deliveryRepo,
		Outbox:         outboxRepo,
		IdemCache:      idemCache,
		Clock:          clk,
		IDGen:          idGen,
		Logger:         log,
		IdempotencyTTL: cfg.IdempotencyTTL,
	})

	cpSvc := controlplane.NewService(controlplane.Config{
		Tx:                txMgr,
		Tenants:           tenantRepo,
		Endpoints:         endpointRepo,
		Deliveries:        deliveryRepo,
		Outbox:            outboxRepo,
		Cipher:            cipher,
		ConfigBus:         configBus,
		Clock:             clk,
		IDGen:             idGen,
		Logger:            log,
		AllowInsecureHTTP: cfg.AllowInsecureHTTPEndpoints,
	})

	router := httpapi.NewRouter(httpapi.RouterConfig{
		Ingest:       ingestSvc,
		ControlPlane: cpSvc,
		IDGen:        idGen,
		Logger:       log,
		AdminAPIKey:  cfg.AdminAPIKey,
		MaxBodyBytes: cfg.HTTP.MaxBodyBytes,
	})

	httpSrv := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           router,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
	}

	mgr := lifecycle.NewManager(serviceName, cfg.Base.AdminAddr, cfg.Base.ShutdownTimeout, log)

	// Readiness checks executed concurrently on GET /readyz.
	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "postgres",
		Fn:        func(c context.Context) error { return postgres.HealthCheck(c, pgPool) },
	})
	mgr.AddHealthChecker(lifecycle.HealthCheckFunc{
		CheckName: "redis",
		Fn:        func(c context.Context) error { return redisadapter.HealthCheck(c, rdb) },
	})

	// Cleanup hooks run in LIFO order after HTTP draining completes (Redis closes first, Postgres last).
	mgr.AddCleanup("postgres-pool", func(_ context.Context) error {
		pgPool.Close()
		return nil
	})
	mgr.AddCleanup("redis-client", func(_ context.Context) error {
		return rdb.Close()
	})

	mgr.AddRunner("http-api", func(intakeCtx context.Context, workCtx context.Context) error {
		lc := net.ListenConfig{}
		ln, listenErr := lc.Listen(intakeCtx, "tcp", cfg.HTTP.Addr)
		if listenErr != nil {
			return fmt.Errorf("listen %s: %w", cfg.HTTP.Addr, listenErr)
		}
		log.Info("http api server listening", slog.String("addr", ln.Addr().String()))

		serveErrCh := make(chan error, 1)
		go func() {
			if sErr := httpSrv.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
				serveErrCh <- sErr
				return
			}
			serveErrCh <- nil
		}()

		select {
		case sErr := <-serveErrCh:
			return sErr
		case <-intakeCtx.Done():
			log.Info("draining in-flight http api requests")
			if sdErr := httpSrv.Shutdown(workCtx); sdErr != nil && !errors.Is(sdErr, http.ErrServerClosed) {
				return fmt.Errorf("shutdown http api server: %w", sdErr)
			}
			return <-serveErrCh
		}
	})

	return mgr.Run(ctx)
}

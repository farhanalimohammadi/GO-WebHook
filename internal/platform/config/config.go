package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

// Validator is implemented by every composable configuration block.
type Validator interface {
	Validate() error
}

// Load parses environment variables into T and runs Fail-Fast aggregated validation.
func Load[T Validator]() (T, error) {
	var cfg T
	if err := env.Parse(&cfg); err != nil {
		return cfg, fmt.Errorf("parse environment config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf("validate config: %w", err)
	}
	return cfg, nil
}

// LoadFromMap parses config from an explicit map (useful in deterministic unit tests).
func LoadFromMap[T Validator](envMap map[string]string) (T, error) {
	var cfg T
	opts := env.Options{Environment: envMap}
	if err := env.ParseWithOptions(&cfg, opts); err != nil {
		return cfg, fmt.Errorf("parse environment config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf("validate config: %w", err)
	}
	return cfg, nil
}

// BaseConfig holds settings common to all 4 service binaries.
type BaseConfig struct {
	Env             string        `env:"APP_ENV" envDefault:"dev"`
	LogLevel        string        `env:"LOG_LEVEL" envDefault:"info"`
	AdminAddr       string        `env:"ADMIN_ADDR" envDefault:":9090"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"30s"`
}

func (c BaseConfig) Validate() error {
	var errs []error

	switch strings.ToLower(c.Env) {
	case "dev", "staging", "prod", "test":
	default:
		errs = append(errs, fmt.Errorf("APP_ENV must be one of dev|staging|prod|test, got %q", c.Env))
	}

	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("LOG_LEVEL must be one of debug|info|warn|error, got %q", c.LogLevel))
	}

	if strings.TrimSpace(c.AdminAddr) == "" {
		errs = append(errs, errors.New("ADMIN_ADDR must not be empty"))
	}
	if c.ShutdownTimeout <= 0 {
		errs = append(errs, fmt.Errorf("SHUTDOWN_TIMEOUT must be > 0, got %s", c.ShutdownTimeout))
	}

	return errors.Join(errs...)
}

// PostgresConfig holds PostgreSQL connection pool parameters.
type PostgresConfig struct {
	DSN             Secret        `env:"POSTGRES_DSN" envDefault:"postgres://webhook:webhook@localhost:5432/webhook?sslmode=disable"`
	MaxConns        int32         `env:"POSTGRES_MAX_CONNS" envDefault:"20"`
	MinConns        int32         `env:"POSTGRES_MIN_CONNS" envDefault:"2"`
	MaxConnLifetime time.Duration `env:"POSTGRES_MAX_CONN_LIFETIME" envDefault:"30m"`
	MaxConnIdleTime time.Duration `env:"POSTGRES_MAX_CONN_IDLE_TIME" envDefault:"5m"`
}

func (c PostgresConfig) Validate() error {
	var errs []error
	if c.DSN.IsEmpty() {
		errs = append(errs, errors.New("POSTGRES_DSN must not be empty"))
	}
	if c.MaxConns <= 0 {
		errs = append(errs, fmt.Errorf("POSTGRES_MAX_CONNS must be > 0, got %d", c.MaxConns))
	}
	if c.MinConns < 0 {
		errs = append(errs, fmt.Errorf("POSTGRES_MIN_CONNS must be >= 0, got %d", c.MinConns))
	}
	if c.MaxConns > 0 && c.MinConns > c.MaxConns {
		errs = append(errs, fmt.Errorf("POSTGRES_MIN_CONNS (%d) must be <= POSTGRES_MAX_CONNS (%d)", c.MinConns, c.MaxConns))
	}
	if c.MaxConnLifetime <= 0 {
		errs = append(errs, fmt.Errorf("POSTGRES_MAX_CONN_LIFETIME must be > 0, got %s", c.MaxConnLifetime))
	}
	if c.MaxConnIdleTime <= 0 {
		errs = append(errs, fmt.Errorf("POSTGRES_MAX_CONN_IDLE_TIME must be > 0, got %s", c.MaxConnIdleTime))
	}
	return errors.Join(errs...)
}

// RedisConfig holds Redis client parameters.
type RedisConfig struct {
	Addr     string `env:"REDIS_ADDR" envDefault:"localhost:6379"`
	Password Secret `env:"REDIS_PASSWORD"`
	DB       int    `env:"REDIS_DB" envDefault:"0"`
	PoolSize int    `env:"REDIS_POOL_SIZE" envDefault:"20"`
}

func (c RedisConfig) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Addr) == "" {
		errs = append(errs, errors.New("REDIS_ADDR must not be empty"))
	}
	if c.DB < 0 || c.DB > 15 {
		errs = append(errs, fmt.Errorf("REDIS_DB must be between 0 and 15, got %d", c.DB))
	}
	if c.PoolSize <= 0 {
		errs = append(errs, fmt.Errorf("REDIS_POOL_SIZE must be > 0, got %d", c.PoolSize))
	}
	return errors.Join(errs...)
}

// CryptoConfig holds encryption-at-rest parameters for HMAC signing secrets.
type CryptoConfig struct {
	// SigningMasterKeyHex is a 64-character hex-encoded 32-byte AES-256-GCM key.
	SigningMasterKeyHex Secret `env:"SIGNING_MASTER_KEY_HEX" envDefault:"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"`
}

func (c CryptoConfig) Validate() error {
	if c.SigningMasterKeyHex.IsEmpty() {
		return errors.New("SIGNING_MASTER_KEY_HEX must not be empty")
	}
	decoded, err := hex.DecodeString(c.SigningMasterKeyHex.Value())
	if err != nil {
		return fmt.Errorf("SIGNING_MASTER_KEY_HEX must be valid hex: %w", err)
	}
	if len(decoded) != 32 {
		return fmt.Errorf("SIGNING_MASTER_KEY_HEX must decode to 32 bytes, got %d", len(decoded))
	}
	return nil
}

// HTTPServerConfig holds inbound HTTP server settings for cmd/api.
type HTTPServerConfig struct {
	Addr              string        `env:"HTTP_ADDR" envDefault:":8080"`
	ReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT" envDefault:"5s"`
	ReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT" envDefault:"15s"`
	WriteTimeout      time.Duration `env:"HTTP_WRITE_TIMEOUT" envDefault:"30s"`
	IdleTimeout       time.Duration `env:"HTTP_IDLE_TIMEOUT" envDefault:"60s"`
	MaxBodyBytes      int64         `env:"HTTP_MAX_BODY_BYTES" envDefault:"262144"`
}

func (c HTTPServerConfig) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Addr) == "" {
		errs = append(errs, errors.New("HTTP_ADDR must not be empty"))
	}
	if c.ReadHeaderTimeout <= 0 {
		errs = append(errs, fmt.Errorf("HTTP_READ_HEADER_TIMEOUT must be > 0, got %s", c.ReadHeaderTimeout))
	}
	if c.ReadTimeout <= 0 {
		errs = append(errs, fmt.Errorf("HTTP_READ_TIMEOUT must be > 0, got %s", c.ReadTimeout))
	}
	if c.WriteTimeout <= 0 {
		errs = append(errs, fmt.Errorf("HTTP_WRITE_TIMEOUT must be > 0, got %s", c.WriteTimeout))
	}
	if c.IdleTimeout <= 0 {
		errs = append(errs, fmt.Errorf("HTTP_IDLE_TIMEOUT must be > 0, got %s", c.IdleTimeout))
	}
	if c.MaxBodyBytes <= 0 {
		errs = append(errs, fmt.Errorf("HTTP_MAX_BODY_BYTES must be > 0, got %d", c.MaxBodyBytes))
	}
	return errors.Join(errs...)
}

// StreamConfig defines Redis sharded stream parameters shared by relay, worker, and scheduler.
type StreamConfig struct {
	Prefix     string `env:"STREAM_PREFIX" envDefault:"webhooks:stream"`
	ShardCount int    `env:"STREAM_SHARD_COUNT" envDefault:"16"`
	GroupName  string `env:"STREAM_GROUP_NAME" envDefault:"webhook-workers"`
}

func (c StreamConfig) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Prefix) == "" {
		errs = append(errs, errors.New("STREAM_PREFIX must not be empty"))
	}
	if c.ShardCount <= 0 || c.ShardCount > 256 {
		errs = append(errs, fmt.Errorf("STREAM_SHARD_COUNT must be between 1 and 256, got %d", c.ShardCount))
	}
	if strings.TrimSpace(c.GroupName) == "" {
		errs = append(errs, errors.New("STREAM_GROUP_NAME must not be empty"))
	}
	return errors.Join(errs...)
}

// APIConfig composes settings required by cmd/api.
type APIConfig struct {
	Base                       BaseConfig
	HTTP                       HTTPServerConfig
	Postgres                   PostgresConfig
	Redis                      RedisConfig
	Crypto                     CryptoConfig
	AdminAPIKey                Secret        `env:"ADMIN_API_KEY"`
	AllowInsecureHTTPEndpoints bool          `env:"ALLOW_INSECURE_HTTP_ENDPOINTS" envDefault:"false"`
	IdempotencyTTL             time.Duration `env:"IDEMPOTENCY_TTL" envDefault:"24h"`
}

func (c APIConfig) Validate() error {
	var errs []error
	errs = append(errs,
		c.Base.Validate(),
		c.HTTP.Validate(),
		c.Postgres.Validate(),
		c.Redis.Validate(),
		c.Crypto.Validate(),
	)
	if c.IdempotencyTTL <= 0 {
		errs = append(errs, fmt.Errorf("IDEMPOTENCY_TTL must be > 0, got %s", c.IdempotencyTTL))
	}
	return errors.Join(errs...)
}

// RelayConfig composes settings required by cmd/relay.
type RelayConfig struct {
	Base           BaseConfig
	Postgres       PostgresConfig
	Redis          RedisConfig
	Stream         StreamConfig
	BatchSize      int           `env:"RELAY_BATCH_SIZE" envDefault:"100"`
	MinPollWait    time.Duration `env:"RELAY_MIN_POLL_WAIT" envDefault:"10ms"`
	MaxPollWait    time.Duration `env:"RELAY_MAX_POLL_WAIT" envDefault:"250ms"`
	PublishTimeout time.Duration `env:"RELAY_PUBLISH_TIMEOUT" envDefault:"1500ms"`
}

func (c RelayConfig) Validate() error {
	var errs []error
	errs = append(errs, c.Base.Validate(), c.Postgres.Validate(), c.Redis.Validate(), c.Stream.Validate())
	if c.BatchSize <= 0 || c.BatchSize > 1000 {
		errs = append(errs, fmt.Errorf("RELAY_BATCH_SIZE must be between 1 and 1000, got %d", c.BatchSize))
	}
	if c.MinPollWait <= 0 {
		errs = append(errs, fmt.Errorf("RELAY_MIN_POLL_WAIT must be > 0, got %s", c.MinPollWait))
	}
	if c.MaxPollWait < c.MinPollWait {
		errs = append(errs, fmt.Errorf("RELAY_MAX_POLL_WAIT (%s) must be >= RELAY_MIN_POLL_WAIT (%s)", c.MaxPollWait, c.MinPollWait))
	}
	if c.PublishTimeout <= 0 {
		errs = append(errs, fmt.Errorf("RELAY_PUBLISH_TIMEOUT must be > 0, got %s", c.PublishTimeout))
	}
	return errors.Join(errs...)
}

// WorkerConfig composes settings required by cmd/worker.
type WorkerConfig struct {
	Base        BaseConfig
	Postgres    PostgresConfig
	Redis       RedisConfig
	Crypto      CryptoConfig
	Stream      StreamConfig
	Concurrency int `env:"WORKER_CONCURRENCY" envDefault:"32"`
}

func (c WorkerConfig) Validate() error {
	var errs []error
	errs = append(errs, c.Base.Validate(), c.Postgres.Validate(), c.Redis.Validate(), c.Crypto.Validate(), c.Stream.Validate())
	if c.Concurrency <= 0 || c.Concurrency > 1024 {
		errs = append(errs, fmt.Errorf("WORKER_CONCURRENCY must be between 1 and 1024, got %d", c.Concurrency))
	}
	return errors.Join(errs...)
}

// SchedulerConfig composes settings required by cmd/scheduler.
type SchedulerConfig struct {
	Base              BaseConfig
	Postgres          PostgresConfig
	Redis             RedisConfig
	Stream            StreamConfig
	RetryPollInterval time.Duration `env:"SCHEDULER_RETRY_POLL_INTERVAL" envDefault:"100ms"`
	RetryBatchSize    int           `env:"SCHEDULER_RETRY_BATCH_SIZE" envDefault:"100"`
	ReconcileInterval time.Duration `env:"SCHEDULER_RECONCILE_INTERVAL" envDefault:"5m"`
}

func (c SchedulerConfig) Validate() error {
	var errs []error
	errs = append(errs, c.Base.Validate(), c.Postgres.Validate(), c.Redis.Validate(), c.Stream.Validate())
	if c.RetryPollInterval <= 0 {
		errs = append(errs, fmt.Errorf("SCHEDULER_RETRY_POLL_INTERVAL must be > 0, got %s", c.RetryPollInterval))
	}
	if c.RetryBatchSize <= 0 || c.RetryBatchSize > 1000 {
		errs = append(errs, fmt.Errorf("SCHEDULER_RETRY_BATCH_SIZE must be between 1 and 1000, got %d", c.RetryBatchSize))
	}
	if c.ReconcileInterval <= 0 {
		errs = append(errs, fmt.Errorf("SCHEDULER_RECONCILE_INTERVAL must be > 0, got %s", c.ReconcileInterval))
	}
	return errors.Join(errs...)
}

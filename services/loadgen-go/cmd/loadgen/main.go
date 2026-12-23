// Command loadgen is the synthetic load generator (§5.6): it produces synthetic_event.v1 records
// to load.synthetic (a low background load plus on-demand stress tests via the control API).
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/common-go/config"
	"github.com/scipulse/scipulse/services/common-go/kafka"
	"github.com/scipulse/scipulse/services/common-go/obs"
	"github.com/scipulse/scipulse/services/loadgen-go/internal/api"
	"github.com/scipulse/scipulse/services/loadgen-go/internal/gen"
	"github.com/scipulse/scipulse/services/loadgen-go/internal/metrics"
)

// Config holds runtime settings from the environment.
type Config struct {
	HTTPAddr          string        `env:"HTTP_ADDR" default:":8084"`
	Port              string        `env:"PORT"` // used when HTTP_ADDR is not set explicitly (m3)
	LogLevel          string        `env:"LOG_LEVEL" default:"info"`
	KafkaBrokers      string        `env:"KAFKA_BROKERS" default:"kafka:9092"`
	SchemaRegistryURL string        `env:"SCHEMA_REGISTRY_URL" default:"http://schema-registry:8081"`
	ShutdownTimeout   time.Duration `env:"SHUTDOWN_TIMEOUT" default:"10s"`

	BaseRate      int `env:"LOADGEN_BASE_RATE" default:"40"` // background events/s, 0 disables
	LingerMs      int `env:"LOADGEN_LINGER_MS" default:"5"`
	BatchMaxBytes int `env:"LOADGEN_BATCH_MAX_BYTES" default:"1048576"`
	Workers       int `env:"LOADGEN_WORKERS" default:"4"`
}

// listenAddr picks the listen address: an explicit HTTP_ADDR wins, then ":"+PORT when PORT is set,
// otherwise the loaded default (HTTP_ADDR default ":8084").
func listenAddr(explicitHTTPAddr, port, loaded string) string {
	if a := strings.TrimSpace(explicitHTTPAddr); a != "" {
		return a
	}
	if p := strings.TrimSpace(port); p != "" {
		return ":" + p
	}
	return loaded
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// promObserver feeds engine events into the Prometheus metrics.
type promObserver struct{ m *metrics.Metrics }

func (o promObserver) Sent()  { o.m.Sent.Inc() }
func (o promObserver) Error() { o.m.ProduceErrors.Inc() }
func (o promObserver) Rates(offered, achieved float64) {
	o.m.OfferedRate.Set(offered)
	o.m.AchievedRate.Set(achieved)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg Config
	if err := config.Load(&cfg); err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.BaseRate < 0 || cfg.Workers < 1 || cfg.LingerMs < 0 || cfg.BatchMaxBytes < 1 {
		return fmt.Errorf("invalid LOADGEN_* settings: base_rate=%d workers=%d linger_ms=%d batch_max_bytes=%d",
			cfg.BaseRate, cfg.Workers, cfg.LingerMs, cfg.BatchMaxBytes)
	}
	logger := obs.NewLogger("loadgen-go", obs.ParseLogLevel(cfg.LogLevel))

	reg := obs.NewRegistry()
	m := metrics.New(reg)

	// DeliveryTimeout stays at the common-go default (150 s, survives Chaos C1).
	producer, err := kafka.NewProducer(kafka.ProducerConfig{
		Brokers:       splitCSV(cfg.KafkaBrokers),
		ClientID:      "loadgen-go",
		Linger:        time.Duration(cfg.LingerMs) * time.Millisecond,
		BatchMaxBytes: int32(cfg.BatchMaxBytes),
		Logger:        logger,
	})
	if err != nil {
		return fmt.Errorf("init kafka producer: %w", err)
	}
	defer producer.Close()

	engine := gen.New(gen.Config{BaseRate: cfg.BaseRate, Workers: cfg.Workers},
		gen.KafkaProducer{P: producer}, gen.NewSREncoder(avro.NewClient(cfg.SchemaRegistryURL)),
		nil, promObserver{m}, logger)

	mux := obs.NewMux(reg, map[string]obs.HealthCheck{
		"process": func(context.Context) error { return nil },
	})
	api.Register(mux, engine, cfg.ShutdownTimeout, logger)

	addr := listenAddr(os.Getenv("HTTP_ADDR"), cfg.Port, cfg.HTTPAddr)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	engine.Start()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("loadgen HTTP server listening", "addr", addr, "kafka_brokers", cfg.KafkaBrokers,
			"base_rate", cfg.BaseRate, "workers", cfg.Workers)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	var srvErr error
	select {
	case err := <-errCh:
		srvErr = err
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	// Stop generating first, then flush what the producer still buffers, then stop HTTP.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := engine.Shutdown(shutdownCtx); err != nil {
		logger.Error("flush producer on shutdown", "error", err)
	}
	if err := srv.Shutdown(shutdownCtx); err != nil && srvErr == nil {
		srvErr = fmt.Errorf("shutdown: %w", err)
	}
	if srvErr != nil {
		return fmt.Errorf("http server: %w", srvErr)
	}
	logger.Info("loadgen stopped")
	return nil
}

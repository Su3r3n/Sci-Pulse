package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/scipulse/scipulse/services/common-go/avro"
	"github.com/scipulse/scipulse/services/common-go/config"
	"github.com/scipulse/scipulse/services/common-go/kafka"
	"github.com/scipulse/scipulse/services/common-go/obs"
	"github.com/scipulse/scipulse/services/harvester-go/internal/cache"
	"github.com/scipulse/scipulse/services/harvester-go/internal/metrics"
	"github.com/scipulse/scipulse/services/harvester-go/internal/ratelimit"
	"github.com/scipulse/scipulse/services/harvester-go/internal/registry"
	"github.com/scipulse/scipulse/services/harvester-go/internal/replay"
	"github.com/scipulse/scipulse/services/harvester-go/internal/runner"
	"github.com/scipulse/scipulse/services/harvester-go/internal/scheduler"
	"github.com/scipulse/scipulse/services/harvester-go/internal/sink"
	"github.com/scipulse/scipulse/services/harvester-go/internal/source"
	"github.com/scipulse/scipulse/services/harvester-go/internal/state"
)

// daemonSnapshotWait bounds how long the daemon waits for the registry snapshot before its first pass.
const daemonSnapshotWait = 45 * time.Second

// knownSources are the names accepted by --sources. buildSources implements a subset for now; the
// others fail the run with "unsupported source" until their source lands.
var knownSources = []string{"openalex", "arxiv", "inspire", "github", "gharchive", "zenodo"}

type appConfig struct {
	KafkaBrokers         string        `env:"KAFKA_BROKERS" default:"kafka:9092"`
	KafkaDeliveryTimeout time.Duration `env:"KAFKA_DELIVERY_TIMEOUT" default:"150s"`
	SchemaRegistryURL    string        `env:"SCHEMA_REGISTRY_URL" default:"http://schema-registry:8081"`
	DatabaseDSN          string        `env:"HARVESTER_DB_DSN"`
	DatabaseURL          string        `env:"DATABASE_URL"` // alias used by docker-compose
	DBMaxConns           int           `env:"HARVESTER_DB_MAX_CONNS" default:"4"`
	MetricsAddr          string        `env:"HARVESTER_METRICS_ADDR" default:":8082"`
	HTTPAddr             string        `env:"HTTP_ADDR"` // alias used by docker-compose
	CacheDir             string        `env:"HARVESTER_CACHE_DIR" default:"data/cache"`
	PollInterval         time.Duration `env:"HARVESTER_POLL_INTERVAL" default:"5m"`
	BatchSize            int           `env:"HARVESTER_BATCH_SIZE" default:"100"`
	BatchMaxBytes        int           `env:"HARVESTER_BATCH_MAX_BYTES" default:"8388608"`
	DrainTimeout         time.Duration `env:"HARVESTER_DRAIN_TIMEOUT" default:"15s"`
	LogLevel             string        `env:"LOG_LEVEL" default:"info"`

	OpenAlexBaseURL     string  `env:"OPENALEX_BASE_URL" default:"https://api.openalex.org"`
	OpenAlexAPIKey      string  `env:"OPENALEX_API_KEY"`
	OpenAlexEmail       string  `env:"OPENALEX_EMAIL"`
	OpenAlexSort        string  `env:"OPENALEX_SORT" default:"publication_date"` // updated_date needs a paid OpenAlex plan
	OpenAlexDailyBudget int     `env:"OPENALEX_DAILY_BUDGET" default:"100000"`
	OpenAlexRateLimit   float64 `env:"OPENALEX_RATE_LIMIT" default:"5"`

	ArxivBaseURL     string        `env:"ARXIV_BASE_URL" default:"https://export.arxiv.org/oai2"`
	ArxivSets        string        `env:"ARXIV_SETS" default:"cs,physics:hep-ex,physics:hep-ph"`
	ArxivPoliteDelay time.Duration `env:"ARXIV_POLITE_DELAY" default:"3s"`

	InspireBaseURL         string        `env:"INSPIRE_BASE_URL" default:"https://inspirehep.net/api"`
	InspireDefaultQuery    string        `env:"INSPIRE_DEFAULT_QUERY" default:"primarch hep-ex"`
	InspirePageSize        int           `env:"INSPIRE_PAGE_SIZE" default:"25"`
	InspirePoliteDelay     time.Duration `env:"INSPIRE_POLITE_DELAY" default:"1s"` // never below 1s
	InspireInitialLookback time.Duration `env:"INSPIRE_INITIAL_LOOKBACK" default:"168h"`

	GitHubBaseURL     string  `env:"GITHUB_BASE_URL" default:"https://api.github.com"`
	GitHubToken       string  `env:"GITHUB_TOKEN"`
	GitHubRateLimit   float64 `env:"GITHUB_RATE_LIMIT" default:"1"`
	GitHubDailyBudget int     `env:"GITHUB_DAILY_BUDGET" default:"0"` // 0: no cap

	ZenodoBaseURL     string        `env:"ZENODO_BASE_URL" default:"https://zenodo.org/api"`
	ZenodoPageSize    int           `env:"ZENODO_PAGE_SIZE" default:"25"`    // never above 25: anonymous Zenodo API limit
	ZenodoPoliteDelay time.Duration `env:"ZENODO_POLITE_DELAY" default:"1s"` // never below 1s

	GHArchiveBaseURL         string        `env:"GHARCHIVE_BASE_URL" default:"https://data.gharchive.org"`
	GHArchiveInitialLookback time.Duration `env:"GHARCHIVE_INITIAL_LOOKBACK" default:"24h"`
	GHArchiveMaxHoursPerPass int           `env:"GHARCHIVE_MAX_HOURS_PER_PASS" default:"6"`
	GHArchiveSpeed           float64       `env:"GHARCHIVE_SPEED" default:"0"` // 0: no pacing; 60 replays an hour of events in a minute
	GHArchiveCacheRetention  time.Duration `env:"GHARCHIVE_CACHE_RETENTION" default:"48h"`
	BatchMaxWait             time.Duration `env:"HARVESTER_BATCH_MAX_WAIT" default:"1s"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "harvester: %v\n", err)
		var ue *usageError
		if errors.As(err, &ue) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	mode := "daemon"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "run":
			mode = "daemon"
			args = args[1:]
		case "replay-dlq":
			return runReplayDLQ(args[1:])
		default:
			return fmt.Errorf("unknown subcommand %q (expected 'run' or flags)", args[0])
		}
	}

	fs := flag.NewFlagSet("harvester", flag.ContinueOnError)
	once := fs.Bool("once", false, "run a single harvest pass and exit")
	offline := fs.Bool("offline", false, "read cached payloads from data/cache without network calls")
	sourcesFlag := fs.String("sources", "openalex,arxiv,inspire", "comma-separated list of enabled sources: "+strings.Join(knownSources, ","))
	untilFlag := fs.String("until", "", "RFC3339 time (UTC); with --once a source whose every cursor reached it is skipped; ignored in daemon mode and with --offline")
	lockWait := fs.Duration("lock-wait", 40*time.Minute, "how long a batch waits for its source lock before the run fails")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *once {
		mode = "once"
	}
	enabledNames, err := parseSources(*sourcesFlag)
	if err != nil {
		return err
	}
	until, err := untilFromFlags(*offline, *untilFlag)
	if err != nil {
		return err
	}

	var cfg appConfig
	if err := config.Load(&cfg); err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.ArxivPoliteDelay < 3*time.Second {
		cfg.ArxivPoliteDelay = 3 * time.Second
	}
	cfg.DatabaseDSN = resolveDSN(cfg.DatabaseDSN, cfg.DatabaseURL)
	cfg.MetricsAddr = resolveMetricsAddr(os.Getenv("HARVESTER_METRICS_ADDR"), cfg.HTTPAddr, cfg.MetricsAddr)

	logger := obs.NewLogger("harvester-go", obs.ParseLogLevel(cfg.LogLevel))
	reg := obs.NewRegistry()
	m := metrics.New(reg)

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	var (
		store  state.Store
		pgPool *pgxpool.Pool
		locker state.Locker = state.NewMemoryLocker()
	)
	if cfg.DatabaseDSN == "" && !*offline {
		// Cursors, ETags and the API budget must survive container restarts (§5.4).
		return errors.New("state database is required outside --offline: set HARVESTER_DB_DSN or DATABASE_URL")
	}
	if cfg.DatabaseDSN != "" {
		poolCfg, err := statePoolConfig(cfg.DatabaseDSN, cfg.DBMaxConns)
		if err != nil {
			return err
		}
		pool, err := pgxpool.NewWithConfig(rootCtx, poolCfg)
		if err != nil {
			return fmt.Errorf("connect harvester db: %w", err)
		}
		pgPool = pool
		defer pgPool.Close()

		pgStore := state.NewPostgresStore(pgPool)
		if err := pgStore.Migrate(rootCtx); err != nil {
			return fmt.Errorf("migrate harvester db: %w", err)
		}
		store = pgStore

		// Source locks hold their connection for a whole batch, so they get a pool of their own:
		// one connection per source keeps them from starving the cursor and budget queries.
		lockPool, err := state.NewLockPool(rootCtx, cfg.DatabaseDSN, int32(len(enabledNames)))
		if err != nil {
			return fmt.Errorf("connect lock db: %w", err)
		}
		defer lockPool.Close()
		locker = state.NewPostgresLocker(lockPool)
	} else {
		store = state.NewMemoryStore()
	}

	healthChecks := map[string]obs.HealthCheck{
		"state": store.Ping,
	}
	obsSrv := obs.NewServer(cfg.MetricsAddr, reg, logger, healthChecks)
	obsErrCh := make(chan error, 1)
	go func() {
		if err := obsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			obsErrCh <- err
		}
		close(obsErrCh)
	}()
	defer func() {
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = obsSrv.Shutdown(shCtx)
	}()

	brokers := splitCSV(cfg.KafkaBrokers)
	producer, err := kafka.NewProducer(kafka.ProducerConfig{
		Brokers:         brokers,
		ClientID:        "scipulse-harvester",
		DeliveryTimeout: cfg.KafkaDeliveryTimeout,
		Logger:          logger,
	})
	if err != nil {
		return fmt.Errorf("init kafka producer: %w", err)
	}
	srClient := avro.NewClient(cfg.SchemaRegistryURL)
	kafkaSink, err := sink.NewKafkaSink(producer, srClient, m, logger)
	if err != nil {
		producer.Close()
		return fmt.Errorf("init kafka sink: %w", err)
	}
	defer func() {
		if err := kafkaSink.Close(); err != nil {
			logger.Error("kafka sink close error", "error", err)
		}
	}()

	// Live payloads go to <cache>/live; offline runs read only the top level of <cache>/<source> (C7).
	sourceCache := cache.Store(cache.NewDiskCache(cfg.CacheDir))
	if !*offline {
		sourceCache = cache.NewDiskCache(cache.LiveDir(cfg.CacheDir))
	}
	budgetTracker := ratelimit.NewBudgetTracker(store)

	sources, err := buildSources(enabledNames, cfg, sourceCache, budgetTracker, m, logger, *offline, store)
	if err != nil {
		return err
	}
	if err := kafkaSink.EnsureSchemas(rootCtx, srClient, enabledNames); err != nil {
		logger.Warn("schema pre-registration warning (will retry per record)", "error", err)
	}

	// The registry snapshot drives the jobs. Offline runs never read it: a project job would replay the
	// whole offline cache under its own scope, multiplying the fixtures.
	registryStore := registry.NewStore()
	var registryReader *registry.Reader
	if !*offline {
		codec := avro.NewCodec(srClient)
		decode := func(ctx context.Context, wire []byte, target any) error {
			_, err := codec.Decode(ctx, wire, target)
			return err
		}
		registryReader, err = registry.NewReader(brokers, registryStore, decode, logger)
		if err != nil {
			return fmt.Errorf("init registry reader: %w", err)
		}
		defer registryReader.Close()
	}
	jobs := func() map[string][]source.Job {
		var snap registry.Snapshot
		if registryReader != nil {
			snap = registryStore.Snapshot()
		}
		counts := map[string]int{}
		for _, p := range snap.Projects {
			counts[p.Status]++
		}
		m.SetRegistryProjects("active", counts["active"])
		m.SetRegistryProjects("paused", counts["paused"])
		return scheduler.BySource(scheduler.Build(snap, enabledNames))
	}

	r := runner.New(sources, nil, store, kafkaSink, m, logger, runner.Config{
		BatchSize:     cfg.BatchSize,
		BatchMaxBytes: cfg.BatchMaxBytes,
		BatchMaxWait:  cfg.BatchMaxWait,
		DrainTimeout:  cfg.DrainTimeout,
		PollInterval:  cfg.PollInterval,
		Offline:       *offline,
		Jobs:          jobs,
		Locker:        locker,
		LockWait:      *lockWait,
		Until:         until,
	})

	if mode == "daemon" && !until.IsZero() {
		logger.Warn("--until is ignored in daemon mode; it applies only to --once", "until", until)
	}

	logger.Info("harvester starting",
		"mode", mode,
		"offline", *offline,
		"sources", enabledNames,
		"metrics_addr", cfg.MetricsAddr)

	if mode == "once" {
		if registryReader != nil {
			if err := registryReader.CatchUp(rootCtx, 2*time.Second, 5*time.Minute); err != nil {
				return fmt.Errorf("load registry snapshot: %w", err)
			}
		}
		if err := r.RunOnce(rootCtx); err != nil {
			return fmt.Errorf("once pass failed: %w", err)
		}
		logger.Info("harvester once pass completed", "valid", r.ValidCount())
		// The last stdout line of a pipeline step is rows_out=<n> (platform/etl/steps.sh, ops_pipeline_runs).
		fmt.Printf("rows_out=%d\n", r.ValidCount())
		return nil
	}

	// The first pass needs the projects and repos that the registry holds now. A failed or late
	// catch-up is not fatal: the daemon goes on with what it has, and the reader keeps applying changes.
	if registryReader != nil {
		if err := registryReader.CatchUp(rootCtx, 2*time.Second, daemonSnapshotWait); err != nil {
			logger.Warn("registry snapshot not loaded before the first pass; continuing with the background reader", "error", err)
		}
	}

	readerDone := make(chan struct{})
	if registryReader != nil {
		go func() {
			defer close(readerDone)
			if err := registryReader.Run(rootCtx); err != nil {
				logger.Error("registry reader stopped", "error", err)
			}
		}()
	} else {
		close(readerDone)
	}

	if err := r.RunDaemon(rootCtx); err != nil {
		return fmt.Errorf("daemon shutdown error: %w", err)
	}
	<-readerDone
	select {
	case err := <-obsErrCh:
		if err != nil {
			return fmt.Errorf("metrics server error: %w", err)
		}
	default:
	}
	logger.Info("harvester exited cleanly")
	return nil
}

// replayEnv is the configuration of replay-dlq. It needs Kafka and the Schema Registry, not the state DB.
type replayEnv struct {
	KafkaBrokers      string `env:"KAFKA_BROKERS" default:"kafka:9092"`
	SchemaRegistryURL string `env:"SCHEMA_REGISTRY_URL" default:"http://schema-registry:8081"`
}

// runReplayDLQ implements `harvester replay-dlq --reason <code> --since <RFC3339> [--dry-run] [--max N]`.
func runReplayDLQ(args []string) error {
	fs := flag.NewFlagSet("replay-dlq", flag.ContinueOnError)
	reason := fs.String("reason", "", "DLQ reason code to replay, e.g. bad_doi (required)")
	since := fs.String("since", "", "RFC3339 time; replay only envelopes with failed_at at or after it (required)")
	dryRun := fs.Bool("dry-run", false, "evaluate the rules and report the outcome; publish and commit nothing")
	maxN := fs.Int("max", 0, "stop after this many matched envelopes (0 = no limit)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*reason) == "" {
		return errors.New("replay-dlq: --reason is required")
	}
	if err := checkReplayReason(strings.TrimSpace(*reason)); err != nil {
		return err
	}
	sinceT, err := time.Parse(time.RFC3339, strings.TrimSpace(*since))
	if err != nil {
		return fmt.Errorf("replay-dlq: --since must be RFC3339: %w", err)
	}
	if *maxN < 0 {
		return errors.New("replay-dlq: --max must not be negative")
	}

	var env replayEnv
	if err := config.Load(&env); err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := replay.Run(ctx, replay.Config{
		Brokers: splitCSV(env.KafkaBrokers),
		Group:   replay.GroupID(strings.TrimSpace(*reason), sinceT.UTC()),
		Reason:  strings.TrimSpace(*reason),
		Since:   sinceT.UTC(),
		DryRun:  *dryRun,
		Max:     *maxN,
	}, replay.NewAvroCodec(env.SchemaRegistryURL))
	if err != nil {
		return fmt.Errorf("replay-dlq: %w", err)
	}
	fmt.Fprintf(os.Stdout, "replay-dlq: reason=%s dry_run=%t scanned=%d matched=%d published=%d requeued=%d\n",
		strings.TrimSpace(*reason), *dryRun, st.Scanned, st.Matched, st.Published, st.Requeued)
	return nil
}

// parseSources splits and validates the --sources list. An unknown name is an error.
func parseSources(raw string) ([]string, error) {
	names := splitCSV(raw)
	if len(names) == 0 {
		return nil, errors.New("--sources is empty")
	}
	for _, name := range names {
		if !slices.Contains(knownSources, name) {
			return nil, fmt.Errorf("unknown source %q (expected one of %s)", name, strings.Join(knownSources, ","))
		}
	}
	return names, nil
}

// untilFromFlags returns the --until bound. Offline runs do not use it, so the value is not checked
// there at all.
func untilFromFlags(offline bool, raw string) (time.Time, error) {
	if offline {
		return time.Time{}, nil
	}
	return parseUntil(raw)
}

// parseUntil parses the RFC3339 value of --until as UTC. An empty value means no bound.
func parseUntil(raw string) (time.Time, error) {
	if strings.TrimSpace(raw) == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(raw))
	if err != nil {
		return time.Time{}, fmt.Errorf("--until must be RFC3339: %w", err)
	}
	return t.UTC(), nil
}

func buildSources(
	names []string,
	cfg appConfig,
	diskCache cache.Store,
	budget *ratelimit.BudgetTracker,
	m *metrics.Metrics,
	logger *slog.Logger,
	offline bool,
	etagStores ...source.ETagStore, // optional: the HTTP ETag store of the github source
) ([]source.Source, error) {
	var etags source.ETagStore
	if len(etagStores) > 0 {
		etags = etagStores[0]
	}
	var out []source.Source
	for _, name := range names {
		switch name {
		case "openalex":
			var dailyBudget *int
			if cfg.OpenAlexDailyBudget > 0 {
				b := cfg.OpenAlexDailyBudget
				dailyBudget = &b
			}
			out = append(out, source.NewOpenAlexSource(source.OpenAlexConfig{
				BaseURL:     cfg.OpenAlexBaseURL,
				APIKey:      cfg.OpenAlexAPIKey,
				Email:       cfg.OpenAlexEmail,
				Sort:        cfg.OpenAlexSort,
				DailyBudget: dailyBudget,
				Offline:     offline,
				Cache:       diskCache,
				Limiter:     ratelimit.NewTokenBucket(cfg.OpenAlexRateLimit, 5),
				Budget:      budget,
				Metrics:     m,
				Logger:      logger,
			}))
		case "arxiv":
			out = append(out, source.NewArxivSource(source.ArxivConfig{
				BaseURL:     cfg.ArxivBaseURL,
				Sets:        splitCSV(cfg.ArxivSets),
				PoliteDelay: cfg.ArxivPoliteDelay,
				Offline:     offline,
				Cache:       diskCache,
				Metrics:     m,
				Logger:      logger,
			}))
		case "inspire":
			out = append(out, source.NewInspireSource(source.InspireConfig{
				BaseURL:         cfg.InspireBaseURL,
				Query:           cfg.InspireDefaultQuery,
				PageSize:        cfg.InspirePageSize,
				PoliteDelay:     cfg.InspirePoliteDelay,
				InitialLookback: cfg.InspireInitialLookback,
				Offline:         offline,
				Cache:           diskCache,
				Metrics:         m,
				Logger:          logger,
			}))
		case "github":
			var dailyBudget *int
			if cfg.GitHubDailyBudget > 0 {
				b := cfg.GitHubDailyBudget
				dailyBudget = &b
			}
			out = append(out, source.NewGitHubSource(source.GitHubConfig{
				BaseURL:     cfg.GitHubBaseURL,
				Token:       cfg.GitHubToken,
				Offline:     offline,
				Cache:       diskCache,
				ETags:       etags,
				Limiter:     ratelimit.NewTokenBucket(cfg.GitHubRateLimit, 5),
				Budget:      budget,
				DailyBudget: dailyBudget,
				Metrics:     m,
				Logger:      logger,
			}))
		case "gharchive":
			out = append(out, source.NewGHArchiveSource(source.GHArchiveConfig{
				BaseURL:         cfg.GHArchiveBaseURL,
				CacheDir:        cfg.CacheDir,
				InitialLookback: cfg.GHArchiveInitialLookback,
				MaxHoursPerPass: cfg.GHArchiveMaxHoursPerPass,
				Speed:           cfg.GHArchiveSpeed,
				CacheRetention:  cfg.GHArchiveCacheRetention,
				Offline:         offline,
				Metrics:         m,
				Logger:          logger,
			}))
		case "zenodo":
			out = append(out, source.NewZenodoSource(source.ZenodoConfig{
				BaseURL:     cfg.ZenodoBaseURL,
				PageSize:    cfg.ZenodoPageSize,
				PoliteDelay: cfg.ZenodoPoliteDelay,
				Offline:     offline,
				Cache:       diskCache,
				Metrics:     m,
				Logger:      logger,
			}))
		default:
			return nil, fmt.Errorf("unsupported source %q", name)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no sources configured")
	}
	return out, nil
}

// resolveDSN returns the state database DSN: HARVESTER_DB_DSN wins, DATABASE_URL is the fallback.
func resolveDSN(harvesterDSN, databaseURL string) string {
	if t := strings.TrimSpace(harvesterDSN); t != "" {
		return t
	}
	return strings.TrimSpace(databaseURL)
}

// resolveMetricsAddr picks the listen address of the observability server.
// An explicit HARVESTER_METRICS_ADDR wins, then HTTP_ADDR, then the loaded default.
func resolveMetricsAddr(explicit, httpAddr, loaded string) string {
	if strings.TrimSpace(explicit) != "" {
		return loaded
	}
	if t := strings.TrimSpace(httpAddr); t != "" {
		return t
	}
	return loaded
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// usageError is a command-line mistake; main exits with code 2 for it.
type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

// checkReplayReason rejects a --reason without a replay rule, before anything connects to Kafka.
func checkReplayReason(reason string) error {
	known := replay.KnownReasons()
	if slices.Contains(known, reason) {
		return nil
	}
	return &usageError{msg: fmt.Sprintf("replay-dlq: unknown --reason %q; known reasons: %s", reason, strings.Join(known, ", "))}
}

// statePoolConfig builds the config of the main state-DB pool. maxConns comes from
// HARVESTER_DB_MAX_CONNS and must be positive: without a limit the pool takes pgx's default and
// can exhaust the server's connection slots next to the lock pool and other services.
func statePoolConfig(dsn string, maxConns int) (*pgxpool.Config, error) {
	if maxConns <= 0 || maxConns > math.MaxInt32 {
		return nil, fmt.Errorf("HARVESTER_DB_MAX_CONNS must be a positive integer, got %d", maxConns)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("harvester db config: %w", err)
	}
	cfg.MaxConns = int32(maxConns)
	return cfg, nil
}

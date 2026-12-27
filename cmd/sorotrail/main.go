// Command sorotrail runs the SoroTrail indexer: a Stellar RPC event ingester
// and a query API in one process.
//
// With no subcommand it runs the indexer; --dry-run fetches and logs what the
// ingester would write, then exits without writing. Subcommands cover
// maintenance.
//
// Stored events and ingestion:
//
//	replay           re-decode stored events with the current decoder
//	backfill         ingest historical contract events from Horizon
//	index-addresses  rebuild the address-to-event index from stored events
//	loadtest         run the synthetic ingester load-test harness
//
// Access and watch list:
//
//	apikey           issue, list, and revoke API keys
//	contracts        add, list, and remove watched contracts
//
// Database:
//
//	migrate          apply, roll back, or inspect database migrations
//	migrate-status   report pending migrations without applying them
//	schema-inspect   report migration state, partitions, and table sizes
//	backup           snapshot configuration, checkpoints, and optional events
//	restore          restore and verify a backup into a migrated database
//
// Diagnostics:
//
//	health           probe the API /health and exit nonzero on failure
//	healthcheck      probe /health for the docker HEALTHCHECK directive
//	preflight        run startup self-checks
//	stats            print store stats as a table
//	config           print the effective configuration, secrets redacted
//	version          print the build version, commit, and build date
//	completion       print a shell completion script (bash, zsh, fish)
//
// Run "sorotrail <subcommand> --help" for a subcommand's flags.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sorotrail/sorotrail/internal/api"
	"github.com/sorotrail/sorotrail/internal/api/graphql"
	"github.com/sorotrail/sorotrail/internal/archive"
	"github.com/sorotrail/sorotrail/internal/audit"
	"github.com/sorotrail/sorotrail/internal/broadcast"
	"github.com/sorotrail/sorotrail/internal/config"
	"github.com/sorotrail/sorotrail/internal/decode"
	"github.com/sorotrail/sorotrail/internal/ingester"
	"github.com/sorotrail/sorotrail/internal/metrics"
	"github.com/sorotrail/sorotrail/internal/pruner"
	"github.com/sorotrail/sorotrail/internal/requestid"
	"github.com/sorotrail/sorotrail/internal/rpc"
	"github.com/sorotrail/sorotrail/internal/spec"
	"github.com/sorotrail/sorotrail/internal/store"
	"github.com/sorotrail/sorotrail/internal/telemetry"
	"github.com/sorotrail/sorotrail/internal/webhook"
	"github.com/sorotrail/sorotrail/internal/workerhealth"
)

const (
	exitOK           = 0
	exitRuntimeError = 1
	exitConfigError  = 2
)

type exitError struct {
	code int
	err  error
}

// Error returns the wrapped error's message, or "exit <code>" when there is
// no wrapped error.
func (e *exitError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("exit %d", e.code)
	}
	return e.err.Error()
}

// Unwrap returns the underlying error so errors.Is and errors.As can inspect it.
func (e *exitError) Unwrap() error {
	return e.err
}

var errInterrupted = errors.New("interrupted")

func main() {
	err := dispatch(os.Args[1:])
	code := exitCode(err)
	if code == 0 {
		return
	}
	if err != nil && !errors.Is(err, errInterrupted) {
		fmt.Fprintln(os.Stderr, "sorotrail:", err)
	}
	os.Exit(code)
}

// exitCode maps dispatch's result onto the process exit status: 0 on
// success, 2 when a one-shot run was interrupted or failed configuration
// validation, and 1 for runtime/dependency errors. It is a separate function
// so the mapping is testable without os.Exit.
func exitCode(err error) int {
	if err == nil {
		return exitOK
	}
	var coded *exitError
	if errors.As(err, &coded) {
		return coded.code
	}
	if errors.Is(err, errInterrupted) {
		return 2
	}
	return exitRuntimeError
}

// dispatch routes to a subcommand, defaulting to the indexer so existing
// deployments (and the Dockerfile entrypoint) keep working unchanged. Flags
// before the first word are options for that default ingester (for example,
// `sorotrail --dry-run`).
func dispatch(args []string) error {
	if len(args) == 0 {
		return run()
	}
	// Subcommands that are spelled as flags have to be routed before the
	// catch-all below, or they would be handed to the ingester and rejected
	// as undefined flags. help and version are the only two.
	switch args[0] {
	case "help", "-h", "--help":
		usage()
		return nil
	case "--version", "-V":
		return runVersion(args[1:])
	}
	// Anything else starting with a dash is an option for the default
	// ingester, so `sorotrail --dry-run` keeps working without a subcommand.
	if strings.HasPrefix(args[0], "-") {
		return runWithArgs(args)
	}
	switch args[0] {
	case "demo":
		return runDemo()
	case "replay":
		return runReplay(args[1:])
	case "apikey":
		return runAPIKey(args[1:])
	case "contracts":
		return runContracts(args[1:])
	case "backfill":
		return runBackfill(args[1:])
	case "loadtest":
		return runLoadtest(args[1:])
	case "index-addresses":
		return runIndexAddresses(args[1:])
	case "migrate":
		return runMigrate(args[1:])
	case "healthcheck":
		// The healthcheck subcommand manages its own exit codes
		// (0 healthy, 1 unhealthy, 2 usage error) — the docker
		// HEALTHCHECK directive inspects them directly, so we
		// hand control to os.Exit here rather than letting the
		// main switch collapse everything into 1-with-a-prefix.
		code := runHealthcheck(args[1:])
		if code != 0 {
			os.Exit(code)
		}
		return nil
	case "health":
		// Like healthcheck, manages its own exit codes (0 healthy,
		// 1 unhealthy, 2 usage) so external probes — k8s liveness,
		// load balancers, CI gates — read the outcome directly.
		code := runHealth(args[1:])
		if code != 0 {
			os.Exit(code)
		}
		return nil
	case "schema-inspect":
		return runSchemaInspect(args[1:])
	case "migrate-status":
		return runMigrateStatus(args[1:])
	case "completion":
		return runCompletion(args[1:])
	case "version", "--version", "-V":
		return runVersion(args[1:])
	case "stats":
		return runStats(args[1:])
	case "config":
		return runConfig(args[1:])
	case "preflight", "self-check":
		return runPreflight(args[1:])
	case "backup":
		return runBackup(args[1:])
	case "restore":
		return runRestore(args[1:])
	case "help", "-h", "--help":
		usage()
		return nil
	default:
		usage()
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: sorotrail [--dry-run]
       sorotrail <subcommand> [flags]

With no subcommand, runs the indexer (ingester + HTTP API). Use --dry-run
to fetch and log the events the ingester would write, then exit without
writing anything to the database.

options:
  --dry-run            fetch and log the ingester's planned writes only
  -h, --help           show this help message

subcommands:
  demo             run a zero-setup testnet demo with SQLite storage
  replay           re-decode stored events with the current decoder
                   (sorotrail replay --help)
  apikey           issue, list, and revoke API keys
                   (sorotrail apikey --help)
  contracts        add, list, and remove watched contracts
                   (sorotrail contracts --help)
  backfill         ingest historical contract events from Horizon
                   (sorotrail backfill --help)
  loadtest         run the synthetic ingester load-test harness
                   (sorotrail loadtest --help)
  index-addresses  rebuild the address→event inverted index from stored events
                   (sorotrail index-addresses --help)
  migrate          apply, roll back, or inspect database migrations
                   (sorotrail migrate --help)
  health           probe the API /health and exit nonzero on failure
                   (sorotrail health --help)
  healthcheck      probe /health and exit (used by docker HEALTHCHECK)
                   (sorotrail healthcheck --help)
  schema-inspect   report migration state, partitions, and table sizes
                   (sorotrail schema-inspect --help)
  migrate-status   report pending migrations without applying them
                   (sorotrail migrate-status --help)
  completion       print a shell completion script (bash, zsh, fish)
                   (sorotrail completion --help)
  version          print the build version, commit, and build date
                   (sorotrail version --help)
  stats            print store stats as a table
                   (sorotrail stats --help)
  config           print the effective configuration with secrets redacted
                   (sorotrail config --help)
  preflight        run startup self-checks (config, database, migrations, RPC, archive, retention)
                   (sorotrail preflight --help)
  backup           snapshot operator configuration, checkpoints, and optional events
                   (sorotrail backup --help)
  restore          restore and verify a backup archive into a migrated database
                   (sorotrail restore --help)
`)
}

// ingesterFlags contains options accepted by the default (no-subcommand)
// ingester invocation. It is intentionally parsed separately from the
// maintenance subcommands so their existing flag sets remain unchanged.
type ingesterFlags struct {
	dryRun bool
}

func parseIngesterFlags(args []string) (ingesterFlags, error) {
	fs := flag.NewFlagSet("sorotrail", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `usage: sorotrail [--dry-run]

Fetch events with the live ingester. With --dry-run, events and cursor
updates are logged but no database writes are made; the preview drains
the currently available RPC data and exits.

options:
`)
		fs.PrintDefaults()
	}
	var f ingesterFlags
	fs.BoolVar(&f.dryRun, "dry-run", false, "fetch and log what would be written without writing to the database")
	if err := fs.Parse(args); err != nil {
		return ingesterFlags{}, err
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return ingesterFlags{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return f, nil
}

// run is kept as the no-argument entry point used by the main package and
// by the default deployment path.
func run() error {
	return runWithArgs(nil)
}

func runWithArgs(args []string) error {
	flags, err := parseIngesterFlags(args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil // usage was printed by flag
		}
		return err
	}
	return runService(flags.dryRun)
}

func runService(dryRun bool) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log, logLevel := newLoggerWithLevel(cfg.LogLevel, cfg.LogFormat)

	startupFields := append([]any{}, cfg.LoggableFields()...)
	startupFields = append(startupFields, "dry_run", dryRun)
	log.Info("startup configuration", startupFields...)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	provider, shutdown, err := telemetry.Configure(ctx, log)
	if err != nil {
		return fmt.Errorf("configuring tracing: %w", err)
	}
	defer func() {
		_ = shutdown(context.Background())
	}()
	_ = provider
	defer stop()

	if err := workerhealth.VerifyRPCNetworkOnStartup(ctx, nil, workerhealth.EffectiveRPCURLs(cfg), cfg.Network); err != nil {
		return err
	}

	// A dry-run must not mutate the database merely to make the preview
	// possible. The normal startup path still migrates before opening the
	// pool, while the preview assumes the existing schema is already
	// available and performs read-only queries.
	if !dryRun {
		if err := store.Migrate(cfg.DatabaseURL); err != nil {
			return err
		}
	}

	var (
		st   store.Store
		pool *pgxpool.Pool
		pg   *store.Postgres
	)
	sizing := cfg.ResolvePoolSizing()
	if strings.HasPrefix(cfg.DatabaseURL, "clickhouse://") {
		if cfg.RetentionEnabled() {
			return fmt.Errorf("clickhouse: retention pruning is not supported by the clickhouse backend")
		}
		// The ClickHouse backend deliberately does not implement the
		// per-contract resume cursors the watched-contract ingester depends
		// on, so a deployment configured to use it would quietly resume from
		// ledger 0 on every restart and watch nothing. Refuse to start
		// rather than serve a healthy-looking process that ingests into the
		// ground. The same check applies once NewStoreFromURL succeeds, so
		// the refusal cannot be skipped by a bad URL.
		if _, err = store.NewStoreFromURL(cfg.DatabaseURL); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
		return fmt.Errorf(
			"clickhouse: the backend is not production-ready; use a postgres:// DATABASE_URL")
	} else if isSQLiteURL(cfg.DatabaseURL) {
		if cfg.ReplicaDatabaseURL != "" || cfg.EffectiveEncryptionKeySpec() != "" {
			return fmt.Errorf("sqlite: read replicas and field-level encryption require a postgres:// DATABASE_URL")
		}
		db, err := store.OpenSQLite(ctx, cfg.DatabaseURL)
		if err != nil {
			return err
		}
		defer func() { _ = db.Close() }()
		st = store.NewSQLite(db)
	} else {
		dbTLS, _, tlsErr := cfg.OutboundDBTLSConfig(log)
		if tlsErr != nil {
			return fmt.Errorf("configuring postgres TLS: %w", tlsErr)
		}
		pool, err = store.NewPoolWithTLS(ctx, cfg.DatabaseURL, sizing.TotalConns, cfg.DBMinConns, cfg.DBMaxConnLifetime, cfg.DBMaxConnIdleTime, dbTLS)
		if err != nil {
			return fmt.Errorf("connecting to postgres: %w", err)
		}
		defer pool.Close()

		// Retry the initial ping with exponential backoff so transient
		// startup races (database container still initialising, network
		// not yet ready) don't crash the process before it can serve.
		const (
			maxRetries  = 5
			baseBackoff = 500 * time.Millisecond
			maxBackoff  = 5 * time.Second
		)
		var pingErr error
		for attempt := 1; attempt <= maxRetries; attempt++ {
			pingErr = pool.Ping(ctx)
			if pingErr == nil {
				break
			}
			log.Warn("postgres ping failed, retrying",
				"attempt", attempt,
				"max_retries", maxRetries,
				"error", pingErr,
			)
			if attempt < maxRetries {
				backoff := time.Duration(attempt) * baseBackoff
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(backoff):
				}
			}
		}
		if pingErr != nil {
			return fmt.Errorf("pinging postgres after %d retries: %w", maxRetries, pingErr)
		}
		log.Info("postgres connection established")
		pg = store.NewPostgresWithHealthCheck(ctx, pool, cfg.DatabaseURL, int64(cfg.PartitionLedgerSpan))
		defer pg.StopHealthCheck()
		if keySpec := cfg.EffectiveEncryptionKeySpec(); keySpec != "" {
			enc, encErr := store.ParseFieldEncryptor(keySpec)
			if encErr != nil {
				return fmt.Errorf("configuring field-level encryption: %w", encErr)
			}
			pg.SetFieldEncryptor(enc)
		}
		if err := pg.VerifyEncryptionReadiness(ctx); err != nil {
			return fmt.Errorf("verifying field-level encryption readiness: %w", err)
		}
		st = pg
		if cfg.ReplicaDatabaseURL != "" {
			replicaPool, repErr := store.NewPoolWithTLS(ctx, cfg.ReplicaDatabaseURL, sizing.TotalConns, cfg.DBMinConns, cfg.DBMaxConnLifetime, cfg.DBMaxConnIdleTime, dbTLS)
			if repErr != nil {
				return fmt.Errorf("creating postgres replica pool: %w", repErr)
			}
			defer replicaPool.Close()
			if err := replicaPool.Ping(ctx); err != nil {
				return fmt.Errorf("pinging postgres replica: %w", err)
			}
			replicaPG := store.NewPostgresWithHealthCheck(ctx, replicaPool, cfg.ReplicaDatabaseURL, int64(cfg.PartitionLedgerSpan))
			defer replicaPG.StopHealthCheck()
			if keySpec := cfg.EffectiveEncryptionKeySpec(); keySpec != "" {
				if enc := pg.FieldEncryptor(); enc != nil {
					replicaPG.SetFieldEncryptor(enc)
				}
			}
			router := store.NewReplicaRouter(pg, replicaPG, store.ReplicaRouterOptions{
				MaxReplicaLag: cfg.ReplicaMaxLag,
				ReplicaPool:   replicaPool,
			})
			_, _ = router.SampleReplicaLag(ctx)
			go func() {
				ticker := time.NewTicker(5 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						_, _ = router.SampleReplicaLag(ctx)
					}
				}
			}()
			st = router
			log.Info("postgres read replica routing enabled")
		}
	}

	// Single-provider client: the interval limiter caps the request rate
	// at RPC_RATE_LIMIT (default 10 req/s, the public endpoint limit) and
	// the retry wrapper applies the configured backoff, honoring any
	// Retry-After hint a rate-limiting provider sends (issue #58).
	rpcClient := newRPCClient(cfg, log)

	if dryRun {
		// Do not seed WATCHED_CONTRACTS or start any of the service's
		// writers (API routes, webhooks, auditor, pruners, archival, or
		// multi-tenant bootstrap). The preview uses an in-memory cursor and
		// returns after the currently available RPC data has been walked.
		ingestStore := st
		if len(cfg.WatchedContracts) > 0 {
			ingestStore = watchListOverrideStore{
				Store:   st,
				watched: watchedContracts(cfg.WatchedContracts, cfg.Network),
			}
		}
		ing := ingester.New(rpcClient, ingestStore, decode.XDRDecoder{}, log, ingesterOptionsFromConfig(cfg, true))
		log.Info("ingester dry-run enabled (no database writes)")
		if err := ing.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("ingester dry-run: %w", err)
		}
		return nil
	}

	// Seed WATCHED_CONTRACTS on the configured network: the watch list is
	// keyed by (network, contract), and the ingester only fetches entries
	// matching its own NETWORK, so seeding without the network would park
	// the contracts on "default" and watch nothing.
	for _, id := range cfg.WatchedContracts {
		if err := st.AddWatchedContract(ctx, store.WatchedContract{ContractID: id, Network: cfg.Network}); err != nil {
			return err
		}
	}

	// Shared broadcaster for live event streaming across all networks.
	bcast := broadcast.New(broadcast.DefaultBufferSize)
	poolBudget := store.NewPoolBudget(store.PoolBudgetConfig{
		TotalConns:        int(sizing.TotalConns),
		IngesterReserved:  int(sizing.IngesterReserved),
		APIReadMax:        int(sizing.APIReadMax),
		GraphQLMax:        int(sizing.GraphQLMax),
		SubscriptionMax:   int(sizing.SubscriptionMax),
		MaintenanceMax:    int(sizing.MaintenanceMax),
		AcquireTimeout:    sizing.AcquireTimeout,
		PressureThreshold: sizing.PressureThreshold,
	})
	budgetedRoot := store.NewBudgetedStore(st, poolBudget, store.SubsystemAPIRead)
	ingesterStore := budgetedRoot.ForSubsystem(store.SubsystemIngester)
	subStore := budgetedRoot.ForSubsystem(store.SubsystemSubscription)
	maintStore := budgetedRoot.ForSubsystem(store.SubsystemMaintenance)
	apiReadStore := budgetedRoot.ForSubsystem(store.SubsystemAPIRead)
	gqlBudgetStore := budgetedRoot.ForSubsystem(store.SubsystemGraphQL)

	wh := webhook.NewNotifier(subStore, log)

	// Wire the spec cache and enricher for spec-decoded event views.
	// The cache is keyed by wasm hash with a TTL; the fetcher doubles as
	// the wasm-hash resolver so contract upgrades (a changed hash)
	// invalidate the previously cached spec automatically.
	specFetcher := spec.NewFetcher(rpcClient)
	cacheOpts := []spec.Option{
		spec.WithWasmHashResolver(specFetcher),
		spec.WithLogger(log),
	}
	// The spec cache is per-process, so a change that alters what a
	// contract decodes to has to be published for the other replicas to
	// pick up. Postgres is the shared dependency; the SQLite and
	// ClickHouse deployments run single-process and keep working without
	// it.
	if pg != nil {
		cacheOpts = append(cacheOpts, spec.WithInvalidationPublisher(pg))
	}
	specCache := spec.NewCache(st, cacheOpts...)
	specEnricher := spec.NewEnricher(specFetcher, specCache, log, st)

	// Subscribe to the invalidation channel: every replica evicts a
	// contract's cached spec when another replica changes it. Without
	// this, an override written through one replica is not seen by the
	// others until their own cache expires, so the same request decodes
	// differently depending on which replica served it.
	if pg != nil {
		listener := &store.SpecInvalidationListener{
			DatabaseURL: cfg.DatabaseURL,
			Logger:      log,
			OnInvalidation: func(contractID string) {
				specCache.ApplyRemoteInvalidation(contractID)
				metrics.SpecInvalidationsReceived.Inc()
				log.Debug("applied a spec cache invalidation from another replica",
					"contract_id", contractID)
			},
			OnReconnect: func() {
				// A reconnect may have missed notifications, so nothing
				// the cache holds can be trusted.
				specCache.Clear()
				log.Info("cleared the spec cache after reconnecting to the invalidation channel")
			},
		}
		go func() {
			if err := listener.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Error("spec invalidation listener stopped", "error", err)
			}
		}()
	}

	// Wrap the raw RPC client so per-method error totals are tracked and
	// surfaced via /stats. specFetcher already holds a reference to the
	// unwrapped client (spec lookups are not counted as ingestion errors).
	countingClient := rpc.NewCountingClient(rpcClient)
	api.SetRPCCounter(countingClient)

	// Advisory lock: when enabled (opt-in), acquire a Postgres advisory
	// lock keyed by the RPC URL so a second instance targeting the same
	// network yields ingestion to the lock holder. The API server still
	// runs so the passive instance can serve reads.
	ingesterEnabled := true
	if cfg.IngestionLockEnabled {
		lockKey := store.AdvisoryLockKey(cfg.RPCURL)
		// Only Postgres-backed stores support advisory locks; ClickHouse
		// and other backends skip silently.
		if pg, ok := st.(*store.Postgres); ok {
			lockConn, acquired, err := pg.TryAdvisoryLock(ctx, lockKey)
			if err != nil {
				return fmt.Errorf("advisory lock: %w", err)
			}
			if acquired {
				defer lockConn.Release() // releases lock + connection on shutdown
				log.Info("acquired ingestion advisory lock",
					"key", lockKey, "rpc_url", cfg.RPCURL)
			} else {
				log.Warn("ingestion advisory lock held by another instance; skipping ingestion",
					"key", lockKey, "rpc_url", cfg.RPCURL)
				ingesterEnabled = false
			}
		} else {
			log.Warn("INGESTION_LOCK_ENABLED is set but the store is not Postgres; skipping advisory lock")
		}
	}

	// The decoder is wrapped in a memoizing cache: ingestion re-decodes the
	// same topic symbols and values constantly, so hashing the raw XDR and
	// serving repeats from an LRU removes that redundant work.
	ing := ingester.New(countingClient, ingesterStore, decode.NewCachingDecoder(decode.XDRDecoder{}, 0), log, ingester.Options{
		PollInterval:            cfg.PollInterval,
		PollIntervalMin:         cfg.PollIntervalMin,
		PollIntervalMax:         cfg.PollIntervalMax,
		StartLedger:             cfg.StartLedger,
		StartLedgerRaw:          cfg.StartLedgerRaw,
		RetentionLedgers:        cfg.RetentionLedgers,
		PageLimit:               cfg.IngestPageSize,
		WriteBatchSize:          cfg.IngestBatchSize,
		LagWarnLedgers:          cfg.LagWarnLedgers,
		SweepConcurrency:        cfg.SweepConcurrency,
		MaxEventsPerCycle:       cfg.MaxEventsPerCycle,
		BatchSize:               cfg.BatchSize,
		BatchTargetLatency:      cfg.BatchTargetLatency,
		BatchMaxBackoff:         cfg.BatchMaxBackoff,
		MinBackoff:              cfg.IngesterMinBackoff,
		MaxBackoff:              cfg.IngesterMaxBackoff,
		ReorgConfirmationWindow: cfg.ReorgConfirmationWindow,
		ReorgRescanInterval:     cfg.ReorgRescanInterval,
		SkipContracts:           cfg.SkipContracts,
		Network:                 cfg.Network,
	}).WithBroadcaster(bcast)
	ing.SetNotifier(wh)
	// Wire the same store as the dead-letter sink: events that fail to
	// decode/persist land in the dead_letters table instead of
	// stalling the cycle (issue #131).
	ing.SetDeadLetterSink(ingesterStore)
	// Exposes the adaptive poll interval via /stats (issue #146). Always
	// registered — there is exactly one Ingester per process even when
	// INGESTION_LOCK_ENABLED causes its Run loop to be skipped.
	api.SetIngester(ing)
	yieldCtl := store.CombineYieldControllers(ing.LagCoordinator(), poolBudget)

	// SIGHUP config hot-reload (issue #148): re-reads and validates the
	// full environment on every SIGHUP, then applies only the safe subset
	// (poll interval, log level) to the already-running ingester/logger.
	// Topology (DATABASE_URL, RPC_URL(S), LOG_FORMAT) never changes live —
	// a differing value there is logged and ignored rather than failing
	// the reload, since it can't be applied to the already-constructed
	// store/RPC client/log handler without a restart. A validation failure
	// in the new config rejects the whole reload and leaves the running
	// configuration untouched. This only applies to the long-running
	// indexer; the one-shot subcommands have no reload path.
	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)
	go func() {
		activeCfg := cfg
		for {
			select {
			case <-ctx.Done():
				return
			case <-hupCh:
				reloaded, err := applyReload(activeCfg, log, ing, logLevel)
				if err != nil {
					log.Error("config reload via SIGHUP rejected; keeping previous configuration", "error", err)
					continue
				}
				activeCfg = reloaded
			}
		}
	}()

	// The auditor and its request-rate budget are constructed lazily:
	// AUDIT_ENABLED=false (the default) means a binary identical to a
	// pre-audit build, so we skip every allocation.
	var aud *audit.Auditor
	if cfg.AuditEnabled {
		budget, err := rpc.NewBudget(cfg.AuditMaxRPS, cfg.AuditBudgetShare)
		if err != nil {
			return err
		}
		auditClient := audit.NewBudgetedClient(countingClient, budget)
		aud = audit.New(auditClient, maintStore, ing, log, audit.Options{
			PollInterval:      cfg.AuditPollInterval,
			BatchLedgers:      cfg.AuditBatchLedgers,
			LagThreshold:      cfg.AuditLagThreshold,
			MaxRepairAttempts: cfg.AuditMaxRepair,
			FindingMaxLedgers: cfg.AuditFindingMaxLgrs,
			LagController:     yieldCtl,
		})
		// Expose the auditor's counters via /stats so operators don't need
		// to parse logs to see pass/finding rates.
		api.SetAuditor(aud)
	}
	// With multi-tenancy, both retention jobs apply per-tenant policies
	// (#1249): a shared contract's events are kept for the longest horizon
	// of the tenants entitled to it. Only the Postgres backend has tenant
	// storage, and MULTI_TENANT refuses any other backend further down.
	var retentionPolicies store.RetentionPolicyStore
	if cfg.MultiTenant {
		retentionPolicies = maintStore
	}
	var retPruner *store.RetentionPruner
	if cfg.RetentionAge > 0 {
		retPruner = store.NewRetentionPruner(maintStore, log, store.RetentionOptions{
			Age:          cfg.RetentionAge,
			PollInterval: cfg.RetentionPoll,
			Policies:     retentionPolicies,
		})
	}

	// The pruner is constructed lazily: when neither RETENTION_MAX_AGE nor
	// RETENTION_MIN_LEDGER is set, the pruner is a no-op goroutine that
	// returns immediately. Only when at least one retention policy is
	// configured does it allocate a goroutine and a metrics struct.
	//
	// When ARCHIVE_BUCKET is set, an archiver is created to export events
	// to S3-compatible storage before pruning. Archival is optional and
	// idempotent: without ARCHIVE_* vars, the binary behaves identically
	// to the pre-archive build.
	var arch *archive.Archiver
	if cfg.ArchiveEnabled() {
		archTLS, _, tlsErr := cfg.OutboundArchiveTLSConfig(log)
		if tlsErr != nil {
			return fmt.Errorf("configuring archive TLS: %w", tlsErr)
		}
		var err error
		aArchiverOpts := archive.Options{
			Bucket:          cfg.ArchiveBucket,
			Prefix:          cfg.ArchivePrefix,
			Endpoint:        cfg.ArchiveEndpoint,
			Region:          cfg.ArchiveRegion,
			AccessKeyID:     cfg.ArchiveAccessKeyID,
			SecretAccessKey: cfg.ArchiveSecretAccessKey,
			UseSSL:          cfg.ArchiveUseSSL,
			TLSConfig:       archTLS,
			MaxRetries:      cfg.ArchiveMaxRetries,
			Logger:          log,
			LagController:   yieldCtl,
		}
		arch, err = archive.New(maintStore, aArchiverOpts)
		if err != nil {
			return fmt.Errorf("initializing archive: %w", err)
		}
		log.Info("archive enabled",
			"bucket", cfg.ArchiveBucket,
			"prefix", cfg.ArchivePrefix,
			"before_prune", cfg.ArchiveBeforePrune,
		)
	}

	// Expose spec-cache hit/miss metrics via /stats.
	api.SetSpecCache(specCache)

	prn := pruner.NewWithArchiver(maintStore, log, pruner.Options{
		MaxAge:             cfg.RetentionMaxAge,
		MinLedger:          cfg.RetentionMinLedger,
		BatchSize:          cfg.RetentionBatchSize,
		Pause:              cfg.RetentionPause,
		Interval:           cfg.RetentionInterval,
		ArchiveBeforePrune: cfg.ArchiveBeforePrune,
		LagController:      yieldCtl,
		Policies:           retentionPolicies,
	}, arch)
	if prn.Enabled() {
		api.SetPruner(prn)
	}

	// Per-client HTTP rate limiter. Disabled when RATE_LIMIT_RPS or
	// RATE_LIMIT_BURST is unset; the limiter is then a pass-through and
	// its cleanup goroutine is never started.
	limiterOpts := []api.LimiterOption{
		api.WithHourlyQuota(cfg.HourlyQuota),
		api.WithDailyQuota(cfg.DailyQuota),
	}
	if cfg.MultiTenant {
		// Key buckets on the authenticated tenant rather than the source
		// IP, so a tenant's quota follows its identity across however many
		// addresses it calls from.
		limiterOpts = append(limiterOpts,
			api.WithLimitResolver(api.TenantLimitResolver(cfg.RateLimitRPS, cfg.RateLimitBurst)))
	}
	limiter := api.NewRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst, cfg.RateLimitTrustedProxy, limiterOpts...)
	limiter.Start(ctx)
	defer limiter.Stop()

	// Guarded store for API-originated reads with timeout and slow-query logging.
	guardOpts := store.GuardedStoreOptions{
		Timeout:            cfg.APIQueryTimeout,
		SlowQueryThreshold: cfg.APISlowQueryThreshold,
		Logger:             log,
	}
	apiStore := store.NewGuardedStore(apiReadStore, guardOpts)
	gqlStore := store.NewGuardedStore(gqlBudgetStore, guardOpts)
	api.SetMaxLimit(cfg.APIMaxLimit)

	apiServer := api.New(apiStore, countingClient, log, cfg.APIKey, specEnricher).WithBroadcaster(bcast)
	// A spec override written here changes what a contract decodes to, so
	// the other replicas have to be told — otherwise they keep serving the
	// old spec until their own cache expires.
	if pg != nil {
		apiServer.SetSpecInvalidationPublisher(pg)
	}
	apiServer.SetStatsTTL(cfg.StatsCacheTTL)
	apiServer.SetRateLimiter(limiter)
	apiServer.SetCostBudget(api.NewCostBudget(cfg.CostBudgetCapacity, cfg.CostBudgetRefillPerSec,
		api.WithGraphQLEstimator(graphql.EstimateQueryCost)))
	if cfg.APIKeyAuthEnabled {
		log.Info("api key authentication enabled", "gated", "write/streaming/subscriptions routes")
	}
	apiServer.WithAPIKeyAuth(cfg.APIKeyAuthEnabled)
	apiServer.SetMetricsEnabled(cfg.MetricsEnabled)
	apiServer.SetCompressMinSize(cfg.CompressMinSize)
	apiServer.SetHTTPRequestBodyLimit(cfg.HTTPRequestBodyLimit)
	apiServer.SetHTTPResponseBodyLimit(cfg.HTTPResponseBodyLimit)
	apiServer.SetMaxDecompressedBodySize(cfg.HTTPDecompressedBodyLimit)
	apiServer.SetEndpointRequestBodyLimits(cfg.HTTPEndpointBodyLimits)
	apiServer.SetExportMaxRange(cfg.ExportMaxRange)
	apiServer.SetDefaultNetwork(cfg.Network)
	apiServer.SetCORSConfig(api.CORSConfig{
		AllowedOrigins: cfg.CORSAllowedOrigins,
		AllowedMethods: cfg.CORSAllowedMethods,
		AllowedHeaders: cfg.CORSAllowedHeaders,
		ExposedHeaders: cfg.CORSExposedHeaders,
	})

	// GraphQL transport: reads against the GraphQL-budgeted store + spec enricher
	// the REST handlers use. Dev-mode playground is gated on
	// GRAPHQL_PLAYGROUND. The schema is the same shape as
	// internal/api/graphql/schema.graphqls.
	gqlHandler, gqlErr := graphql.New(graphqlServerDeps(gqlStore, specEnricher), log, cfg.GraphQLPlayground)
	if gqlErr != nil {
		return fmt.Errorf("constructing graphql handler: %w", gqlErr)
	}
	apiServer.SetGraphQLHandler(gqlHandler, gqlHandler.PlaygroundHandler())

	if cfg.MultiTenant {
		// Tenancy lives in tables (tenants, grants, tenant_api_keys, usage) that
		// only the Postgres backend has. Refusing at startup is the whole
		// point: silently running a ClickHouse deployment with MULTI_TENANT
		// set would mean an operator believing a boundary is enforced when
		// there is none, which is the one failure this feature must not have.
		tenants, ok := st.(store.TenantStore)
		if !ok {
			return fmt.Errorf(
				"MULTI_TENANT=true requires a backend with tenant storage, but %T has none; use a postgres:// DATABASE_URL", st)
		}
		apiServer = apiServer.WithMultiTenancy(tenants, api.MultiTenantOptions{
			MaxWatchedContracts: cfg.MultiTenantMaxWatched,
			UsageFlushInterval:  cfg.MultiTenantUsageFlush,
			StreamScopeSync:     cfg.MultiTenantStreamScopeSync,
			DefaultRetention:    cfg.DefaultEventRetention(),
		})
		if err := bootstrapAdminKey(ctx, tenants, cfg.MultiTenantBootstrapKey, log); err != nil {
			return err
		}
		usage := apiServer.Usage()
		usage.Start(ctx)
		defer usage.Stop()
		log.Info("multi-tenant mode enabled",
			"max_watched_contracts", cfg.MultiTenantMaxWatched,
			"stream_scope_sync", cfg.MultiTenantStreamScopeSync)
	}

	srvTLS, _, tlsErr := cfg.ServerTLSConfig(log)
	if tlsErr != nil {
		return fmt.Errorf("configuring HTTP server TLS: %w", tlsErr)
	}
	if cfg.MTLSEnabled || len(cfg.TLSClientAllowedIdentities) > 0 || cfg.TLSClientTenantMap != "" {
		tenantMap, mapErr := config.ParseTenantCertMap(cfg.TLSClientTenantMap)
		if mapErr != nil {
			return mapErr
		}
		apiServer.SetMTLSConfig(api.MTLSConfig{
			Enabled:           cfg.MTLSEnabled,
			AllowedIdentities: cfg.TLSClientAllowedIdentities,
			TenantMap:         tenantMap,
		})
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiServer.Router(),
		TLSConfig:         srvTLS,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
	}
	if cfg.APIKey == "" {
		log.Warn("API_KEY env is unset; watched-contracts endpoints will reject every request with 503")
	} else {
		log.Info("watched-contracts endpoints are auth-gated")
	}
	if len(cfg.CORSAllowedOrigins) > 0 {
		log.Info("cors enabled", "origins", strings.Join(cfg.CORSAllowedOrigins, ","))
	}

	// Six reporters can write here: http, webhook, ingester, auditor,
	// retention pruner, and pruner. The buffer must hold all of them so
	// no goroutine parks on a send while shutdown is still draining.
	errCh := make(chan error, 6)
	go runWebhook(ctx, wh, errCh)

	// Start the ingester only when the advisory lock was acquired (or
	// when lock enforcement is disabled). The goroutine is skipped
	// when another instance holds the lock.
	remaining := 2 // http server + webhook
	if ingesterEnabled {
		remaining++ // + ingester
		go func() {
			log.Info("ingester starting", requestid.Field, requestid.JobIngester,
				"rpc_urls", rpcURLsForLog(cfg), "poll_interval", cfg.PollInterval)
			if err := ing.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- fmt.Errorf("ingester: %w", err)
			} else {
				errCh <- nil
			}
		}()
	}
	go func() {
		log.Info("http api listening", "addr", cfg.HTTPAddr, "mtls_enabled", cfg.MTLSEnabled)
		var serveErr error
		if server.TLSConfig != nil {
			serveErr = server.ListenAndServeTLS("", "")
		} else {
			serveErr = server.ListenAndServe()
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", serveErr)
		} else {
			errCh <- nil
		}
	}()

	// The auditor runs alongside ingestion and reports into the same
	// error channel when enabled.
	if aud != nil {
		remaining++ // + auditor
		go func() {
			log.Info("auditor starting", requestid.Field, requestid.JobAuditor,
				"budget_share", cfg.AuditBudgetShare,
				"batch_ledgers", cfg.AuditBatchLedgers,
				"lag_threshold", cfg.AuditLagThreshold,
				"max_repair_attempts", cfg.AuditMaxRepair)
			if err := aud.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- fmt.Errorf("auditor: %w", err)
			} else {
				errCh <- nil
			}
		}()
	}
	if retPruner != nil {
		remaining++ // + age-based retention pruner
		go func() {
			log.Info("event retention pruning starting", "age", cfg.RetentionAge, "poll_interval", cfg.RetentionPoll)
			if err := retPruner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- fmt.Errorf("retention pruner: %w", err)
			} else {
				errCh <- nil
			}
		}()
	}

	// The pruner goroutine always runs; without a retention policy it
	// returns immediately and reports nil so shutdown accounting holds.
	remaining++ // + pruner
	go func() {
		if prn.Enabled() {
			log.Info("pruner starting", requestid.Field, requestid.JobPruner,
				"tenant_policies", retentionPolicies != nil,
				"max_age", cfg.RetentionMaxAge,
				"min_ledger", cfg.RetentionMinLedger,
				"batch_size", cfg.RetentionBatchSize,
				"pause", cfg.RetentionPause,
				"interval", cfg.RetentionInterval)
		}
		if err := prn.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- fmt.Errorf("pruner: %w", err)
		} else {
			errCh <- nil
		}
	}()

	// A nil report is a component that finished cleanly before any
	// shutdown was requested — the disabled pruner emits one the moment
	// it starts. Reading that as "a component died" used to tear the
	// process down a second after boot. Only the shutdown signal or a
	// non-nil report ends the loop; every report, nil or not, consumes
	// exactly one slot of the accounting above, so the drain below waits
	// for precisely the messages that are still outstanding.
	var firstErr error
	stopping := false
	for !stopping {
		select {
		case <-ctx.Done():
			log.Info("shutdown signal received")
			// Drop the SIGINT/SIGTERM registration right away: from
			// here on a second signal takes the runtime's default
			// action and forces immediate exit, instead of being
			// swallowed while a stuck drain runs out the grace
			// period. stop() is idempotent with the deferred call
			// at function exit.
			stop()
			stopping = true
		case err := <-errCh:
			remaining--
			if err != nil {
				firstErr = err
				stop()
				stopping = true
			}
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown", "error", err)
	}
	for ; remaining > 0; remaining-- {
		if err := <-errCh; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	log.Info("shutdown complete")
	return firstErr
}

// watchListOverrideStore supplies the environment-configured watch list
// to a dry-run without writing those rows to the store. The embedded Store
// still provides the read methods needed to resolve the existing cursor and
// filter state.
type watchListOverrideStore struct {
	store.Store
	watched []store.WatchedContract
}

func (s watchListOverrideStore) ListWatchedContracts(ctx context.Context) ([]store.WatchedContract, error) {
	existing, err := s.Store.ListWatchedContracts(ctx)
	if err != nil {
		return nil, err
	}
	out := append([]store.WatchedContract(nil), existing...)
	seen := make(map[string]struct{}, len(out)+len(s.watched))
	for _, contract := range out {
		seen[contract.ContractID] = struct{}{}
	}
	for _, contract := range s.watched {
		if _, ok := seen[contract.ContractID]; ok {
			continue
		}
		seen[contract.ContractID] = struct{}{}
		out = append(out, contract)
	}
	return out, nil
}

// GetIngestionStateForNetwork preserves the ingester's optional network-
// scoped state seam when the underlying store provides it. Without this
// method, wrapping a store for WATCHED_CONTRACTS would accidentally make
// the preview read the unscoped/default network instead.
func (s watchListOverrideStore) GetIngestionStateForNetwork(ctx context.Context, network string) (store.IngestionState, error) {
	if scoped, ok := s.Store.(interface {
		GetIngestionStateForNetwork(context.Context, string) (store.IngestionState, error)
	}); ok {
		return scoped.GetIngestionStateForNetwork(ctx, network)
	}
	return s.GetIngestionState(ctx)
}

func watchedContracts(ids []string, network string) []store.WatchedContract {
	out := make([]store.WatchedContract, len(ids))
	for i, id := range ids {
		out[i] = store.WatchedContract{ContractID: id, Network: network}
	}
	return out
}

func newRPCClient(cfg config.Config, log *slog.Logger) rpc.Client {
	return rpc.NewRetryClient(
		rpc.NewHTTPClient(
			cfg.RPCURL,
			rpc.WithRateLimitRPS(cfg.RPCRateLimit),
			rpc.WithHTTPTimeout(cfg.RPCHTTPTimeout),
		),
		rpc.RetryConfig{
			MaxAttempts: cfg.RPCMaxAttempts,
			BaseBackoff: cfg.RPCBaseBackoff,
			MaxBackoff:  cfg.RPCMaxBackoff,
			Jitter:      cfg.RPCJitter,
			Logger:      log,
		})
}

func ingesterOptionsFromConfig(cfg config.Config, dryRun bool) ingester.Options {
	return ingester.Options{
		PollInterval:            cfg.PollInterval,
		PollIntervalMin:         cfg.PollIntervalMin,
		PollIntervalMax:         cfg.PollIntervalMax,
		StartLedger:             cfg.StartLedger,
		StartLedgerRaw:          cfg.StartLedgerRaw,
		RetentionLedgers:        cfg.RetentionLedgers,
		PageLimit:               cfg.IngestPageSize,
		WriteBatchSize:          cfg.IngestBatchSize,
		LagWarnLedgers:          cfg.LagWarnLedgers,
		SweepConcurrency:        cfg.SweepConcurrency,
		MaxEventsPerCycle:       cfg.MaxEventsPerCycle,
		BatchSize:               cfg.BatchSize,
		BatchTargetLatency:      cfg.BatchTargetLatency,
		BatchMaxBackoff:         cfg.BatchMaxBackoff,
		MinBackoff:              cfg.IngesterMinBackoff,
		MaxBackoff:              cfg.IngesterMaxBackoff,
		ReorgConfirmationWindow: cfg.ReorgConfirmationWindow,
		ReorgRescanInterval:     cfg.ReorgRescanInterval,
		Network:                 cfg.Network,
		DryRun:                  dryRun,
	}
}

// runWebhook runs the webhook delivery pool and reports its result to
// errCh. The pool counts toward shutdown accounting (remaining in run),
// so the report is not optional: Notifier.Run returns as soon as ctx is
// cancelled, and the drain loop below waits for exactly one message per
// component. The webhook used to be launched without a report, which
// left the drain waiting for a component that never spoke — every
// graceful shutdown hung until SIGKILL (issue #1002).
func runWebhook(ctx context.Context, wh *webhook.Notifier, errCh chan<- error) {
	wh.Run(ctx)
	errCh <- nil
}

// bootstrapAdminKey installs MULTI_TENANT_BOOTSTRAP_KEY as a credential for
// the seeded "default" admin tenant, so a fresh multi-tenant install has a
// way to mint its first real keys.
//
// Without this an operator enabling MULTI_TENANT=true locks themselves out
// completely: every endpoint demands a key, and the only endpoint that
// issues keys demands an admin key. The bootstrap value is a plaintext
// credential in the environment, which is why it is opt-in and why the log
// line nudges toward replacing it — it exists to be used once and revoked.
//
// Re-running with the same value is a no-op, so restarts are safe.
func bootstrapAdminKey(ctx context.Context, ts store.TenantStore, key string, log *slog.Logger) error {
	if key == "" {
		return nil
	}
	prefix, digest, ok := api.ParseAPIKeyForBootstrap(key)
	if !ok {
		return fmt.Errorf("MULTI_TENANT_BOOTSTRAP_KEY is not a valid key; " +
			"generate one with `sorotrail help` format st_<12 chars>_<secret>")
	}
	tenant, err := ts.GetTenantByName(ctx, "default")
	if err != nil {
		return fmt.Errorf("loading default tenant: %w", err)
	}
	err = ts.CreateTenantAPIKeyIfAbsent(ctx, tenant.ID, "bootstrap", prefix, digest)
	if err != nil {
		return fmt.Errorf("installing bootstrap key: %w", err)
	}
	log.Warn("bootstrap admin key installed from MULTI_TENANT_BOOTSTRAP_KEY; "+
		"mint per-tenant keys via POST /admin/tenants/{id}/keys and revoke this one",
		"tenant", tenant.Name, "prefix", prefix)
	return nil
}

func newLogger(level, format string) *slog.Logger {
	log, _ := newLoggerWithLevel(level, format)
	return log
}

// newLoggerWithLevel builds a logger exactly like newLogger, but also
// returns the slog.LevelVar backing its handler. slog handlers don't
// support swapping their level after construction, so a caller that needs
// to adjust the effective log level in place at runtime — the long-running
// indexer's SIGHUP config-reload handler — holds onto the returned
// LevelVar and calls Set on it instead of rebuilding the logger/handler.
// The one-shot subcommands (replay/backfill/index-addresses) have no
// reload path, so they keep using the simpler newLogger.
func newLoggerWithLevel(level, format string) (*slog.Logger, *slog.LevelVar) {
	var levelVar slog.LevelVar
	levelVar.Set(config.ParseLogLevel(level))
	opts := &slog.HandlerOptions{Level: &levelVar}
	var h slog.Handler
	switch strings.ToLower(format) {
	case "json":
		h = slog.NewJSONHandler(os.Stdout, opts)
	default:
		h = slog.NewTextHandler(os.Stdout, opts)
	}
	return slog.New(h), &levelVar
}

// graphqlServerDeps wraps the live store + enricher into the typed
// bundle the GraphQL Handler consumes. Centralising the cast here
// keeps the route wiring in main.go one line wide.
func graphqlServerDeps(st store.Store, enricher api.Enricher) api.ServerDeps {
	return api.ServerDeps{Store: st, Enricher: enricher}
}

// rpcURLsForLog returns the RPC endpoints to log at startup. An RPC URL may
// carry basic-auth credentials in its userinfo, so the password is masked
// before the value reaches the logger; RPC_URLS (the failover endpoints)
// takes priority when set, otherwise the single RPC_URL is reported. Empty
// entries are dropped so an unconfigured config logs as an empty list rather
// than a single blank string.
func rpcURLsForLog(cfg config.Config) []string {
	var urls []string
	if len(cfg.RPCURLS) > 0 {
		urls = cfg.RPCURLS
	} else {
		urls = []string{cfg.RPCURL}
	}
	out := make([]string, 0, len(urls))
	for _, raw := range urls {
		if raw == "" {
			continue
		}
		out = append(out, redactURLUserinfo(raw))
	}
	return out
}

// redactURLUserinfo masks the password portion of a URL's userinfo so
// basic-auth credentials never reach log output. URLs without a password
// — and unparseable ones, which config validation already rejects — are
// returned unchanged.
func redactURLUserinfo(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw
	}
	if u.User != nil {
		if _, has := u.User.Password(); has {
			u.User = url.UserPassword(u.User.Username(), "***")
		}
	}
	return u.String()
}

// isSQLiteURL reports whether databaseURL selects the SQLite backend.
func isSQLiteURL(databaseURL string) bool {
	for _, p := range []string{"sqlite:", "sqlite3:", "file:"} {
		if strings.HasPrefix(databaseURL, p) {
			return true
		}
	}
	return false
}

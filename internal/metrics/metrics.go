// Package metrics exports Prometheus instrumentation for SoroTrail.
//
// Pipeline counters, histograms, and gauges (sorotrail_*) are registered with
// the default Prometheus registry so promhttp.Handler() picks them up
// automatically; HTTPMetrics owns a per-server request-duration histogram
// served at GET /metrics alongside the global metrics.
package metrics

import (
	"net/http"

	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// EventsIngested counts every event successfully persisted (including
	// duplicates that hit the ON CONFLICT DO NOTHING path — the metric
	// reflects the throughput of the pipeline, not only net-new rows).
	EventsIngested = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_events_ingested_total",
		Help: "Total number of events ingested (including duplicates resolved by idempotent upsert).",
	})

	// IngestErrors counts terminal failures during an ingestion pass
	// (RPC errors, decode failures, DB write failures). It does not
	// count retry attempts — only passes that end in an error.
	IngestErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_ingest_errors_total",
		Help: "Total number of ingestion passes that failed with an error.",
	})

	// DeadLettersTotal counts poison events quarantined to the dead-letter
	// sink during ingestion, labelled by reason (decode | store) (#1240).
	DeadLettersTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_dead_letters_total",
		Help: "Total number of poison events recorded in the dead-letter table, labelled by reason (decode | store).",
	}, []string{"reason"})

	// RPCCallLatency records the wall-clock duration of a single
	// JSON-RPC call (HTTP round trip + body read + unmarshal), labelled
	// by method (a fixed enum: getEvents, getLatestLedger, getHealth,
	// getLedgerEntries, simulateTransaction) and outcome (success |
	// error). The histogram's _count for a (method, outcome) pair is the
	// call total, so this single metric answers both "how slow" and
	// "how many, and how many failed".
	RPCCallLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sorotrail_rpc_call_duration_seconds",
		Help:    "RPC call latency in seconds (HTTP round trip + body read + parse), labelled by method and outcome.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "outcome"})

	// RPCRetriesTotal counts every retry attempt issued by RetryClient
	// (attempts after the first). reason is where the wait came from:
	// "backoff" for the computed exponential schedule, "retry_after"
	// for a provider-supplied 429 Retry-After hint.
	RPCRetriesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_rpc_retries_total",
		Help: "Total number of RPC retry attempts, labelled by method and reason (backoff | retry_after).",
	}, []string{"method", "reason"})

	// RPCBackoffSeconds is the cumulative wall-clock time spent sleeping
	// between retries. A long tail here means the provider (or our own
	// rate limiter) is throttling us, which is cheap to spot next to the
	// retry count.
	RPCBackoffSeconds = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_rpc_backoff_seconds_total",
		Help: "Total seconds spent sleeping between RPC retries, labelled by method.",
	}, []string{"method"})

	// RPCFailoversTotal counts failover events in the multi-provider
	// client: "switch" when traffic moved to a different provider,
	// "reanchor" when a cursor request hit ErrFailoverReanchor and the
	// caller had to discard its cursor.
	RPCFailoversTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_rpc_failovers_total",
		Help: "Total number of RPC provider failover events, labelled by reason (switch | reanchor).",
	}, []string{"reason"})

	// RPCCircuitBreakerState exposes the circuit breaker's current state
	// as a 0/1 gauge per state (closed | open | half-open), so a stuck
	// breaker is visible at a glance and PromQL can alert on
	// sorotrail_rpc_circuit_breaker_state{state="open"} == 1.
	RPCCircuitBreakerState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sorotrail_rpc_circuit_breaker_state",
		Help: "Circuit breaker state as a 0/1 gauge per state (closed | open | half-open).",
	}, []string{"state"})

	// RPCProviderState exposes each failover provider's health state as
	// a 0/1 gauge per (provider, state) pair (active | degraded | down).
	// The provider label is the URL's hostname only — credentials and
	// scheme are never exposed (see rpc.providerLabel).
	RPCProviderState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sorotrail_rpc_provider_state",
		Help: "Per-provider failover health state as a 0/1 gauge per state (active | degraded | down).",
	}, []string{"provider", "state"})

	// RPCProviderDemotionsTotal counts every time a failover provider is
	// demoted, labelled by provider hostname and the reason for demotion
	// (consecutive_errors | behind_cursor | retention_gap | network_mismatch | divergence).
	RPCProviderDemotionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_rpc_provider_demotions_total",
		Help: "Total number of RPC provider demotions, labelled by provider and reason.",
	}, []string{"provider", "reason"})

	// RPCProviderPromotionsTotal counts every time a demoted failover
	// provider passes probation and is promoted back to active, labelled by
	// provider hostname.
	RPCProviderPromotionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_rpc_provider_promotions_total",
		Help: "Total number of RPC provider promotions back to active, labelled by provider.",
	}, []string{"provider"})

	// DBWriteLatency records the wall-clock duration of a database write
	// operation (batch upsert, replace-in-range, etc.).
	DBWriteLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "sorotrail_db_write_duration_seconds",
		Help:    "Database write latency in seconds (batch insert/upsert/repair).",
		Buckets: prometheus.DefBuckets,
	})

	// DBQueryDuration records the wall-clock duration of a store operation.
	// It is labelled by operation (the Store method name, a bounded set) and
	// covers reads and writes alike, so a slow database is attributable to a
	// specific operation rather than showing up only as a slow API.
	DBQueryDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sorotrail_db_query_duration_seconds",
		Help:    "Store operation duration in seconds, labelled by operation.",
		Buckets: prometheus.DefBuckets,
	}, []string{"operation"})

	// DBOperationsTotal counts every store operation by method name and
	// outcome. The operation label is a fixed enum of Store method names and
	// never a contract id, so cardinality is bounded. Errors are counted
	// separately from successes so a failing backend is a direct query rather
	// than something inferred by subtracting histograms. Cancellations are
	// reported as "cancelled" rather than "error" so that client disconnects
	// and request timeouts do not inflate the server error rate.
	DBOperationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_db_operations_total",
		Help: "Total store operations, labelled by operation and outcome (success | error | cancelled).",
	}, []string{"operation", "outcome"})

	// DBAttributedCostSeconds records cumulative database wall-clock time
	// attributed to the originating HTTP route pattern or background job and
	// opaque tenant bucket (#1278).
	DBAttributedCostSeconds = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_db_attributed_cost_seconds_total",
		Help: "Cumulative database query time in seconds attributed by originator, operation, and tenant.",
	}, []string{"originator", "operation", "tenant"})

	// DBAttributedQueriesTotal counts database operations attributed to their
	// originating route or background job and opaque tenant bucket (#1278).
	DBAttributedQueriesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_db_attributed_queries_total",
		Help: "Total database queries attributed by originator, operation, tenant, and outcome.",
	}, []string{"originator", "operation", "tenant", "outcome"})

	// CostBudgetConsumedTotal counts cost units charged against per-tenant
	// cost budgets (#1242), by opaque tenant bucket.
	CostBudgetConsumedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sorotrail_cost_budget_consumed_total",
		Help: "Total query cost units charged against per-tenant cost budgets, by tenant.",
	}, []string{"tenant"})

	// CostEstimatedTotal counts the cost units estimated before execution for
	// requests charged against a cost budget. Against
	// CostBudgetConsumedTotal (actual units) it shows estimator drift (#1242).
	CostEstimatedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_cost_estimated_total",
		Help: "Total query cost units estimated before execution for requests charged against a cost budget.",
	})

	// DBCircuitBreakerState exposes the database circuit breaker's current
	// state as a 0/1 gauge per state (closed | open | half-open) (#1282).
	DBCircuitBreakerState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sorotrail_db_circuit_breaker_state",
		Help: "Database circuit breaker state as a 0/1 gauge per state (closed | open | half-open).",
	}, []string{"state"})

	// DBDegradedRejectionsTotal counts requests that failed fast because the
	// database circuit breaker was open (#1282).
	DBDegradedRejectionsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_db_degraded_rejections_total",
		Help: "Total store calls rejected fast because the database circuit breaker is open.",
	})

	// DBReplicaLagSeconds exposes the observed replication lag in seconds on
	// the Postgres read replica (sampled via pg_last_xact_replay_timestamp) (#1222).
	DBReplicaLagSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sorotrail_db_replica_lag_seconds",
		Help: "Observed replication lag in seconds on the Postgres read replica (0 when no replica is configured).",
	})

	// DBReplicaFallbacksTotal counts read queries that were routed to the
	// replica but had to fall back to the primary because the replica was
	// unreachable, exceeded the lag ceiling, or had not yet replayed a
	// primary-minted pagination cursor (#1222).
	DBReplicaFallbacksTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_db_replica_fallbacks_total",
		Help: "Total read-only store queries that fell back from the read replica to the primary.",
	})

	// IngestionLag is the number of ledgers the indexer is behind the
	// Stellar RPC chain head. Updated after every ingestion pass that
	// has access to the chain head.
	IngestionLag = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sorotrail_ingestion_lag_ledgers",
		Help: "Number of ledgers the indexer is behind the chain head.",
	})

	// ---- Batch / backpressure instrumentation ----
	// The batch controller that splits a fetch page into many UpsertEvents
	// calls (see ingester.batchController) exposes its heartbeat here so
	// operators can tell at a glance whether ingestion is shaving its
	// batches down or throttling to protect the database at peak.

	// EventBatchWrites counts every UpsertEvents call issued by the
	// ingester with at least one row. When batching is disabled this is
	// exactly one per non-empty page; with batching enabled it reflects
	// how many chunks the adaptive controller split a page into.
	EventBatchWrites = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_event_batch_writes_total",
		Help: "Total number of event store writes (UpsertEvents calls) issued by the ingester.",
	})

	// EventBatchSize is the current batch size the controller feeds the
	// store per write. It stays at the configured maximum while writes are
	// comfortably inside the latency budget and steps down under latency
	// pressure, so a falling gauge is the earliest signal the store is
	// starting to strain.
	EventBatchSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sorotrail_event_batch_size",
		Help: "Current adaptive event batch size used for each store write.",
	})

	// EventBackpressure counts how many times the ingester inserted a
	// deliberate sleep between writes because the store fell behind the
	// latency budget. A non-zero value proves backpressure is firing;
	// paired with EventBackpressureSeconds it explains how much time was
	// spent between the initial surge and the DB catching up.
	EventBackpressure = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_event_backpressure_total",
		Help: "Total number of throttle sleeps inserted between event batch writes.",
	})

	// EventBackpressureSeconds is the cumulative wall-clock time spent
	// sleeping under backpressure. The monetary impact of a surge is
	// best priced in seconds: a long tail here means the DB was slow
	// for a sustained stretch, not just a burst.
	EventBackpressureSeconds = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_event_backpressure_seconds_total",
		Help: "Total seconds spent throttling event writes under backpressure.",
	})
	// ---- End batch instrumentation ----

	// SpecInvalidationsReceived counts the spec-cache invalidations this
	// process applied because another replica said the contract's decoded
	// shape changed. A non-zero value proves the cross-replica fan-out is
	// working; a replica that never invalidates anything while its peers
	// are changing specs is serving stale decodes.
	SpecInvalidationsReceived = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sorotrail_spec_invalidations_received_total",
		Help: "Total number of spec cache invalidations received from other replicas.",
	})

	// DeprecatedHTTPRequestsTotal counts requests to HTTP endpoints marked
	// deprecated in the OpenAPI specification, labelled by route pattern and
	// HTTP method so operators can verify traffic has reached zero before
	// removing an endpoint after its Sunset date.
	DeprecatedHTTPRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "sorotrail_http_deprecated_requests_total",
			Help: "Total HTTP requests to deprecated API endpoints, labelled by route and method.",
		},
		[]string{"route", "method"},
	)

	// TLSCertificateExpiryDays reports the minimum remaining validity in days
	// across active mTLS certificates loaded by the process, so operators can
	// alert before a certificate expires.
	TLSCertificateExpiryDays = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "sorotrail_tls_certificate_expiry_days",
		Help: "Minimum remaining validity in days across active mTLS certificates.",
	})

	// HTTPPayloadSizeRejectionsTotal counts HTTP requests or responses rejected
	// because their size exceeded the configured request, decompressed-stream,
	// or response byte limit (#1283).
	HTTPPayloadSizeRejectionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "sorotrail_http_payload_size_rejections_total",
			Help: "Total HTTP requests or responses rejected for exceeding configured size limits, labelled by route and reason (request_body | decompressed_body | response_body).",
		},
		[]string{"route", "reason"},
	)
)

func init() {
	prometheus.MustRegister(
		EventsIngested,
		IngestErrors,
		DeadLettersTotal,
		RPCCallLatency,
		DBWriteLatency,
		DBQueryDuration,
		DBOperationsTotal,
		DBAttributedCostSeconds,
		DBAttributedQueriesTotal,
		CostBudgetConsumedTotal,
		CostEstimatedTotal,
		DBCircuitBreakerState,
		DBDegradedRejectionsTotal,
		DBReplicaLagSeconds,
		DBReplicaFallbacksTotal,
		IngestionLag,
		EventBatchWrites,
		EventBatchSize,
		EventBackpressure,
		EventBackpressureSeconds,
		RPCRetriesTotal,
		RPCBackoffSeconds,
		RPCFailoversTotal,
		RPCCircuitBreakerState,
		RPCProviderState,
		RPCProviderDemotionsTotal,
		RPCProviderPromotionsTotal,
		SpecInvalidationsReceived,
		DeprecatedHTTPRequestsTotal,
		TLSCertificateExpiryDays,
		HTTPPayloadSizeRejectionsTotal,
	)
}

// Handler returns an http.Handler that serves the /metrics endpoint in
// Prometheus exposition format.
func Handler() http.Handler {
	return promhttp.Handler()
}

// unmatchedRoute labels requests that never reached a registered chi route
// (404s from a totally unknown path). Falling back to r.URL.Path there
// would let clients probing random paths grow the histogram's cardinality
// without bound.
const unmatchedRoute = "unmatched"

// HTTPMetrics holds the HTTP request-duration histogram and the registry
// it's registered against. Each Server owns its own instance (rather than
// using the global Prometheus registry) so tests can construct one per
// case without collectors colliding across parallel tests.
type HTTPMetrics struct {
	registry *prometheus.Registry
	duration *prometheus.HistogramVec
}

// New creates an HTTPMetrics with a fresh registry and registers the
// request-duration histogram against it.
func New() *HTTPMetrics {
	duration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds, labeled by route, method, and status code.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"route", "method", "status"},
	)
	reg := prometheus.NewRegistry()
	reg.MustRegister(duration)
	return &HTTPMetrics{registry: reg, duration: duration}
}

// Middleware records each request's duration in the http_request_duration_seconds
// histogram, labeled with the matched chi route pattern (e.g. "/events/{id}")
// rather than the raw URL path, so cardinality stays bounded regardless of
// how many distinct path parameter values are seen. It must be mounted via
// r.Use so it wraps chi's route matching: the route pattern is only
// resolved in the request context once next.ServeHTTP returns.
func (m *HTTPMetrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)

		route := chi.RouteContext(r.Context()).RoutePattern()
		if route == "" {
			route = unmatchedRoute
		}
		m.duration.WithLabelValues(route, r.Method, strconv.Itoa(ww.Status())).
			Observe(time.Since(start).Seconds())
	})
}

// Handler serves the registered metrics in the Prometheus exposition format.
// It combines the per-server HTTP histogram with the global pipeline metrics
// (counters, latencies, and gauges such as sorotrail_ingestion_lag_ledgers)
// so a single /metrics scrape sees the whole picture.
func (m *HTTPMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(
		prometheus.Gatherers{prometheus.DefaultGatherer, m.registry},
		promhttp.HandlerOpts{Registry: m.registry},
	)
}

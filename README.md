# SoroTrail

[![CI](https://img.shields.io/github/actions/workflow/status/sorotrail/SoroTrail/ci.yml?branch=main&label=CI)](https://github.com/sorotrail/SoroTrail/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/codecov/c/github/sorotrail/SoroTrail?branch=main&label=coverage&logo=codecov)](https://codecov.io/gh/sorotrail/SoroTrail)
[![Go version](https://img.shields.io/github/go-mod/go-version/sorotrail/SoroTrail?filename=go.mod&logo=go)](https://go.dev/doc/install)
[![License](https://img.shields.io/github/license/sorotrail/SoroTrail)](LICENSE)

SoroTrail
A contract event indexer for the Stellar/Soroban network.

Stellar RPC's getEvents method only retains contract events for roughly 24
hours to 7 days. Anyone who needs historical Soroban event data — dapp
dashboards, analytics, audits, notification services — must ingest and store
events themselves before the RPC drops them.


SoroTrail does exactly that: it polls a Stellar RPC endpoint, stores contract
events durably in Postgres or SQLite, and serves them back through a queryable
HTTP API long after the RPC has forgotten them.

```
 Stellar RPC ──getEvents──▶ ingester ──▶ Postgres/SQLite ◀── HTTP API ◀── you
```

## How to run

You need [Go](https://go.dev/doc/install) and an internet connection. No
Docker, database server, API key or wallet.

```sh
git clone https://github.com/sorotrail/SoroTrail.git
cd SoroTrail
go run ./cmd/sorotrail demo
```

The first run downloads dependencies and compiles. The demo then indexes
Stellar testnet into `sorotrail-demo.db` (SQLite) and serves the API on
`127.0.0.1:8080`. In a second terminal:

```sh
curl "http://127.0.0.1:8080/events?contract_id=CCYM4EB2MUU6UWSS737K47EOAXCUF334UPWDBKEKKNR35PAV7GSLTCQH"
curl "http://127.0.0.1:8080/addresses/GBZVHLO3734SLQIS4UZ6COC5ZVSCOED5X2KO35XM25BWCEMGKGF3H36L/summary"
curl "http://127.0.0.1:8080/stats"
```

Or browse the API at <http://127.0.0.1:8080/docs>. To use another port, set
`HTTP_ADDR`, for example `HTTP_ADDR=127.0.0.1:9090`.

The public testnet RPC keeps events for about 7 days. After the demo contract's
events age out, the demo says so and indexes live testnet events instead. The
transactions below stay verifiable on a block explorer until testnet is next
reset.

## Verify it on testnet

The demo uses a Stellar Asset Contract for a test asset, `TRAIL`, created for
this demo. SoroTrail itself is off-chain infrastructure and has no contract of
its own.

Contract:
[`CCYM4EB2MUU6UWSS737K47EOAXCUF334UPWDBKEKKNR35PAV7GSLTCQH`](https://stellar.expert/explorer/testnet/contract/CCYM4EB2MUU6UWSS737K47EOAXCUF334UPWDBKEKKNR35PAV7GSLTCQH)

| Action | Transaction |
|---|---|
| Deploy | [`dc15df4d…d92d123`](https://stellar.expert/explorer/testnet/tx/dc15df4d47b658889e0d26ea1d8f274b437c28abfdfca28df096eb0ccf92d123) |
| Mint | [`686047c5…1abe4d`](https://stellar.expert/explorer/testnet/tx/686047c52bd6b5c35cd1b47b00dd2f374250f9c803e32880035b48f35b1abe4d) |
| Transfer | [`7ddda7ca…d4b3c4`](https://stellar.expert/explorer/testnet/tx/7ddda7ca986f9597c2a672a67bf89b74cf54ee5ee247a18fb62f710858d4b3c4) |
| Transfer back | [`471de6c4…92e765`](https://stellar.expert/explorer/testnet/tx/471de6c4d809049b7320c32729a99e5e9576828d3eb828f1c27953b3bb92e765) |
| Burn | [`c1255a9c…e8a0cd`](https://stellar.expert/explorer/testnet/tx/c1255a9c6bf386ce461dffd607bcd527de4ab817b95ac9a9e2b316e53fe8a0cd) |

## Who it is for

Teams building on Soroban who need contract history that outlives the RPC:
wallet and dapp backends showing account activity, analytics and accounting
jobs, auditors reconstructing what a contract did, and notification services
that cannot afford to miss an event. SoroTrail is self-hosted, so the data
stays in your own database.

## What is unfinished

- `in_successful_call` is always `false` with the current testnet RPC, which no
  longer returns the field it is read from. Do not rely on it.
- SQLite is for local use and small deployments. Some operations, such as
  `/contracts/{id}/stats`, return `501 Not Implemented`; use Postgres for them.
- The ClickHouse backend is not production-ready and the indexer refuses to
  start with it.
- In a full test run on Windows, five tests failed in `internal/config`,
  `internal/store` and `pkg/client`. CI runs on Linux.

SoroTrail predates Stellar Hacks: Full Orbit. Work done for the hackathon: the
`demo` command, SQLite support in the running indexer (startup, address index,
type filter and address summary), the network label on watched-contract events,
and this testnet walkthrough.

## Community

We welcome contributors and expect all participants to follow our
[Code of Conduct](CODE_OF_CONDUCT.md). To report a security issue, use the
private channel described in [SECURITY.md](SECURITY.md).

Run the unit tests before you open a pull request:

```sh
make test
```

## Quickstart
text


### Docker Compose (full stack)

Brings up Postgres and the indexer together — no external database required:

```sh
# Start the full stack in the background
docker compose --profile dev up -d --build

# Check that the API is up, then follow the indexer logs
curl -s http://localhost:8080/health
docker compose --profile dev logs -f indexer
```

This starts Postgres and the indexer against the public Stellar testnet RPC.
Jaeger is also available for local traces. The API is on http://localhost:8080;
watch the logs to see events flow in.

### Docker Compose profiles

Compose services are isolated by environment profile. Choose one profile for
each invocation:

For example, start the development stack with:

```sh
docker compose --profile dev up --build
```

Other common profile workflows:

```sh
# Testing: Postgres only, for host-side integration tests
docker compose --profile test up -d
TEST_DATABASE_URL='postgres://sorotrail:sorotrail@localhost:5432/sorotrail?sslmode=disable' make test-integration

# Production topology: Postgres and indexer, without Jaeger
RPC_URL='https://your-production-rpc.example' docker compose --profile prod up -d --build
```

The `prod` profile defaults to the testnet RPC and the bundled Postgres
service; set `RPC_URL` for the intended network.
The indexer container's Docker healthcheck probes `/readyz` every 10 seconds with
a 5-second timeout, a 30-second startup grace period, and three retries.

To watch specific contracts instead of everything:

Shell

**Container health.** The published image ships with a `HEALTHCHECK` that
probes `/readyz` via the in-binary `sorotrail healthcheck` subcommand
(alpine has no curl/wget — installing curl or shipping a second binary
would just grow the image; routing the probe through the existing
binary reuses the `net/http` client that's already linked in for the
server, so the cost is a few hundred bytes of flag-parsing and a probe
function). Compose mirrors the same probe so `docker ps` shows an
honest health status, and combined with `depends_on: condition:
service_healthy` on Postgres, a fresh `docker compose --profile dev up --build`
brings the stack up in the right order instead of hoping the indexer
wins a race against a half-up database.

WATCHED_CONTRACTS=CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC docker compose --profile dev up --build
Bare metal
Shell

docker compose up -d postgres     # or bring your own Postgres
cp .env.example .env              # adjust as needed
set -a; source .env; set +a
make run
```

No Postgres? Use SQLite instead for a zero-dependency run:

```sh
DATABASE_URL=sqlite:./sorotrail.db make run
```

Migrations run automatically on startup.

A ClickHouse backend can also be selected with a `clickhouse://` URL, but it
is an optional analytical backend rather than a drop-in replacement for
Postgres. See [docs/clickhouse.md](docs/clickhouse.md) for what it supports,
what it refuses, and which methods silently do nothing.

Configuration
All configuration comes from environment variables (see 
.env.example
):

Variable	Default	Description
RPC_URL	https://soroban-testnet.stellar.org	Stellar RPC endpoint (JSON-RPC 2.0). Point at a provider URL for mainnet.
RPC_RATE_LIMIT	10	Single-provider request rate limit (requests/second). Default matches the public endpoint limit — raising it against the public RPC will get you throttled; set higher only for paid plans or self-hosted RPCs. On 429 the client honors Retry-After (seconds or HTTP-date, capped at 60s).
DATABASE_URL	— (required)	Postgres connection string. SQLite (`sqlite:./sorotrail.db`) and ClickHouse (`clickhouse://…`) are also supported; see [ClickHouse backend support](docs/clickhouse.md) before choosing ClickHouse.
POLL_INTERVAL	5s	Sleep between polls once caught up.
HTTP_ADDR	:8080	API listen address.
WATCHED_CONTRACTS	empty	Comma-separated contract IDs (C...). Empty = ingest all contract events.
START_LEDGER	unset	Force cold-start ingestion from this ledger.
RETENTION_LEDGERS	17280	Cold-start reach-back in ledgers (~24h at 5s/ledger). See [Ingestion behavior](#ingestion-behavior).
LOG_LEVEL	info	debug | info | warn | error.
AUDIT_ENABLED	false	Enable the background auditor. When unset/false the binary behaves exactly like the pre-audit build.
AUDIT_POLL_INTERVAL	30s	Sleep between audit passes.
AUDIT_BATCH_LEDGERS	100	Ledger range covered by one audit pass.
AUDIT_LAG_THRESHOLD	200	Auditor sleeps until ingest is at least this many ledgers past the verified mark.
AUDIT_BUDGET_SHARE	0.10	Fraction of the request budget the audit pool gets (rest goes to ingest).
AUDIT_MAX_RPS	10	Total request budget (split between ingest and audit).
AUDIT_MAX_REPAIR_ATTEMPTS	3	Repair iterations before a finding is kept open as unrecoverable.
AUDIT_FINDING_MAX_LEDGERS	100	Largest range a single finding is allowed to span.
RATE_LIMIT_RPS	unset	Per-client HTTP request rate limit (requests/second). Both RATE_LIMIT_RPS and RATE_LIMIT_BURST must be set together; otherwise no rate limiting is applied.
RATE_LIMIT_BURST	unset	Maximum instantaneous burst size for the rate limiter. Pairs with RATE_LIMIT_RPS.
RATE_LIMIT_TRUSTED_PROXY	false	Honor X-Forwarded-For for client IP detection. Must only be enabled behind a proxy you trust to strip/rewrite the header — clients control X-Forwarded-For themselves, so enabling it on an Internet-facing surface lets any caller pick their own rate-limit key.
CACHE_PRIVATE	false	Flip cacheable responses from Cache-Control: public to private. Set this when the deployment serves per-user data behind an auth layer (see Caching).
Ingestion behavior
Cold start (empty database): begins at latest ledger − RETENTION_LEDGERS
(clamped to what the RPC still retains) so it captures as much recent history
as possible, then follows the chain head. START_LEDGER overrides this.
Warm start: resumes from the persisted cursor / last ingested ledger.
Events are upserted idempotently by ID, so re-scans and restarts never
duplicate rows.
If the indexer is down long enough that its resume point falls out of the
RPC's retention window, it logs a warning and skips ahead to the oldest
retained ledger (the gap is unrecoverable from RPC — that's the problem this
project exists to prevent).
Requests are rate-limited (10/s by default, matching public endpoint limits —
raise it via `RPC_RATE_LIMIT` only for paid plans or self-hosted RPCs) and
errors are retried with jittered exponential backoff; when the provider
responds 429 with a `Retry-After` header, that hint (seconds or HTTP-date,
capped at 60s) is honored before falling back to computed backoff.
Topics/values are stored as JSON. When the RPC supports xdrFormat: "json"
its decoding is used verbatim; otherwise the base64 XDR is decoded locally
into shapes like {"symbol":"transfer"}, {"u64":42}, {"i128":"-1000"},
{"address":"C..."}.
The raw base64 XDR is stored alongside the decoded JSON, so an improved
decoder can be applied to already-indexed events — see
decoder replay. This intentionally duplicates payload
data in events.topics_xdr and events.value_xdr; budget extra event-table
storage for deployments that retain large event histories.
Decoder replay
Decoders improve over time. sorotrail replay re-runs the current decoder
## Supported versions

SoroTrail is tested in CI against the following Postgres major versions:

| Variable | Default | Description |
| --- | --- | --- |
| `RPC_URL` | `https://soroban-testnet.stellar.org` | Stellar RPC endpoint (JSON-RPC 2.0). Point at a provider URL for mainnet. |
| `RPC_RATE_LIMIT` | `10` | Request rate limit (`requests/second`) for the single-provider client. The default of 10 matches the public endpoint limit — raising it against the public RPC will get you throttled; set it higher only for paid provider plans or self-hosted RPCs whose allowance permits it. On HTTP 429 the client honors the provider's `Retry-After` header (delta-seconds or HTTP-date, capped at 60s) before falling back to exponential backoff. Ignored when `RPC_URLS` is set. |
| `RPC_MAX_ATTEMPTS` | `3` | Maximum attempts (including the first) per failing RPC call before the error surfaces. |
| `RPC_BASE_BACKOFF` | `500ms` | Initial retry backoff duration; doubles on each subsequent retry. |
| `RPC_MAX_BACKOFF` | `30s` | Upper bound on the computed retry backoff. |
| `RPC_JITTER` | `true` | Randomize each computed backoff to [0.5×, 1.5×) so concurrent retries don't thundering-herd the endpoint. Never applied to a provider's `Retry-After` hint. |
| `INGESTER_MIN_BACKOFF` | `1s` | Initial error backoff for the ingester. |
| `INGESTER_MAX_BACKOFF` | `1m` | Maximum error backoff for the ingester. |
| `INGESTER_JITTER_MIN` | `0` | Minimum additive jitter for ingester errors. |
| `INGESTER_JITTER_MAX` | `0` | Exclusive maximum additive jitter. Zero preserves proportional jitter up to half the current backoff. |
| `RPC_URLS` | unset | Comma-separated, priority-ordered list of Stellar RPC endpoints. When set, `RPC_URL` is ignored and the multi-provider failover client is used. List order is priority: index 0 is tried first. |
| `RPC_RATE_LIMIT_RPS` | `10` | Per-provider request rate limit (`requests/second`) applied to each RPC endpoint independently. Only used when `RPC_URLS` is set. |
| `HORIZON_URL` | `https://horizon-testnet.stellar.org` | Stellar Horizon REST endpoint used by `sorotrail backfill` only. Live ingestion does not touch Horizon. |
| `BACKFILL_RATE_RPS` | `10` | Pace against Horizon when backfilling. 10 req/s is the public-instance cap; private deployments can lift this. |
| `DATABASE_URL` | — (required) | Postgres connection string. |
| `POLL_INTERVAL` | `5s` | Sleep between polls once caught up. Also the adaptive-interval starting point; see `POLL_INTERVAL_MIN`/`POLL_INTERVAL_MAX`. |
| `POLL_INTERVAL_MIN` | unset | Lower bound for the adaptive poll interval. Both this and `POLL_INTERVAL_MAX` unset (the default) disables adaptation entirely — the ingester always polls at exactly `POLL_INTERVAL`. See [Ingestion behavior additions](#ingestion-behavior-additions). |
| `POLL_INTERVAL_MAX` | unset | Upper bound for the adaptive poll interval. See `POLL_INTERVAL_MIN`. |
| `HTTP_ADDR` | `:8080` | API listen address. |
| `HTTP_REQUEST_BODY_LIMIT` | `1048576` | Maximum HTTP request body size in bytes (1 MiB default). |
| `WATCHED_CONTRACTS` | empty | Comma-separated contract IDs (`C...`). Empty = ingest **all** contract events. Each watched contract tracks its own resume cursor; adding a contract automatically triggers a backfill from `latest − RETENTION_LEDGERS` (clamped to RPC retention), independent of other contracts. |
| `SKIP_CONTRACTS` | empty | Comma-separated contract IDs (`C...`) to never index events from. |
| `START_LEDGER` | unset | Force cold-start ingestion from this ledger. |
| `RETENTION_LEDGERS` | `17280` | Cold-start reach-back in ledgers (~24h at 5s/ledger). See [Ingestion behavior](#ingestion-behavior). |
| `RETENTION_AGE` | `0` (disabled) | Delete events older than this duration. `0` disables age-based pruning. |
| `RETENTION_POLL_INTERVAL` | `1h` | How often the age-based pruner re-examines events older than `RETENTION_AGE`. |
| `PARTITION_LEDGER_SPAN` | `120960` | Ledger range per events-table partition (~7 days at 5s/ledger). Partitions are created automatically on migration and at ingest time. |
| `LOG_LEVEL` | `info` | `debug` \| `info` \| `warn` \| `error`. |
| `LOG_FORMAT` | `text` | `text` \| `json`. JSON emits one JSON object per line, compatible with Loki, CloudWatch, and ELK. |
| `API_QUERY_TIMEOUT` | `25s` | Per-request database timeout for API-originated store reads. The timeout is enforced in-process and mirrored to Postgres via `statement_timeout`. |
| `API_SLOW_QUERY_THRESHOLD` | `2s` | Warn when an API-originated store query takes longer than this threshold; logs include the query name and elapsed duration. |
| `AUDIT_ENABLED` | `false` | Enable the background auditor. When unset/false the binary behaves exactly like the pre-audit build. |
| `AUDIT_POLL_INTERVAL` | `30s` | Sleep between audit passes. |
| `AUDIT_BATCH_LEDGERS` | `100` | Ledger range covered by one audit pass. |
| `AUDIT_LAG_THRESHOLD` | `200` | Auditor sleeps until ingest is at least this many ledgers past the verified mark. |
| `AUDIT_BUDGET_SHARE` | `0.10` | Fraction of the request budget the audit pool gets (rest goes to ingest). |
| `AUDIT_MAX_RPS` | `10` | Total request budget (split between ingest and audit). |
| `AUDIT_MAX_REPAIR_ATTEMPTS` | `3` | Repair iterations before a finding is kept open as `unrecoverable`. |
| `AUDIT_FINDING_MAX_LEDGERS` | `100` | Largest range a single finding is allowed to span. |
| `API_MAX_LIMIT` | `500` | Upper bound on the `limit` and `recent` page-size parameters for list endpoints (`/events`, `/subscriptions/{id}/deliveries`). Requests above the cap are rejected with 400 rather than returned clamped down. |
| `STATS_CACHE_TTL` | `5s` | How long `GET /stats` results are served from the per-scope cache before being recomputed, short-circuiting the aggregation on busy endpoints. `0` disables caching. |
| `API_KEY` | empty | Required to use the runtime `/watched-contracts` surface; empty means every request there is rejected with 503. This is a placeholder until #17 (real auth) lands — at that point `API_KEY` will be replaced. |
| `RATE_LIMIT_RPS` | unset | Per-client HTTP request rate limit (`requests/second`). Both `RATE_LIMIT_RPS` and `RATE_LIMIT_BURST` must be set together; otherwise no rate limiting is applied. |
| `RATE_LIMIT_BURST` | unset | Maximum instantaneous burst size for the rate limiter. Pairs with `RATE_LIMIT_RPS`. |
| `RATE_LIMIT_TRUSTED_PROXY` | `false` | Honor `X-Forwarded-For` for client IP detection. Must only be enabled behind a proxy you trust to strip/rewrite the header — clients control `X-Forwarded-For` themselves, so enabling it on an Internet-facing surface lets any caller pick their own rate-limit key. |
| `API_KEY_AUTH_ENABLED` | `false` | Require a valid API key on write, streaming, and subscription-management endpoints (see [API key authentication](#api-key-authentication)). Read endpoints stay public. |
| `CACHE_PRIVATE` | `false` | Flip cacheable responses from `Cache-Control: public` to `private`. Set this when the deployment serves per-user data behind an auth layer (see [Caching](#caching)). |
| `CORS_ALLOWED_ORIGINS` | unset | Comma-separated browser origins allowed to call the API. `*` allows any origin; otherwise each entry is an explicit origin (`scheme://host`). Unset = CORS disabled, no CORS headers emitted. Preflight `OPTIONS` is answered automatically; invalid entries (e.g. `null`, origins with a path) fail startup. |
| `CORS_EXPOSED_HEADERS` | `X-Request-ID` | Response headers browser JavaScript may read on allowed origins via `Access-Control-Expose-Headers`. The API stamps every response with `X-Request-ID`; empty suppresses the header entirely. |
| `RATE_LIMIT_RPS` | unset | Per-client HTTP request rate limit (`requests/second`). Both `RATE_LIMIT_RPS` and `RATE_LIMIT_BURST` must be set together; otherwise no rate limiting is applied. |
| `RATE_LIMIT_BURST` | unset | Maximum instantaneous burst size for the rate limiter. Pairs with `RATE_LIMIT_RPS`. |
| `RATE_LIMIT_TRUSTED_PROXY` | `false` | Honor `X-Forwarded-For` for client IP detection. Must only be enabled behind a proxy you trust to strip/rewrite the header — clients control `X-Forwarded-For` themselves, so enabling it on an Internet-facing surface lets any caller pick their own rate-limit key. |
| `COMPRESS_MIN_SIZE` | `1400` | Response body size (bytes) at or above which responses are gzip/deflate encoded for clients advertising support. Set negative to disable compression. See [Compression](#compression). |
| `SHUTDOWN_TIMEOUT` | `15s` | Time the graceful shutdown may wait for in-flight requests and the current ingest cycle to wind down before the process is killed. Zero means wait indefinitely. |
| `SWEEP_CONCURRENCY` | `1` | Number of filter batches fanned out in parallel during a windowSweep pass. The per-request RPC interval limiter still caps total request rate at ~10 req/s, so raising this helps only against private RPCs with more headroom. The single-batch path (`<=25` watched contracts) is unchanged. |
| `MAX_EVENTS_PER_CYCLE` | unset | Cap on the number of events a single ingestion cycle may process, bounding per-cycle memory and latency on busy chains. When the cap is hit mid-window the sweep stops fetching and the ingest frontier stays put, so the next cycle resumes where it stopped (idempotent upserts make the overlap harmless); in single-page mode the pagination limit is clamped down to the cap instead. Unset/zero disables the cap — identical to the pre-cap behavior. |
| `REORG_CONFIRMATION_WINDOW` | `64` | Number of ledgers behind the ingest frontier re-scanned on a schedule for RPC-side reorgs. Once a ledger is further behind the frontier than this, it is considered finalized and never rewritten. Zero disables reorg detection. |
| `REORG_RESCAN_INTERVAL` | `1m` | Cadence of the periodic reorg re-scan over the recent finalized window. The re-scan shares the live RPC budget and runs after a successful ingest cycle. |
| `EXPORT_MAX_RANGE` | `17280` | Maximum ledger span a single `/contracts/{id}/export` call may request (~24h at 5s/ledger). Returns `400` with the bound if exceeded. Raise for dedicated analytical deployments; lower for tighter abuse thresholds. |
| `MULTI_TENANT` | `false` | Serve several consumers from one deployment, each scoped to its own contracts. Off means no authentication and no tenant boundary — identical to the pre-multi-tenancy build. See [Multi-tenancy](docs/multi-tenancy.md). |
| `MULTI_TENANT_MAX_WATCHED` | `250` | Cap on the union of all tenants' watch lists, bounding the ingester's RPC cost. `0` disables the cap. |
| `MULTI_TENANT_USAGE_FLUSH` | `10s` | How often accumulated per-tenant usage counters are persisted. |
| `MULTI_TENANT_STREAM_SCOPE_SYNC` | `30s` | How often an open stream re-resolves its tenant's grants, bounding how long a revoked grant keeps being served. |
| `MULTI_TENANT_BOOTSTRAP_KEY` | unset | Installs an admin API key for the seeded `default` tenant at startup, so a fresh multi-tenant install can mint its first keys. Rejected unless `MULTI_TENANT=true`. |
| Version | Status |
| --- | --- |
| PostgreSQL 15 | Supported |
| PostgreSQL 16 | Supported |

Any Postgres 15+ release should work; only the above versions are exercised in
CI. Both suites that touch the database run the full matrix — the unit job for
the Postgres-backed conformance tests and the `integration`-tagged job for
migrations, reorgs and the API filter tests — so a planner or index behaviour
difference between the two majors fails a leg rather than reaching a deployment.

Example running against a supported PostgreSQL 16 instance with Docker:

```sh
# Start a supported PostgreSQL 16 instance
docker run -d --name sorotrail-postgres -p 5432:5432 \
  -e POSTGRES_USER=sorotrail \
  -e POSTGRES_PASSWORD=sorotrail \
  -e POSTGRES_DB=sorotrail \
  postgres:16-alpine

# Connect SoroTrail to PostgreSQL
DATABASE_URL='postgres://sorotrail:sorotrail@localhost:5432/sorotrail?sslmode=disable' ./sorotrail
```

## Configuration

All configuration comes from environment variables (see `.env.example`).
Every variable the code reads is listed here — the table is generated from
the struct tags in `internal/config/config.go` to prevent drift.

```sh
# Minimal local run: SQLite storage, testnet RPC, API on :8080
NETWORK=testnet \
DATABASE_URL='sqlite:./sorotrail.db' \
HTTP_ADDR=:8080 \
./sorotrail
```

The Reload column states when a change takes effect. `SIGHUP` marks the
two values the running indexer re-reads and applies live; `restart` marks
every other value, which is read exactly once at startup and held for the
life of the process. Sending `kill -HUP <pid>` re-reads and re-validates
the whole environment: an invalid reload is rejected and the previous
configuration stays active, a valid one applies the reloadable subset,
and a change to the topology values (`DATABASE_URL`, `RPC_URL`,
`RPC_URLS`, `LOG_FORMAT`) is logged as restart-required so a
multi-variable edit is never half-applied in silence.

### Network and RPC

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `NETWORK` | string | `testnet` | Stellar network to index. Must be one of `testnet`, `mainnet`, `futurenet`. Determines the default `RPC_URL` and passphrase when `RPC_URL` is unset. Example: `NETWORK=mainnet`. | restart |
| `RPC_URL` | URL | `https://soroban-testnet.stellar.org` | Stellar RPC endpoint (JSON-RPC 2.0). Ignored when `RPC_URLS` is set. Point at a provider URL for mainnet. | restart |
| `RPC_URLS` | CSV | unset | Comma-separated, priority-ordered list of Stellar RPC endpoints. When set, enables the multi-provider failover client (see [Multi-provider failover](#multi-provider-failover)) and `RPC_URL` is ignored. Index 0 is tried first. | restart |
| `RPC_RATE_LIMIT` | float | `10` | Single-provider request rate limit (`requests/second`). The default matches the public endpoint limit — raising it against the public RPC will get you throttled. On HTTP 429 the client honors `Retry-After` (delta-seconds or HTTP-date, capped at 60s) before exponential backoff. Ignored when `RPC_URLS` is set (use `RPC_RATE_LIMIT_RPS` instead). | restart |
| `RPC_RATE_LIMIT_RPS` | float | `10` | Per-provider request rate limit (`requests/second`) for the failover client. Only read when `RPC_URLS` is set. | restart |
| `RPC_MAX_ATTEMPTS` | int | `3` | Maximum attempts (including the first) per failing RPC call before the error surfaces. | restart |
| `RPC_BASE_BACKOFF` | duration | `500ms` | Initial retry backoff duration; doubles on each subsequent retry. | restart |
| `RPC_MAX_BACKOFF` | duration | `30s` | Upper bound on the computed retry backoff. | restart |
| `RPC_JITTER` | bool | `true` | Randomize each computed backoff to [0.5×, 1.5×) so concurrent retries don't thundering-herd the endpoint. Never applied to a provider's `Retry-After` hint. | restart |
| `RPC_HTTP_TIMEOUT` | duration | `30s` | Timeout on the underlying HTTP client's RPC requests. Raise for a slow private RPC endpoint. | restart |

For example, to index mainnet through your own RPC provider with a higher
request rate:

```sh
NETWORK=mainnet \
RPC_URL=https://your-mainnet-rpc.example \
RPC_RATE_LIMIT=25 \
make run
```

#### Multi-network model (issue #537)

SoroTrail is **multi-network**: every network-scoped table is keyed by a
`network` column, and one database can hold events, ingestion state, audit
state, audit findings and watch-list entries for several Stellar networks at
once. A single process still ingests one network — the one named by
`NETWORK` — but the schema no longer forces that to be the only one present.

- `events`, `ingestion_state`, `audit_state`, `audit_findings`:
  keyed by `network` (empty is normalized to `default`).
- `watched_contracts` (and `tenant_watched_contracts`): one row per
  `(network, contract_id)`. The same contract watched on testnet and mainnet
  is two entries; the ingester only fetches the entries matching its own
  `NETWORK`, and the API's watch-list endpoints accept an optional `network`
  (body field on POST, query parameter on DELETE) that defaults to the
  deployment's `NETWORK`.
- The `all contract events` ↔ `specific list` ingestion-mode transition is
  evaluated per network: only that network's entries count.

### Database

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `DATABASE_URL` | string | — (required) | Postgres or SQLite connection string. Use `postgres://…` for production or `sqlite:./sorotrail.db` for a zero-dependency single-binary setup. A `clickhouse://…` URL selects the optional analytical backend; read [ClickHouse backend support](docs/clickhouse.md) first. Example: `DATABASE_URL=postgres://user:pass@localhost:5432/sorotrail?sslmode=disable`. | restart |
| `DB_MAX_CONNS` | int | `0` | Max connections in the Postgres pool. `0` (default) uses pgx's default. | restart |
| `DB_MIN_CONNS` | int | `0` | Min connections kept warm in the pool (`0` = pgx default). | restart |
| `DB_MAX_CONN_LIFETIME` | duration | `0` | Max lifetime of a DB connection (`0` = no limit, e.g. `30m`). | restart |
| `DB_MAX_CONN_IDLE_TIME` | duration | `0` | Max idle time of a DB connection (`0` = no limit, e.g. `5m`). | restart |

```sh
# Connect to PostgreSQL
DATABASE_URL='postgres://sorotrail:sorotrail@localhost:5432/sorotrail?sslmode=disable' ./sorotrail
```

### Ingestion

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `POLL_INTERVAL` | duration | `5s` | Sleep between polls once caught up with the chain head. | SIGHUP |
| `POLL_INTERVAL_MIN` | duration | unset | Lower bound for the adaptive poll interval. Once caught up, the effective interval shrinks toward this when a cycle just observed backlog. Both `POLL_INTERVAL_MIN` and `POLL_INTERVAL_MAX` unset (the default) disables adaptation — the ingester always polls at exactly `POLL_INTERVAL`. For example, set `POLL_INTERVAL_MIN=1s` (with `POLL_INTERVAL_MAX` also set) to use a one-second minimum. See [Ingestion behavior additions](#ingestion-behavior-additions). | restart |
| `POLL_INTERVAL_MAX` | duration | unset | Upper bound for the adaptive poll interval. The effective interval grows toward this on an idle cycle. See `POLL_INTERVAL_MIN`. | restart |
| `WATCHED_CONTRACTS` | CSV | empty | Comma-separated contract IDs (`C...`). Empty = ingest **all** contract events. Each watched contract tracks its own resume cursor; adding a contract triggers a backfill from `latest − RETENTION_LEDGERS`. | restart |
| `SKIP_CONTRACTS` | CSV | empty | Comma-separated contract IDs (`C...`) to never index events from. | restart |
| `START_LEDGER` | string | unset | Force cold-start ingestion from this ledger. Accepts an absolute number (≥ 2) or a relative offset like `latest-1000`. | restart |
| `START_LEDGER_RAW` | string | unset | Raw form of `START_LEDGER` before parsing. Used internally; operators should set `START_LEDGER` instead. | restart |
| `RETENTION_LEDGERS` | uint32 | `17280` | Cold-start reach-back in ledgers (~24h at 5s/ledger). See [Ingestion behavior](#ingestion-behavior). Clamped to the RPC's oldest retained ledger. | restart |
| `INGEST_PAGE_SIZE` | uint | `1000` | Maximum number of events per `getEvents` RPC page. | restart |
| `INGEST_BATCH_SIZE` | uint | `1000` | Number of events per upsert batch during ingestion. | restart |
| `INGESTER_MIN_BACKOFF` | duration | `1s` | Initial error backoff for the ingester's retry loop. | restart |
| `INGESTER_MAX_BACKOFF` | duration | `1m` | Maximum error backoff for the ingester. | restart |
| `INGESTER_JITTER_MIN` | duration | `0` | Lower bound for additive retry jitter on ingester errors. `0` preserves proportional jitter. | restart |
| `INGESTER_JITTER_MAX` | duration | `0` | Exclusive upper bound on additive retry jitter. `0` preserves proportional jitter up to half the current backoff. | restart |
| `PARTITION_LEDGER_SPAN` | uint32 | `120960` | Ledger range per events-table partition (~7 days at 5s/ledger). Partitions are created automatically on migration and at ingest time. | restart |
| `SWEEP_CONCURRENCY` | int | `1` | Maximum number of filter batches fetched concurrently during a windowSweep pass. The RPC interval limiter still caps total request rate, so raising this helps only against private RPCs with more headroom. | restart |
| `MAX_EVENTS_PER_CYCLE` | uint | `0` (disabled) | Cap on events a single ingestion cycle may process, bounding per-cycle memory and latency. When hit, the sweep stops and the next cycle resumes with idempotent upserts. `0` disables the cap. | restart |
| `BATCH_SIZE` | uint | `0` (disabled) | Maximum events per store write (`UpsertEvents`), splitting a fetched page into smaller chunks. `0` keeps the historical single-write-per-page behavior. | restart |
| `BATCH_TARGET_LATENCY` | duration | `0` (disabled) | Per-write latency budget when `BATCH_SIZE` is set. Writes exceeding this cause adaptive chunk-size reduction and backpressure sleeps. `0` disables adaptation. | restart |
| `BATCH_MAX_BACKOFF` | duration | `1s` | Maximum backpressure sleep between batch writes. Only effective when both `BATCH_SIZE` and `BATCH_TARGET_LATENCY` are set. | restart |
| `INGESTION_LOCK_ENABLED` | bool | `false` | Acquire a Postgres advisory lock keyed by the RPC URL before starting ingestion. A second instance skips ingestion (but keeps serving the API), preventing double-processing. | restart |

- **`RETENTION_LEDGERS`** — Cold-start reach-back in ledgers: when the database is empty, ingestion begins at `latest ledger − RETENTION_LEDGERS` (clamped to the RPC's oldest retained ledger). Also bounds the backfill triggered when a contract is added to the watch list. Default: `17280` (~24h at 5s/ledger). Example: `RETENTION_LEDGERS=34560` (~48h).
- **`PARTITION_LEDGER_SPAN`** — Ledger range per events-table partition (~7 days at 5s/ledger). Partitions are created automatically on migration and at ingest time. Default: `120960`. Example: `PARTITION_LEDGER_SPAN=120960`.

### Reorg detection

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `REORG_CONFIRMATION_WINDOW` | uint32 | `64` | Ledgers behind the ingest frontier re-scanned on a schedule for RPC-side reorgs. Once a ledger is further behind than this, it is considered finalized and never rewritten. `0` disables reorg detection. | restart |
| `REORG_RESCAN_INTERVAL` | duration | `1m` | Cadence of the periodic reorg re-scan. The re-scan shares the live RPC budget and runs after a successful ingest cycle. | restart |

### Logging

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `LOG_LEVEL` | string | `info` | `debug` \| `info` \| `warn` \| `error`. | SIGHUP |
| `LOG_FORMAT` | string | `text` | `text` \| `json`. JSON emits one JSON object per line, compatible with Loki, CloudWatch, and ELK. | restart |
| `LAG_WARN_LEDGERS` | uint32 | `100` | Ingest-lag alarm threshold in ledgers. When the gap between chain head and last ingested ledger exceeds this, a WARN is logged; an INFO fires once the gap closes. `0` disables the alarm. | restart |

```sh
# Run with JSON-formatted logs at debug level
LOG_LEVEL=debug LOG_FORMAT=json ./sorotrail
```

- **`LOG_LEVEL`** — Sets the logging verbosity level (`debug`, `info`, `warn`, `error`). Hot-reloadable at runtime via SIGHUP. Default: `info`. Example: `LOG_LEVEL=debug`.
- **`LOG_FORMAT`** — Sets the structured log output format (`text` or `json`). JSON emits one JSON object per line. Default: `text`. Example: `LOG_FORMAT=json`.
- **`LAG_WARN_LEDGERS`** — Ingest-lag alarm threshold in ledgers. When the gap between the chain head and the last ingested ledger exceeds this value, one WARN log is emitted; one INFO log fires when the gap closes. `0` disables the alarm. Default: `100`. Example: `LAG_WARN_LEDGERS=250`.

### API server

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `HTTP_ADDR` | string | `:8080` | API listen address. | restart |
| `HTTP_READ_TIMEOUT` | duration | `30s` | Maximum time to read the full request including body. `0` disables. | restart |
| `HTTP_WRITE_TIMEOUT` | duration | `30s` | Maximum time to write the full response. `0` disables. | restart |
| `HTTP_IDLE_TIMEOUT` | duration | `60s` | Maximum time a keep-alive connection may idle before being closed. `0` disables. | restart |
| `HTTP_READ_HEADER_TIMEOUT` | duration | `10s` | Maximum time to read request headers. The most important defence against slow-client attacks. `0` disables. | restart |
| `HTTP_REQUEST_BODY_LIMIT` | int64 | `1048576` | Maximum accepted request body size in bytes (1 MiB default). Protects against memory/resource exhaustion. | restart |
| `API_QUERY_TIMEOUT` | duration | `25s` | Per-request database timeout for API-originated store reads. Enforced in-process and mirrored to Postgres via `statement_timeout`. | restart |
| `API_SLOW_QUERY_THRESHOLD` | duration | `2s` | Warn when an API-originated store query exceeds this duration; logs include the query name and elapsed time. | restart |
| `API_MAX_LIMIT` | int | `500` | Upper bound on the `limit` and `recent` page-size parameters for list endpoints (`/events`, etc.). Values above the cap are rejected with 400 rather than clamped. | restart |
| `API_KEY` | string | empty | Gates the `/watched-contracts` management endpoints via constant-time header comparison. Empty means every write request is rejected with 503. | restart |
| `API_KEY_AUTH_ENABLED` | bool | `false` | Require a valid API key on write, streaming, and subscription-management endpoints (see [API key authentication](#api-key-authentication)); read endpoints stay public. Keys are issued/revoked via `sorotrail apikey` or the `/apikeys` endpoints. | restart |
| `STATS_CACHE_TTL` | duration | `5s` | How long `GET /stats` results are served from the per-scope cache before recomputation. `0` disables caching. | restart |
| `CACHE_PRIVATE` | bool | `false` | Flip cacheable responses from `Cache-Control: public` to `private`. Set when serving per-user data behind an auth layer. | restart |
| `COMPRESS_MIN_SIZE` | int | `0` | Response body size (bytes) at or above which gzip/deflate encoding is applied. Negative disables compression entirely; `0` uses the built-in default. | restart |
| `ENABLE_METRICS` | bool | `false` | Expose the Prometheus `/metrics` endpoint. | restart |
| `SHUTDOWN_TIMEOUT` | duration | `15s` | Maximum time for graceful HTTP server drain and component shutdown before the process is killed. `0` waits indefinitely. | restart |

- **`HTTP_ADDR`** — Host and port the API server binds to, in `host:port` form (`:8080` listens on all interfaces). Default: `:8080`. Example: `HTTP_ADDR=127.0.0.1:9090`.

```sh
# Query the API server health check
curl -s http://localhost:8080/health
```

### CORS

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `CORS_ALLOWED_ORIGINS` | CSV | empty | Browser origins allowed to call the API cross-origin. `*` allows any origin; otherwise each entry must be an explicit `scheme://host`. Empty = CORS disabled. Invalid entries (e.g. `null`, origins with a path) fail startup. | restart |
| `CORS_ALLOWED_METHODS` | CSV | `GET,POST,PUT,DELETE,OPTIONS` | Methods returned on preflight (`OPTIONS`) responses. | restart |
| `CORS_ALLOWED_HEADERS` | CSV | `Content-Type,X-API-Key,Accept` | Headers returned on preflight responses. | restart |
| `CORS_EXPOSED_HEADERS` | CSV | `X-Request-ID,X-RateLimit-Limit,X-RateLimit-Remaining,X-RateLimit-Reset` | Response headers browser JavaScript may read via `Access-Control-Expose-Headers`. Empty suppresses the header entirely. | restart |

### Rate limiting

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `RATE_LIMIT_RPS` | float | `0` (disabled) | Per-client HTTP request rate limit (`requests/second`). Must be set together with `RATE_LIMIT_BURST`; setting only one fails startup. | restart |
| `RATE_LIMIT_BURST` | int | `0` (disabled) | Maximum instantaneous burst size for the rate limiter. Pairs with `RATE_LIMIT_RPS`. | restart |
| `RATE_LIMIT_TRUSTED_PROXY` | bool | `false` | Honor `X-Forwarded-For` for client IP detection. Only enable behind a trusted proxy that strips/rewrites the header. | restart |
| `HOURLY_QUOTA` | int64 | `0` (disabled) | Maximum requests a single client may issue in a fixed 1-hour window that starts at the client's first request. `0` disables the quota. See [Rate limits and quotas](docs/rate-limits.md). | restart |
| `DAILY_QUOTA` | int64 | `0` (disabled) | Maximum requests a single client may issue in a fixed 24-hour window that starts at the client's first request. `0` disables the quota. See [Rate limits and quotas](docs/rate-limits.md). | restart |
| `COST_BUDGET_CAPACITY` | float64 | `0` (disabled) | Per-tenant query cost budget: the number of cost units a tenant's bucket holds. Requests are charged by estimated cost (page size, ledger range, index use, aggregate breadth, GraphQL depth) and rejected with `429` + `Retry-After` when the bucket is empty. Per instance only. See [Performance](docs/performance.md). | restart |
| `COST_BUDGET_REFILL_PER_SEC` | float64 | `0` | Cost units added back to each tenant's bucket per second. Required (positive) when `COST_BUDGET_CAPACITY` is set. | restart |

See [Rate limits and quotas](docs/rate-limits.md) for the evaluation order,
client-key derivation, response headers, per-tenant overrides, and the
multi-replica caveat.

```sh
# Run with per-client rate limiting enabled (10 req/s with burst of 20)
RATE_LIMIT_RPS=10 RATE_LIMIT_BURST=20 ./sorotrail
```

### Audit

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `AUDIT_ENABLED` | bool | `false` | Enable the background auditor. When `false` the binary behaves exactly like the pre-audit build. | restart |
| `AUDIT_POLL_INTERVAL` | duration | `30s` | Sleep between audit passes. | restart |
| `AUDIT_BATCH_LEDGERS` | uint32 | `100` | Ledger range covered by one audit pass. | restart |
| `AUDIT_LAG_THRESHOLD` | uint32 | `200` | Auditor sleeps until ingest is at least this many ledgers past the verified mark. | restart |
| `AUDIT_BUDGET_SHARE` | float | `0.10` | Fraction of the request budget the audit pool gets (rest goes to ingest). Must be in [0, 1]. | restart |
| `AUDIT_MAX_RPS` | float | `10` | Total request budget (`requests/second`) split between ingest and audit pools. | restart |
| `AUDIT_MAX_REPAIR_ATTEMPTS` | int | `3` | Repair iterations before a finding is kept open as `unrecoverable`. | restart |
| `AUDIT_FINDING_MAX_LEDGERS` | uint32 | `100` | Largest range a single finding is allowed to span. | restart |

### Retention pruning

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `RETENTION_MAX_AGE` | duration | `0` (disabled) | Delete events older than this duration. `0` with `RETENTION_MIN_LEDGER` unset disables the pruner entirely. | restart |
| `RETENTION_AGE` | duration | `0` (disabled) | Delete events older than this duration (age-based pruning job). `0` disables the age-based pruner. | restart |
| `RETENTION_POLL_INTERVAL` | duration | `1h` | How often the age-based pruner re-examines events older than `RETENTION_AGE`. | restart |
| `RETENTION_MIN_LEDGER` | uint64 | `0` (disabled) | Delete events with ledger below this value. `0` with `RETENTION_MAX_AGE` unset disables the pruner. | restart |
| `RETENTION_BATCH_SIZE` | int | `5000` | Maximum events deleted per pruner transaction. | restart |
| `RETENTION_PAUSE` | duration | `100ms` | Sleep between pruner batches to avoid holding a long lock. | restart |
| `RETENTION_INTERVAL` | duration | `1h` | How often the pruner runs. | restart |
| `RETENTION_DRY_RUN` | bool | `false` | Report what the pruner would delete without removing any rows. | restart |

For example, to keep roughly the last 7 days of events and prune anything
older, dry-run first to see what would be deleted:

```sh
RETENTION_MAX_AGE=168h RETENTION_DRY_RUN=true ./sorotrail
```

Then drop `RETENTION_DRY_RUN` to delete for real (the pruner runs hourly by
default):

```sh
RETENTION_MAX_AGE=168h ./sorotrail
```

### Archive

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `ARCHIVE_BUCKET` | string | empty | S3-compatible bucket for exporting pruned events as compressed NDJSON before deletion. Master switch — when set, `ARCHIVE_ENDPOINT` is also required. Empty disables archiving. | restart |
| `ARCHIVE_PREFIX` | string | empty | Key prefix for archived objects. | restart |
| `ARCHIVE_ENDPOINT` | string | empty | S3-compatible endpoint URL (e.g. `localhost:9000`). **Required** when `ARCHIVE_BUCKET` is set. | restart |
| `ARCHIVE_REGION` | string | empty | S3 region. | restart |
| `ARCHIVE_ACCESS_KEY_ID` | string | empty | **Secret.** S3 access key ID. | restart |
| `ARCHIVE_SECRET_ACCESS_KEY` | string | empty | **Secret.** S3 secret access key. | restart |
| `ARCHIVE_USE_SSL` | bool | `false` | Use TLS when connecting to the archive endpoint. | restart |
| `ARCHIVE_BEFORE_PRUNE` | bool | `false` | Export events to the archive before the pruner deletes them. | restart |
| `ARCHIVE_MAX_RETRIES` | int | `3` | Maximum upload retry attempts per event batch. | restart |

If you have configured `RETENTION_MAX_AGE` or `RETENTION_MIN_LEDGER`, add
these settings to `.env` to archive events before pruning. This example uses
an existing `sorotrail-archive` bucket on local MinIO. Replace the sample
credentials with your MinIO credentials.

```dotenv
ARCHIVE_BUCKET=sorotrail-archive
ARCHIVE_ENDPOINT=localhost:9000
ARCHIVE_ACCESS_KEY_ID=your-minio-access-key
ARCHIVE_SECRET_ACCESS_KEY=your-minio-secret-key
ARCHIVE_USE_SSL=false
ARCHIVE_BEFORE_PRUNE=true
```

### Export

Export streams a contract's stored events for a closed ledger range as an
attachment download. Supports CSV (default) or NDJSON format.

```sh
# CSV — id, ledger, type, tx_hash, topics (JSON string), value (JSON string)
sorotrail contracts export \
  --contract CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC \
  --from-ledger 250000 --to-ledger 260000 \
  --output contract_events.csv

# NDJSON — one event object per line, same shape as /events
sorotrail contracts export \
  --contract CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC \
  --from-ledger 250000 --to-ledger 260000 \
  --format ndjson \
  --output contract_events.ndjson
```

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `EXPORT_MAX_RANGE` | int64 | `17280` | Maximum ledger span a single `/contracts/{id}/export` call may request (~24h at 5s/ledger). Returns 400 if exceeded. | restart |

### Multi-tenancy

Set `MULTI_TENANT=true` and provide a `MULTI_TENANT_BOOTSTRAP_KEY` to serve several consumers from one deployment, each scoped to its own contracts. Off = no authentication, no tenant boundary. See [Multi-tenancy](docs/multi-tenancy.md).

**Example: start a multi-tenant deployment**

```sh
# 1. Bring up Postgres and the indexer
docker compose --profile prod up -d --build

# 2. Create an API key for the first tenant (admin access required)
sorotrail apikey create --name "tenant-a"

# 3. Add the first watched contract for tenant A
sorotrail contracts add --url http://localhost:8080 --confirm \
  -k "$(sorotrail apikey list --format '{{.Key}}' | head -1)" \
  CDBLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC

# 4. Add a second watched contract for tenant B (using a different key)
sorotrail apikey create --name "tenant-b"
sorotrail contracts add --url http://localhost:8080 --confirm \
  -k "$(sorotrail apikey list --format '{{.Key}}' | tail -1)" \
  CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC
```

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `MULTI_TENANT` | bool | `false` | Serve several consumers from one deployment, each scoped to its own contracts. Off = no authentication, no tenant boundary. See [Multi-tenancy](docs/multi-tenancy.md). | restart |
| `MULTI_TENANT_MAX_WATCHED` | int | `250` | Cap on the union of all tenants' watch lists, bounding the ingester's RPC cost. `0` disables the cap. | restart |
| `MULTI_TENANT_USAGE_FLUSH` | duration | `10s` | How often accumulated per-tenant usage counters are persisted. | restart |
| `MULTI_TENANT_STREAM_SCOPE_SYNC` | duration | `30s` | How often an open stream re-resolves its tenant's grants, bounding how long a revoked grant keeps being served. | restart |
| `MULTI_TENANT_BOOTSTRAP_KEY` | string | empty | **Secret.** Admin API key installed for the seeded `default` tenant at startup. Solves the chicken-and-egg of a fresh install. Rejected unless `MULTI_TENANT=true`. Rotate by revoking through `/admin` once real keys exist. | restart |

### Horizon backfill

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `HORIZON_URL` | URL | `https://horizon-testnet.stellar.org` | Stellar Horizon REST base URL used by `sorotrail backfill` only. Set it to a Horizon endpoint for the network you are backfilling, for example `HORIZON_URL=https://horizon.example.com` for a private instance. | restart |
| `BACKFILL_RATE_RPS` | float | `10` | Pace against Horizon when backfilling. 10 req/s matches the public-instance cap; private deployments can lift this. | restart |

### GraphQL

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `GRAPHQL_PLAYGROUND` | bool | `false` | Enable the GraphiQL UI at `/graphiql`. | restart |

### Metrics

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `METRICS_ENABLED` | bool | `false` | Enable metrics collection. | restart |
| `ENABLE_METRICS` | bool | `false` | Expose the Prometheus `/metrics` endpoint. See also `METRICS_ENABLED`. | restart |

### Mutual TLS (mTLS)

| Variable | Type | Default | Description | Reload |
| --- | --- | --- | --- | --- |
| `MTLS_ENABLED` | bool | `false` | Require and verify client certificates on inbound HTTP API connections (`TLS_CERT_FILE`, `TLS_KEY_FILE`, and `TLS_CLIENT_CA_FILE` are required when `true`). `/health`, `/livez`, and `/readyz` remain reachable for Kubernetes probes. | restart |
| `TLS_CERT_FILE` | string | empty | Path to the server PEM certificate file for the HTTP listener. Reloaded live from disk when the file changes. | restart |
| `TLS_KEY_FILE` | string | empty | Path to the server PEM private key file for the HTTP listener. Reloaded live from disk when the file changes. | restart |
| `TLS_CLIENT_CA_FILE` | string | empty | Path to the PEM CA bundle used to verify inbound client certificates when `MTLS_ENABLED=true`. Reloaded live from disk when the file changes. | restart |
| `TLS_CLIENT_ALLOWED_IDENTITIES` | CSV | empty | Optional allowlist of client certificate identities (Subject CN, SAN URI such as `spiffe://...`, or SAN DNS name) permitted to call the API. Empty allows any certificate signed by `TLS_CLIENT_CA_FILE`. | restart |
| `TLS_CLIENT_TENANT_MAP` | string | empty | Optional comma-separated `<cert_identity>=<tenant_name>` mappings for `MULTI_TENANT=true` deployments. Unmapped certificate identities are rejected with `403 Forbidden` (fail-closed). | restart |
| `DB_TLS_CERT_FILE` | string | empty | Path to the client PEM certificate presented to PostgreSQL for outbound mTLS. Takes precedence over `sslcert` in `DATABASE_URL`. | restart |
| `DB_TLS_KEY_FILE` | string | empty | Path to the client PEM private key presented to PostgreSQL for outbound mTLS. Takes precedence over `sslkey` in `DATABASE_URL`. | restart |
| `DB_TLS_CA_FILE` | string | empty | Path to the PEM CA bundle used to verify the PostgreSQL server certificate. Takes precedence over `sslrootcert` in `DATABASE_URL`. | restart |
| `ARCHIVE_TLS_CERT_FILE` | string | empty | Path to the client PEM certificate presented to the S3-compatible archive endpoint for outbound mTLS. | restart |
| `ARCHIVE_TLS_KEY_FILE` | string | empty | Path to the client PEM private key presented to the S3-compatible archive endpoint for outbound mTLS. | restart |
| `ARCHIVE_TLS_CA_FILE` | string | empty | Path to the PEM CA bundle used to verify the S3-compatible archive server certificate. | restart |

With `ENABLE_METRICS=true`, the Prometheus `/metrics` endpoint exposes the
pipeline metrics (`sorotrail_*`) in addition to the per-server HTTP
histogram. The full catalogue — every metric the build exports, with its
type, labels and meaning — is [docs/metrics.md](docs/metrics.md);
it is generated from a table the metrics package's tests check against
the code, so a renamed, removed or undocumented metric fails the build.

The RPC metrics answer the first question when ingestion falls
behind — is the upstream slow, failing, or being throttled by our own
breaker:

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- | --- |
| `sorotrail_rpc_call_duration_seconds` | histogram | `method`, `outcome` (`success` \| `error`) | Latency of one JSON-RPC call. `method` is a fixed enum (`getEvents`, `getLatestLedger`, `getHealth`, `getLedgerEntries`, `simulateTransaction`); the histogram's `_count` for a `(method, outcome)` pair is the call total. |
| `sorotrail_rpc_retries_total` | counter | `method`, `reason` (`backoff` \| `retry_after`) | Retry attempts after the first; `reason` says whether the wait came from the computed exponential backoff or a provider `Retry-After` hint. |
| `sorotrail_rpc_backoff_seconds_total` | counter | `method` | Cumulative seconds slept between retries — a long tail means the provider is throttling. |
| `sorotrail_rpc_failovers_total` | counter | `reason` (`switch` \| `reanchor`) | Multi-provider failover events: traffic moved to another provider (`switch`), or a cursor request hit the re-anchor path (`reanchor`). |
| `sorotrail_rpc_circuit_breaker_state` | gauge (0/1) | `state` (`closed` \| `open` \| `half-open`) | Current circuit-breaker state; alert on `{state="open"} == 1`. |
| `sorotrail_rpc_provider_state` | gauge (0/1) | `provider`, `state` (`active` \| `degraded` \| `down`) | Health of each failover provider. Only present in multi-provider mode (`RPC_URLS`). |

Endpoint-derived labels never carry credentials: `provider` labels are
stripped to the URL hostname (scheme, userinfo/basic-auth, path, and query
are removed), and `method`/`reason`/`state`/`outcome` come from fixed
enums, so label cardinality is bounded.

## Multi-provider failover

`RPC_URL` is a single point of failure. Setting `RPC_URLS` enables a
multi-provider failover client that wraps each endpoint with health
scoring and automatic promotion/demotion:

- **Priority order**: providers are tried in list order; the
  highest-priority healthy provider receives all traffic.
- **Passive health scoring**: real request outcomes drive demotion.
  Network errors (DNS, connection refused, timeout) and HTTP 5xx
  responses count toward the error budget. Semantic errors
  (`IsLedgerOutOfRange`, HTTP 4xx) never demote a healthy provider.
- **Demotion**: after 3 consecutive demotable errors a provider is
  `degraded` (still eligible but deprioritised); after 3 further
  errors it becomes `down` and is excluded from traffic.
- **Probes**: `StateDown` providers receive periodic `getHealth`
  probes (every 30s). After 2 consecutive successful probes the
  provider is promoted back to `active`. Active providers are never
  probed — rate limit is reserved for real work.
- **Cursor re-anchor**: when a provider switch occurs mid-pagination
  (a `getEvents` request carries a cursor), the failover client
  returns `ErrFailoverReanchor`. The ingester discards the cursor and
  resumes from the last persisted ledger position; idempotent upserts
  absorb the overlap.
- **All-down**: when every provider is `down`, the client enters
  jittered exponential backoff with clear logging.
- **Per-provider rate limits**: each provider gets its own token
  bucket at `RPC_RATE_LIMIT_RPS` (default 10/s).
- **Head skew tolerance**: small chain-head differences (≤3 ledgers)
  between providers do not cause flaps.
- **Backward compatible**: omitting `RPC_URLS` keeps the single-URL
  behaviour unchanged. `RPC_URL` still works and is still the default.

```sh
# Single provider (unchanged)
RPC_URL=https://soroban-testnet.stellar.org

# Multi-provider failover
RPC_URLS=https://rpc1.example.com,https://rpc2.example.com,https://rpc3.example.com
RPC_RATE_LIMIT_RPS=15
```

### Mixed-retention caveat

Providers with different retention windows present a known risk: a
failover from a long-retention provider to a short-retention one may
cause `IsLedgerOutOfRange` errors for older ledger queries. The
indexer handles this by re-clamping to the oldest retained ledger
(accepting the gap), but deployments with heterogeneous providers
should ensure the shortest retention window is ≥ the ingester's
`RETENTION_LEDGERS` setting.

## Ingestion behavior

- **Cold start** (empty database): begins at `latest ledger − RETENTION_LEDGERS`
  (clamped to what the RPC still retains) so it captures as much recent history
  as possible, then follows the chain head. `START_LEDGER` overrides this.
- **Warm start**: resumes from the persisted cursor / last ingested ledger.
- Events are upserted idempotently by ID, so re-scans and restarts never
  duplicate rows.
- If the indexer is down long enough that its resume point falls out of the
  RPC's retention window, it logs a warning and skips ahead to the oldest
  retained ledger (the gap is unrecoverable from RPC — that's the problem this
  project exists to prevent).
- Requests are rate-limited (10/s by default via `RPC_RATE_LIMIT` — the public
  endpoint ceiling; raise it only for paid plans or self-hosted RPCs) and
  errors are retried with jittered exponential backoff. A 429 carrying
  `Retry-After` is honored (capped at 60s) ahead of computed backoff.
- **Ingest-lag alarm**: every poll cycle compares the chain head (fetched via
  `getLatestLedger`) to the last ingested ledger. When the gap exceeds
  `LAG_WARN_LEDGERS` (default `100`), a single WARN-level structured log is
  emitted; a single INFO log fires when the gap closes. Hysteresis keeps the
  alarm quiet between crossings, so a stuck indexer logs once on crossing
  and once on recovery rather than spamming. No log is emitted on cold
  start (no baseline yet) or when the alarm is disabled
  (`LAG_WARN_LEDGERS=0`).
- **Preview writes**: run `sorotrail --dry-run` to fetch and decode the
  live RPC stream and log the event IDs and cursor updates the ingester
  would write. The preview keeps its position in memory, walks the
  currently available data, and exits without writing events, ingestion
  state, derived indexes, or progress rows. It does not apply migrations
  or seed watched contracts, so run it against an already-migrated
  database.
- Topics/values are stored as JSON. When the RPC supports `xdrFormat: "json"`
  its decoding is used verbatim; otherwise the base64 XDR is decoded locally
  into shapes like `{"symbol":"transfer"}`, `{"u64":42}`, `{"i128":"-1000"}`,
  `{"address":"C..."}`.
- The raw base64 XDR is stored alongside the decoded JSON, so an improved
  decoder can be applied to already-indexed events — see
  [decoder replay](#decoder-replay).

## Backfilling historical events

SoroTrail's live ingester only reaches as far back as the Stellar RPC's
retention window (typically 24h on the public testnet, up to a couple
weeks on private deployments). For contracts whose history you care
about, this leaves a permanent blind spot.

`sorotrail backfill` closes that gap by walking `/accounts/{contract_id}/transactions`
on a Horizon deployment that retains historical transaction meta,
decoding each `result_meta_xdr` through the standard pipeline so
backfilled rows are indistinguishable from live-ingested ones
(including raw XDR for replay).

```sh
# First-pass dry run to see what would be written
sorotrail backfill \
  --contract CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC \
  --from-ledger 1 --to-ledger 250000 --dry-run

# Then commit it
sorotrail backfill \
  --contract CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC \
  --from-ledger 1 --to-ledger 250000
```

It is batched, resumable (Ctrl-C and re-run picks up where it stopped),
idempotent (re-runs write nothing once finished), and safe alongside
live ingestion. A single-row `backfill_state` table holds progress so
resume works across restarts; idempotent upserts make the resume
overlap harmless.

Source limitations are spelled out in [docs/backfill.md](docs/backfill.md) —
notably: Horizon must retain historical meta for the target network,
only Soroban V3/V4 transactions carry events, and the public Stellar
testnet Horizon retains everything from protocol 17 onward while
mainnet varies.

## Watched ingestion (per-contract cursors)

When `WATCHED_CONTRACTS` is set (non-empty), SoroTrail switches from the
single global cursor to a **per-contract cursor model** backed by the
`contract_cursors` table.

### How it works

- Each watched contract has its own resume position (last ingested ledger +
  pagination cursor). A contract that falls behind does **not** hold back the
  others.
- The live ingester issues one `getEvents` call per filter batch (the existing
  batching logic: ≤5 contract IDs per filter, ≤5 filters per request).
  Contracts at different positions within the same batch share the RPC call;
  each contract's cursor advances independently based on the events it
  received.
- Adding a contract to the watch list triggers an automatic backfill for it
  from `latest − RETENTION_LEDGERS`, clamped to the RPC's oldest retained
  ledger and ledger 2. This uses the same cold-start rules as an initial
  deployment.
- Contracts that are removed from the watch list keep their cursor row. If
  the contract is added back later and its cursor fell outside RPC retention,
  the indexer skips ahead with a warning (just like a cold start).
- Unwatched mode (empty `WATCHED_CONTRACTS`) keeps the single global
  `ingestion_state` row exactly as before.

### Managing watched contracts from the CLI

The `contracts` command talks to the running API, so it works against a remote
SoroTrail instance as well as the local process. Set `API_KEY` (or pass
`--api-key`) for the management credential and use `--url` when the API is not
at `http://$HTTP_ADDR`:

```sh
# List the persisted operator watch set.
sorotrail contracts list --url https://sorotrail.example.com

# Add a contract. --confirm is required by the API when this is the first
# explicit watch-list entry and ingestion would switch from all contracts.
sorotrail contracts add --url https://sorotrail.example.com --confirm C...

# Stop future ingestion while preserving already stored events.
sorotrail contracts remove --url https://sorotrail.example.com --confirm C...
```

`WATCHED_CONTRACTS` entries configured in the process environment are an
operator overlay and cannot be removed by this command; unset the environment
variable to stop those entries. The CLI never edits the environment or
configuration file.

### Managing watched contracts via the HTTP API

When `API_KEY` is set, operators can inspect and mutate the watch list at
runtime without restarting the process. Every watched contract is keyed by
`(network, contract_id)`:

| Method | Path | Network parameter | Description |
| --- | --- | --- | --- |
| `GET` | `/watched-contracts` | — | Lists all persisted `(network, contract_id)` entries (`source: "api"`) plus any `WATCHED_CONTRACTS` environment overlay (`source: "config"`, `from_config`). |
| `POST` | `/watched-contracts` | Body `"network"` (optional; defaults to the server's `NETWORK`, or `"default"` if unset) | Adds a contract to the watch list for that network. Requires `"confirm": true` (or `?confirm=true`) when adding the first watched contract on that network, since ingestion transitions from indexing all contracts to only the watched set. |
| `DELETE` | `/watched-contracts/{id}` | Query `?network=` (optional; defaults to the server's `NETWORK`, or `"default"` if unset) | Removes a persisted contract from that network's watch list. Requires `?confirm=true` when removing the last watched contract on that network. Returns `409 Conflict` if the contract is pinned via `WATCHED_CONTRACTS`. |

```sh
# Add a contract on the server's default NETWORK (or pass "network": "testnet" explicitly)
curl -s -X POST localhost:8080/watched-contracts \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"contract_id":"CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC","network":"testnet","confirm":true}'

# Remove a contract from a specific network's watch list
curl -s -X DELETE 'localhost:8080/watched-contracts/CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC?network=testnet&confirm=true' \
  -H "X-API-Key: $API_KEY"
```

See [The watch list and its network dimension](docs/architecture.md#the-watch-list-and-its-network-dimension)
for how `buildFilterBatches` selects entries per network and how multi-network
deployments share a single database.

### How to check who is behind

`GET /stats` now includes a `contract_cursors` field — the number of
per-contract cursor rows tracked. Each contract's position can be queried
via the store (e.g. `SELECT * FROM contract_cursors`) to see which contracts
are lagging.

## Decoder replay

Decoders improve over time. `sorotrail replay` re-runs the current decoder
Migrations run automatically on startup.

Configuration
All configuration comes from environment variables (see 
.env.example
):

Variable	Default	Description
RPC_URL	https://soroban-testnet.stellar.org	Stellar RPC endpoint (JSON-RPC 2.0). Point at a provider URL for mainnet.
RPC_RATE_LIMIT	10	Single-provider request rate limit (requests/second). Default matches the public endpoint limit — raising it against the public RPC will get you throttled; set higher only for paid plans or self-hosted RPCs. On 429 the client honors Retry-After (seconds or HTTP-date, capped at 60s).
DATABASE_URL	— (required)	Postgres connection string. SQLite (`sqlite:./sorotrail.db`) and ClickHouse (`clickhouse://…`) are also supported; see [ClickHouse backend support](docs/clickhouse.md) before choosing ClickHouse.
POLL_INTERVAL	5s	Sleep between polls once caught up.
HTTP_ADDR	:8080	API listen address.
WATCHED_CONTRACTS	empty	Comma-separated contract IDs (C...). Empty = ingest all contract events.
START_LEDGER	unset	Force cold-start ingestion from this ledger.
RETENTION_LEDGERS	17280	Cold-start reach-back in ledgers (~24h at 5s/ledger). See [Ingestion behavior](#ingestion-behavior).
LOG_LEVEL	info	debug | info | warn | error.
AUDIT_ENABLED	false	Enable the background auditor. When unset/false the binary behaves exactly like the pre-audit build.
AUDIT_POLL_INTERVAL	30s	Sleep between audit passes.
AUDIT_BATCH_LEDGERS	100	Ledger range covered by one audit pass.
AUDIT_LAG_THRESHOLD	200	Auditor sleeps until ingest is at least this many ledgers past the verified mark.
AUDIT_BUDGET_SHARE	0.10	Fraction of the request budget the audit pool gets (rest goes to ingest).
AUDIT_MAX_RPS	10	Total request budget (split between ingest and audit).
AUDIT_MAX_REPAIR_ATTEMPTS	3	Repair iterations before a finding is kept open as unrecoverable.
AUDIT_FINDING_MAX_LEDGERS	100	Largest range a single finding is allowed to span.
RATE_LIMIT_RPS	unset	Per-client HTTP request rate limit (requests/second). Both RATE_LIMIT_RPS and RATE_LIMIT_BURST must be set together; otherwise no rate limiting is applied.
RATE_LIMIT_BURST	unset	Maximum instantaneous burst size for the rate limiter. Pairs with RATE_LIMIT_RPS.
RATE_LIMIT_TRUSTED_PROXY	false	Honor X-Forwarded-For for client IP detection. Must only be enabled behind a proxy you trust to strip/rewrite the header — clients control X-Forwarded-For themselves, so enabling it on an Internet-facing surface lets any caller pick their own rate-limit key.
CACHE_PRIVATE	false	Flip cacheable responses from Cache-Control: public to private. Set this when the deployment serves per-user data behind an auth layer (see Caching).
Ingestion behavior
Cold start (empty database): begins at latest ledger − RETENTION_LEDGERS
(clamped to what the RPC still retains) so it captures as much recent history
as possible, then follows the chain head. START_LEDGER overrides this.
Warm start: resumes from the persisted cursor / last ingested ledger.
Events are upserted idempotently by ID, so re-scans and restarts never
duplicate rows.
If the indexer is down long enough that its resume point falls out of the
RPC's retention window, it logs a warning and skips ahead to the oldest
retained ledger (the gap is unrecoverable from RPC — that's the problem this
project exists to prevent).
Requests are rate-limited (10/s by default, matching public endpoint limits —
raise it via `RPC_RATE_LIMIT` only for paid plans or self-hosted RPCs) and
errors are retried with jittered exponential backoff; when the provider
responds 429 with a `Retry-After` header, that hint (seconds or HTTP-date,
capped at 60s) is honored before falling back to computed backoff.
Topics/values are stored as JSON. When the RPC supports xdrFormat: "json"
its decoding is used verbatim; otherwise the base64 XDR is decoded locally
into shapes like {"symbol":"transfer"}, {"u64":42}, {"i128":"-1000"},
{"address":"C..."}.
The raw base64 XDR is stored alongside the decoded JSON, so an improved
decoder can be applied to already-indexed events — see
decoder replay. This intentionally duplicates payload
data in events.topics_xdr and events.value_xdr; budget extra event-table
storage for deployments that retain large event histories.
Decoder replay
Decoders improve over time. sorotrail replay re-runs the current decoder
over stored raw XDR and rewrites the decoded columns, so improvements apply
to everything already indexed instead of only to future events.
The raw base64 XDR is stored alongside the decoded JSON specifically so an
improved decoder can be applied to already-indexed events. This intentionally
duplicates payload data in `events.topics_xdr` and `events.value_xdr`; budget
extra event-table storage for deployments that retain large event histories.

Shell

sorotrail replay --from-ledger 250000 --dry-run   # see what would change
sorotrail replay --from-ledger 250000             # rewrite it
It is batched, resumable (Ctrl-C and re-run picks up where it stopped),
idempotent, and safe to run against a live database while ingestion
continues; a Postgres advisory lock prevents two replays at once.

For the full documentation index, see [docs/README.md](docs/README.md).
See [docs/replay.md](docs/replay.md) for flags, the summary output, the
See [docs/replay.md](docs/replay.md) for the end-to-end workflow — sizing
the job, dry-running it, spot-checking a single event, running it in chunks,
and verifying the result — plus the flag reference, the summary output, the
advisory-lock strategy, and the derivation order for dependent tables.

When something goes wrong, [docs/troubleshooting.md](docs/troubleshooting.md)
maps the common RPC, database, API and replay errors to their fixes.

## Compression

Responses are gzip- or deflate-encoded when the client advertises support via
`Accept-Encoding`, which matters most for event listings — a 200-event page is
largely repetitive JSON keys and compresses well.

Compression is registered on the read routes whose responses grow with the
data: event and contract lists, aggregate buckets, transaction siblings, raw
and single events, contract stats, subscriptions, deliveries, watched contracts
and address activity. Bounded reads (`/events/count`, `/contracts/{id}`,
`/stats`, `/subscriptions/{id}`) and streaming exports are registered outside
that group, so they are sent identity. Within the compressed routes the
decision is still per response: encoding is applied only once the body reaches
`COMPRESS_MIN_SIZE` (1400 bytes by default — roughly one Ethernet MTU). Below
that, encoding costs CPU on both ends and can make the body *larger* once the
gzip header and trailer are counted, so small responses (error envelopes,
`/health`, a small single event) are sent as-is.

Clients that don't advertise an encoding get the original bytes, byte for
byte. `gzip` is preferred over `deflate` when both are offered, and
`gzip;q=0` is honored as a refusal rather than a low ranking.

Some things are deliberately left alone:

- **WebSocket upgrades** (`/events/ws`) bypass the middleware entirely — the
  response is a `101` and the connection is then taken over.
- **Streaming responses** that flush before reaching the threshold give up on
  compression rather than holding bytes back, so a live stream never stalls
  waiting for a buffer to fill.
- **`204` and `304`** carry no body, and a `304` with `Content-Encoding`
  misleads caches.
- **Non-compressible media types** (images, already-compressed payloads) and
  bodies a handler already encoded itself.

`Vary: Accept-Encoding` is always set, so a shared cache never serves a
compressed body to a client that can't decode it. Compressing produces a
different representation of the same resource, so a strong `ETag` is weakened
(`"v1"` → `W/"v1"`) when a response is encoded; conditional requests still
match, since `If-None-Match` comparison ignores the `W/` prefix.

## API reference

GET /health
Reports the API's view of its dependencies, each reported individually with
its own state (`ok`, `degraded` or `unready`), reason, and latency. 200 when
every check is ok, 503 otherwise.

### Pagination

Every list endpoint uses cursor-based pagination with a consistent contract:

- **Request parameters**: `?cursor=<opaque>&limit=<int>` (both optional)
- **Response envelope**: each list response includes a `"cursor"` field.
  When non-empty, more results exist — pass it back as `?cursor=` for
  the next page. When empty or omitted, the result set is exhausted.
- **Cursor format**: the cursor is the last row's sort-key value
  (typically an event ID or integer primary key). It is opaque —
  clients must never inspect or modify it. Sending an invalid cursor
  returns `400 Bad Request` with the standard error envelope
  `{"error": "invalid cursor ..."}`.
- **Defaults**: `limit` defaults to 50 when unset; the maximum is 500
  (configurable via `API_MAX_LIMIT`).
  Values outside `[1, API_MAX_LIMIT]` return `400 Bad Request`.
- **Empty result sets** return an empty array with no `"cursor"` field
  (or an empty string cursor, depending on the endpoint).

```sh
# First page
curl -s 'localhost:8080/events?limit=10'
# {"events":[...],"cursor":"0001099511627776-0000000009"}

# Next page using the cursor from the previous response
curl -s 'localhost:8080/events?cursor=0001099511627776-0000000009&limit=10'
```

### `GET /health`

Reports the API's view of its dependencies — the database and the Stellar
RPC — each one individually: `checks` holds one entry per dependency with
its own `status` (`ok` | `degraded` | `unready`), a `detail` explaining any
non-ok status, and how long that check alone took (`latency_ms`). Every
check runs concurrently with its own 5-second budget, so one hung
dependency cannot starve another's or mask its state. `200` only when
every check is `ok`; a `degraded` or `unready` check yields `503`.

curl -s localhost:8080/health
JSON

{"status":"ok","checks":{"database":{"status":"ok","latency_ms":1},"rpc":{"status":"ok","latency_ms":84}}}

### `GET /livez`

Liveness probe for the process alone. Always `200` while the process is
running, and it never touches a dependency — a dead database must pull
the instance from rotation via `/readyz`, not get the binary restarted.
Its `checks` carries the single `process` entry and nothing else.

curl -s localhost:8080/livez
JSON

{"status":"ok","checks":{"process":{"status":"ok","latency_ms":0}}}

### `GET /readyz`

Readiness probe: the same per-dependency envelope as `/health`, plus the
`ingestion_lag` check. The thresholds that separate the states:

- **`unready`** — a dependency gave no answer: it errored, or blew its
  5-second per-check budget. Applies to the database, the RPC, the
  ingestion-state row, and the chain head (needed for the lag check).
- **`degraded`** — everything answered, but suboptimal: the RPC reports
  `getHealth` status other than `healthy`, or ingestion is more than 100
  ledgers behind the chain head.
- **`ok`** — everything answered and within threshold.

Both `degraded` and `unready` answer `503` — staleness and failure both
pull the instance from rotation — and the split lives in the body so an
operator knows whether to wait or to intervene. The full response shape
is documented in [`api/openapi.yaml`](api/openapi.yaml).

curl -s localhost:8080/readyz
JSON

{"status":"ok","checks":{"database":{"status":"ok","latency_ms":1},"rpc":{"status":"ok","latency_ms":84},"ingestion_lag":{"status":"ok","latency_ms":2}}}

GET /events
Lists stored events in ascending (oldest-first) or descending (newest-first) order. Defaults to ascending.

Query parameters (all optional, combinable):

Param	Example	Meaning
contract_id	CDLZ...CYSC	Only events from this contract.
type	contract	contract | system | diagnostic.
topic	{"symbol":"transfer"}	Exact match against any topic position. A bare word is treated as a JSON string.
topic_contains	[{"address":"G..."}]	Postgres jsonb containment (@>) against the topics array. Pass an array to match one or more topic elements: [{"address":"G..."}] matches any event where a topic contains that address; [{"symbol":"transfer"},{"address":"G..."}] requires both. Must be parseable JSON (400 otherwise). Uses the GIN index on topics.
topic0	{"symbol":"transfer"}	Exact match against topic position 0.
topic1	{"address":"G..."}	Exact match against topic position 1.
topic2	{"address":"G..."}	Exact match against topic position 2.
topic3	{"u64":7}	Exact match against topic position 3.
from_ledger	250000	Inclusive lower ledger bound.
to_ledger	260000	Inclusive upper ledger bound.
from_time	2026-07-21T00:00:00Z	Inclusive lower created_at bound (RFC 3339). Sub-second precision and missing timezone are rejected.
to_time	2026-07-22T00:00:00Z	Inclusive upper created_at bound (RFC 3339). Sub-second precision and missing timezone are rejected.
limit	50	Page size, 1–200 (default 50). Values outside [1, 200] or non-integers return HTTP 400.
cursor	0001234...	Opaque pagination cursor from a previous response. Must consist of alphanumeric characters, hyphens, underscores, dots, or colons (up to 128 characters). Malformed cursors return HTTP 400.
order	desc	asc
decoded	true	When true, enriches events with spec-driven named fields. Contracts without a spec return flagged raw data with "decoded": false.
include_xdr	true	When true, includes raw base64 topics_xdr and value_xdr on each event. Omitted by default to keep responses small.
Topic filters may use topic for any-position matching, or topic0..topic3 for position-specific matching. topic and positional topic filters cannot be combined.

Shell

| Param | Example | Meaning |
| --- | --- | --- |
| `contract_id` | `CDLZ...CYSC` | Only events from this contract. |
| `type` | `contract` | `contract` \| `system` \| `diagnostic`. |
| `in_successful_call` | `true` | `true` \| `false`. Only events that ran inside a successful call (`true`), or only diagnostic events from failed calls (`false`). |
| `topic` | `{"symbol":"transfer"}` | Exact match against any topic position. A bare word is treated as a JSON string. |
| `topic0` | `{"symbol":"transfer"}` | Exact match against topic position 0. |
| `topic1` | `{"address":"G..."}` | Exact match against topic position 1. |
| `topic2` | `{"address":"G..."}` | Exact match against topic position 2. |
| `topic3` | `{"u64":7}` | Exact match against topic position 3. |
| `tx_hash` | `9f5c...` | Only events from this transaction hash. |
| `in_successful_call` | `true` | `true` \| `false`; filters by whether the enclosing call succeeded. Omitted — no constraint. |
| `from_ledger` | `250000` | Inclusive lower ledger bound. |
| `to_ledger` | `260000` | Inclusive upper ledger bound. |
| `from_time` | `2026-07-21T00:00:00Z` | Inclusive lower `created_at` bound (RFC 3339). Sub-second precision and missing timezone are rejected. |
| `to_time` | `2026-07-22T00:00:00Z` | Inclusive upper `created_at` bound (RFC 3339). Sub-second precision and missing timezone are rejected. |
| `limit` | `50` | Page size, 1–500 (default 50). Configurable max via `API_MAX_LIMIT`. |
| `cursor` | `0001234...` | Opaque pagination cursor from a previous response. |
| `order` | `desc` | `asc` \| `desc`, defaults to asc. Sort direction. |
| `order_by` | `created_at` | `id` \| `ledger` \| `created_at`, defaults to `id`. Sort column. Anything else is a `400`. |
| `decoded` | `true` | `true` \| `false`. `true` enriches events with spec-driven named fields; contracts without a spec return flagged raw data with `"decoded": false`. `false` is the opt-out — see [Opting out of decoding](#opting-out-of-decoding). |

#### Filter examples

Every parameter in the table above is a query parameter on the same
endpoint, so each filter is one copy-paste `curl` away. Replace the
placeholder values (contract ID, hashes, addresses) with real ones.

```sh
# Contract: a single ID (a comma-separated list matches several at once)
curl -s 'localhost:8080/events?contract_id=CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC&limit=5'

# Event type: contract | system | diagnostic
curl -s 'localhost:8080/events?type=contract&limit=5'

# Only events from successful (true) or failed (false) calls
curl -s 'localhost:8080/events?in_successful_call=true&limit=5'

# Topic: exact match against any position
curl -s 'localhost:8080/events?topic={"symbol":"transfer"}&limit=5'

# Topic containment: events whose topics include an address
curl -s 'localhost:8080/events?topic_contains=[{"address":"GA...5WI"}]&limit=5'

# Position-specific topics: topic0..topic3
curl -s 'localhost:8080/events?topic0={"symbol":"transfer"}&limit=5'
curl -s 'localhost:8080/events?topic1={"address":"GABC..."}&limit=5'
curl -s 'localhost:8080/events?topic2={"address":"GDEF..."}&limit=5'
curl -s 'localhost:8080/events?topic3={"u64":7}&limit=5'

# Transaction hash
curl -s 'localhost:8080/events?tx_hash=9f5c7a2b...&limit=5'

# Ledger range (inclusive on both ends)
curl -s 'localhost:8080/events?from_ledger=250000&to_ledger=260000'

# created_at range (RFC 3339, inclusive on both ends)
curl -s 'localhost:8080/events?from_time=2026-07-21T00:00:00Z&to_time=2026-07-22T00:00:00Z'

# Page size, then the next page via the cursor from the previous response
curl -s 'localhost:8080/events?limit=50'
curl -s 'localhost:8080/events?cursor=0001099511627776-0000000009&limit=50'

# Sort direction and sort column
curl -s 'localhost:8080/events?order=desc&limit=50'
curl -s 'localhost:8080/events?order_by=created_at&order=desc&limit=50'

# Rendering: skip spec enrichment, or include the raw base64 XDR
curl -s 'localhost:8080/events?decoded=false&limit=5'
curl -s 'localhost:8080/events?include_xdr=true&limit=5'
```

#### Opting out of decoding

`?decoded=false` returns the stored event columns exactly as they are. No
spec enrichment runs, and the additive `sep41_event` envelope the default
rendering attaches to SEP-41 token events is omitted:

```sh
# Default: SEP-41 token events carry a normalized sep41_event envelope.
curl -s 'localhost:8080/events?limit=1' | jq '.events[0] | keys'

# Opt out: the raw stored topics/value, and nothing derived from them.
curl -s 'localhost:8080/events?limit=1&decoded=false' | jq '.events[0] | keys'
```

Use it when you want byte-stable stored values — diffing two deployments,
feeding a decoder of your own, or reproducing what a replay would read. The
parameter is a three-way switch: `true` enriches, `false` opts out, and an
absent (or unrecognised) value keeps the default rendering, so no existing
client changes shape. It composes with `include_xdr=true`, which still
projects `topics_xdr` / `value_xdr`, and is honoured on `/events`,
`/events/{id}`, `/events/{id}/transaction`, and the `?stream=true` NDJSON
path.

Decode failures are surfaced, not dropped: when an event matches a spec but
the spec-declared fields cannot be decoded (or the topics are malformed),
the enriched response keeps the raw event alongside `"decoded": false` and a
`decode_error` string explaining what failed, e.g.
`"decode_error": "decoding topic field ...: cannot decode"`. Every such
failure is also counted in `GET /stats` (see below). For contracts that do
not embed a `contractspecv0` section on-chain (or whose Wasm is unreachable),
operators can upload a manual spec override via `PUT /contracts/{id}/spec` —
see [Contract Spec Overrides](docs/spec-overrides.md).
| `include_xdr` | `true` | When `true`, includes raw base64 `topics_xdr` and `value_xdr` on each event. Omitted by default to keep responses small. |

Topic filters may use `topic` for any-position matching, or `topic0`..`topic3` for position-specific matching. `topic` and positional topic filters cannot be combined.

#### Ordering and pagination

`order_by` picks the sort column and `order` the direction, so they combine:

```sh
curl -s 'localhost:8080/events?order_by=created_at&order=desc&limit=100'
```

Pagination stays correct under every ordering. `ledger` and `created_at` both
have duplicates — a ledger holds many events, and a batch insert stamps one
`created_at` on all of them — so those orderings sort by `(column, id)` and
their cursors carry both halves. That keeps a page boundary landing in the
middle of a run of equal values from skipping or repeating rows.

Cursors are opaque and tied to the ordering that produced them: feeding a
cursor from one `order_by` into another returns `400`. Always pass back the
`cursor` from the previous response with the same `order_by`/`order`. Cursors
issued for the default `id` ordering are unchanged, so existing clients keep
working.

```sh
curl -s 'localhost:8080/events?contract_id=CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC&topic={"symbol":"transfer"}&limit=2'
Containment search (topic_contains) lets you filter by partial topic
structure — e.g. any event involving a specific address, even when you
don't know the full topic shape:

Shell

# Events whose topics include a specific address
curl -s 'localhost:8080/events?topic_contains=[{"address":"GA...5WI"}]&limit=5'
# Events with both a transfer symbol and a specific address
curl -s 'localhost:8080/events?topic_contains=[{"symbol":"transfer"},{"address":"GA...5WI"}]&limit=5'
Semantics: topic_contains uses Postgres jsonb containment (@>),
not substring matching. topic_contains=[{"address":"G..."}] means
"the topics array contains an element that itself jsonb-contains
{"address":"G..."}", so {"address":"G...","symbol":"transfer"}
matches. For exact element equality use topic instead.

Shell

curl -s 'localhost:8080/events?topic0={"symbol":"transfer"}&topic1={"address":"GABC..."}&topic2={"address":"GDEF..."}'
JSON

```sh
curl -s 'localhost:8080/events?topic0={"symbol":"transfer"}&topic1={"address":"GABC..."}&topic2={"address":"GDEF..."}'
```

```json
{
  "events": [
    {
      "id": "0001099511627776-0000000001",
      "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
      "ledger": 256000,
      "type": "contract",
      "tx_hash": "9f5c...",
      "tx_index": 1,
      "op_index": 0,
      "in_successful_call": true,
      "topics": [{"symbol":"transfer"},{"address":"G..."},{"address":"G..."}],
      "value": {"i128":"10000000"},
      "created_at": "2026-07-16T12:00:00Z"
    }
  ],
  "cursor": "0001099511627776-0000000001"
}
cursor is present when more results exist; pass it back as ?cursor= for
the next page.

When include_xdr=true, events also include the original base64 XDR payload:

JSON

{
  "topics_xdr": ["AAAADwAAAAh0cmFuc2Zlcg=="],
  "value_xdr": "AAAACgAAAAAAAAAB"
}
```

Events whose topics and value match a SEP-41 token standard shape
(`transfer`, `mint`, `burn`, `clawback`, `approve` per SEP-41 / CAP-46-6)
are also tagged with a `sep41_event` object carrying the normalized
fields — addresses stay as the original `G…`/`C…` strings, amounts stay
as decimal strings (no float precision loss), muxed transfers expose
`to_muxed_id` from the data map, and CAP-0067 trailing SEP-0011 asset
strings surface as `asset`. Non-matching events get no extra field; the
augmentation is additive, never destructive.

```json
{
  "sep41_event": {
    "standard": "sep41",
    "event": "transfer",
    "from": "GA…",
    "to": "GB…",
    "amount": "10000000",
    "asset": "native"
  }
}
```

A `mint` / `burn` / `clawback` event omits the irrelevant side
(`transfer` has `from` and `to`; `mint` has only `to`; `burn` and
`clawback` have only `from`; `approve` has `from`, `spender`,
`expiration_ledger`).

Time filtering narrows results and does not change ordering (events remain in
ascending event-ID order, which agrees with created_at order because both
follow ledger sequence).

Shell

curl -s 'localhost:8080/events?from_time=2026-07-21T14:00:00Z&to_time=2026-07-21T15:00:00Z'
GET /events/{id}
Fetch a single event by its ID (the TOID-based identifier from the RPC).
404 if unknown.

Shell

curl -s localhost:8080/events/0001099511627776-0000000001

### `GET /events/aggregate`

Returns event counts grouped into buckets instead of individual events. It
accepts the same event filters as `GET /events` — `contract_id`, `type`,
`in_successful_call`, `topic`/`topic0`..`topic3`, `topic_contains`, `tx_hash`,
`from_ledger`, `to_ledger`, `from_time`, and `to_time` — applied before
bucketing.

| Param | Example | Meaning |
| --- | --- | --- |
| `bucket` | `ledger` | Required. `ledger` counts events per ledger. Any other value is parsed as a Go duration (`1h`, `24h`) and counts events per wall-clock interval. |
| `cursor`, `limit`, `order`, `order_by` | | Accepted but ignored: aggregation always returns every bucket in one response. |

Each bucket is `{"bucket": "...", "count": N}`. Ledger buckets are decimal
ledger numbers; time buckets are `YYYY-MM-DDTHH:MM:SS` timestamps aligned to
the requested interval. Buckets with no events are omitted, and the array is
ordered by bucket ascending.

**Limits.** The `bucket` parameter is required; a missing or unparseable value
is a `400`. Durations must be positive and are resolved to whole seconds, so
sub-second intervals are not supported, and `d` is not a Go duration unit —
use `24h` for a day. There is no server-side cap on the ledger or time range
and no pagination: every event matching the filters is aggregated into the
response. Narrow wide queries with the filters above; aggregation is treated
as an expensive, rate-limited read.

```sh
# One bucket per ledger, restricted to a contract and a ledger range
curl -s 'localhost:8080/events/aggregate?bucket=ledger&contract_id=CDLZ...CYSC&from_ledger=256000&to_ledger=256001'
```

```json
{
  "buckets": [
    {"bucket": "256000", "count": 5},
    {"bucket": "256001", "count": 3}
  ]
}
```

```sh
# One bucket per day, restricted to a time range
curl -s 'localhost:8080/events/aggregate?bucket=24h&from_time=2026-07-21T00:00:00Z&to_time=2026-07-23T00:00:00Z'
```

```json
{
  "buckets": [
    {"bucket": "2026-07-21T00:00:00", "count": 42},
    {"bucket": "2026-07-22T00:00:00", "count": 17}
  ]
}
```

### `GET /contracts`

Lists every indexed contract with per-contract activity: total event
count, the ledger range it was seen in (`first_ledger`–`last_ledger`),
and the wall-clock time of its most recent event (`last_seen`). Ordered
by `contract_id` ascending; pass `sort=count&order=desc` to rank by
activity instead.

Paginated like `/events`: opaque `cursor`, `limit` 1–200 (default 50),
`cursor` omitted on the last page. Optional `contract_id=` narrows the
listing to contracts whose ID starts with the given prefix.

```sh
curl -s localhost:8080/contracts?limit=50
```

```json
{
  "contracts": [
    {
      "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
      "event_count": 1204,
      "first_ledger": 250010,
      "last_ledger": 260123,
      "last_seen": "2026-08-01T12:34:56Z"
    }
  ],
  "count": 1
}
```

| Param | Default | Notes |
|---|---|---|
| `limit` | `50` | Page size, 1–200. |
| `cursor` | — | Opaque cursor from a previous response. |
| `sort` | `contract_id` | One of `contract_id`, `count`, `first_ledger`, `last_ledger`, `last_seen`. |
| `order` | `asc` for `contract_id`, else `desc` | Sort direction. |
| `contract_id` | — | Prefix filter on the contract ID. |

### `GET /contracts/{id}/stats`

```sh
curl -s localhost:8080/contracts/CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC/stats
```

```json
{
  "contract_id":"CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
  "name":"USD Coin",
  "symbol":"USDC",
  "decimals":6,
  "event_count":1423
}
```

GET /contracts/{id}/events
Convenience wrapper for GET /events?contract_id={id}; accepts the same
remaining query parameters.

Shell

curl -s localhost:8080/contracts/CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC/events?limit=10
Webhooks
Consumers can register callback URLs that receive matching events as they are
ingested. Delivery is asynchronous — it never blocks ingestion — and includes
HMAC-SHA256 signatures so subscribers can verify payload authenticity.

POST /subscriptions
Register a new webhook subscription.

Shell

curl -s -X POST localhost:8080/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://example.com/webhook",
    "secret": "whsec_z8eP5qL3vR2xK9yB4w",
    "filters": {
      "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
      "type": "contract",
      "topic": {"symbol":"transfer"}
    }
  }'
Response (201 Created):

### `GET /contracts/{id}/export`

Streams a contract's stored events for a closed ledger range as an
`attachment` download. Either `csv` (default) or `ndjson` is supported
via `?format=csv|ndjson`. Ledger bounds are required; ranges larger
than `EXPORT_MAX_RANGE` (default `17280` ledgers, roughly 24h) return
`400` with the bound included in the error.

```sh
# CSV — id, ledger, type, tx_hash, topics (JSON string), value (JSON string)
curl -OJ 'localhost:8080/contracts/CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC/export?from_ledger=250000&to_ledger=260000'

# NDJSON — one event object per line, same shape as /events
curl -OJ 'localhost:8080/contracts/CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC/export?from_ledger=250000&to_ledger=260000&format=ndjson'
```

The response carries
`Content-Disposition: attachment; filename="<id>-ledgers-<from>-<to>.<format>"`
so downloads land under intuitive file names, and `Cache-Control: no-store`
keeps stale browser caches from freezing a snapshot. The store is queried
in fixed-size pages (`200` rows, at the `MaxQueryLimit` ceiling), so
memory usage stays bounded regardless of the ledger span.

### Ingestion behavior additions

- **Adaptive polling** (`POLL_INTERVAL_MIN`/`POLL_INTERVAL_MAX`, both
  unset by default): once caught up, a cycle that just observed backlog
  (more data was available than one cycle fetched — a full page, or a
  window sweep that didn't reach the chain head) halves the effective
  poll interval toward `POLL_INTERVAL_MIN` so a burst gets followed up
  on quickly; an idle cycle (fully caught up, nothing left to fetch)
  grows it by 25% toward `POLL_INTERVAL_MAX` so a quiet chain isn't
  polled needlessly often. The effective interval is always clamped into
  `[POLL_INTERVAL_MIN, POLL_INTERVAL_MAX]` and is reported live at
  `/stats` as `ingester.effective_poll_interval_ms`. Leaving both unset
  collapses the range to a single point at `POLL_INTERVAL` — adaptation
  becomes a no-op and the ingester behaves exactly as it did before this
  existed.
- **Parallel sweeps** (`SWEEP_CONCURRENCY`, default `1`): deployments
  watching more than the per-request 25 contracts split the filter set
  into multiple request chains paged through each `SweepWindow` ledger
  span. With the default the chains are still issued sequentially;
  raise `SWEEP_CONCURRENCY` against a private RPC to fan the chains
  out via bounded concurrency. The HTTPClient's interval limiter caps
  total request rate at ~10 req/s regardless, so the parallelism only
  helps when the RPC has headroom past the public ceiling. The
  single-batch path (`<=25` watched contracts) is unchanged.
  `SWEEP_CONCURRENCY` also bounds database backpressure: each fanned-out
  goroutine writes its page before fetching its next one, so it never
  runs more concurrent `UpsertEvents` calls than this limit — a slow
  store lengthens each goroutine's cycle rather than piling up unbounded
  concurrent writes.
- **Reorg detection** (`REORG_CONFIRMATION_WINDOW`, default `64`): after
  every successful ingest cycle the Run loop re-fetches the range
  `[frontier - REORG_CONFIRMATION_WINDOW, frontier - 1]` and replaces
  any drift via the auditor's transactional delete + insert repair
  (`ReplaceEventsInRange`). Rows past the window are treated as
  **finalized** and never rewritten — once a ledger stays more than
  `REORG_CONFIRMATION_WINDOW` behind the ingest frontier the re-scan
  can no longer mutate its rows. Set `REORG_CONFIRMATION_WINDOW=0` to
  disable the re-scan entirely.
- **Per-cycle event cap** (`MAX_EVENTS_PER_CYCLE`, default unset): caps
  how many events a single ingestion cycle may process, bounding
  per-cycle memory and latency on busy chains. In single-page mode the
  getEvents pagination limit is clamped down to the cap; in window-sweep
  mode all filter batches share one budget and the sweep stops issuing
  requests once it is exhausted. A cap-truncated window is deliberately
  left incomplete — the ingest frontier stays put and the next cycle
  re-scans the remainder, with idempotent upserts absorbing the overlap.
  Unset/zero disables the cap entirely (pre-cap behavior).

### Graceful shutdown

A SIGINT or SIGTERM cancels the root context, which propagates into:

- The HTTP server: `Shutdown` holds open connections while they finish
  their current request, bounded by `SHUTDOWN_TIMEOUT` (default `15s`).
- The ingester: `Run` lets the current `runOnce` cycle wind down to its
  next iteration boundary, then returns `context.Canceled`.
  `ingestion_state` is only advanced at the end of a successful cycle,
  so a cancelled cycle leaves the frontier at the last fully-persisted
  ledger; restart resumes from there with idempotent upserts covering
  any in-flight rows on the next pass.

This guarantees no panics and no truncated writes on `Ctrl-C` / `kill`,
and the cursor is always persisted so the next process picks up exactly
where the previous one stopped.

### Config hot-reload (SIGHUP)

Sending `SIGHUP` to the running indexer process re-reads the environment
and applies a safe subset live, with no restart:

- **`POLL_INTERVAL`** — takes effect on the ingester's next caught-up
  sleep.
- **`LOG_LEVEL`** — takes effect immediately for all subsequent log lines.

The full environment is re-parsed and validated exactly as it is at
startup (`config.Load`); if the result is invalid (e.g. a malformed
`POLL_INTERVAL` or a `LOG_LEVEL` outside `debug|info|warn|error`) the
reload is rejected, an error is logged, and the previously-running
configuration stays active untouched.

Everything else — `DATABASE_URL`, `RPC_URL`/`RPC_URLS`, `LOG_FORMAT`,
`HTTP_ADDR`, and the rest of the topology — is topology, not a tunable:
changing it live would mean reconstructing the store, RPC client, or log
handler mid-flight, which the indexer only ever does at startup. If a
`SIGHUP` reload observes one of those differing from the running value,
it logs a warning naming the field and leaves it untouched rather than
failing the whole reload — restart the process to pick up a topology
change. `kill -HUP <pid>` (or `docker kill --signal=HUP <container>`)
triggers a reload; the one-shot subcommands (`replay`, `backfill`,
`index-addresses`) have no reload path since they exit on their own.

### GraphQL API

Read-only GraphQL endpoint at `POST /graphql`, schema-first with
Shared query-builder helpers in `internal/api/queries` so REST and
GraphQL validate filters identically. Same `EventFilter` shape,
same `Cursor` semantics, no drift between transports. See the
[GraphQL API Guide](docs/graphql.md) for the full reference, including
example queries for every top-level field, complexity calculation, and
multi-tenant scope behavior.

#### Endpoints

- **`POST /graphql`** — accepts a JSON body
  `{"query": "...", "variables": {...}, "operationName": "..."}`. Returns
  the standard GraphQL envelope `{"data": ..., "errors": ...}`.
- **`GET /graphql?query=...`** — same handler; useful for browser
  playground GET hits.
- **`GET /graphiql`** — dev-mode GraphiQL playground. Disabled by
  default; set `GRAPHQL_PLAYGROUND=true` to serve it.

#### Limits

To prevent abuse, every operation runs through two pre-flight checks
before any resolver runs:

- **Depth**: 10 (hard cap). Anything deeper is rejected with an
  `errors[].message` describing the violation.
- **Complexity**: 1000 (hard cap). Connection-style fields cost 25,
  leaf fields 1, plus a 5-unit operation overhead. Wide fanout sits
  comfortably within the cap; a pathological 100k-field request is
  rejected before SQL touches the events table.

Both limits are configurable in `internal/api/graphql/limits.go`.
Bumping them requires rebaselining against real client queries.

#### Schema highlights

Queries (read-only, no mutations):

- `events(filter: EventFilterInput, page: PageInput): EventConnection!`
- `tokenEvents(filter: EventFilterInput, page: PageInput): TokenEventConnection!`
- `contracts(page: PageInput): ContractConnection!`
- `event(id: ID!): Event` — single event lookup, null when missing.
- `contract(id: ID!): Contract` — single watched-contract lookup.

Filter input fields mirror the REST `GET /events` query parameters:

- `contractId`, `types[]`, `topic`, `topics.t0..t3`, `topicContains`,
  `txHash`, `fromLedger`/`toLedger`, `fromTime`/`toTime`.

Pagination input is Relay-style: `first`/`after` for forward,
`last`/`before` for backward (currently unsupported and rejected
with an error message — see `queries.ResolvePage`). Sort: `order`
+ `orderBy` (defaults ASC/id).

#### Example 1 — list events with filter + cursor pagination

```graphql
query EventsForContract($id: ID!, $first: Int!) {
  events(
    filter: { contractId: $id, type: CONTRACT }
    page: { first: $first, orderBy: LEDGER, order: ASC }
  ) {
    edges {
      cursor
      node { id contractId ledger type topics value createdAt }
    }
    nodes { id ledger createdAt }
    pageInfo { hasNextPage endCursor }
    totalCount
  }
}
```

Variables:

```json
{
  "id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
  "first": 10
}
```

Response (200 OK):

```json
{
  "data": {
    "events": {
      "edges": [
        {
          "cursor": "eyJpZCI6IjAwMDEwOTk1MTE2Mjc3NzYtMDAwMDAwMDAwMSIsIm9yZGVyX2J5IjoiaWQiLCJvcmRlciI6ImFzYyJ9",
          "node": {
            "id": "0001099511627776-0000000001",
            "contractId": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
            "ledger": 256000,
            "type": "contract",
            "topics": [{"symbol":"transfer"}, {"address":"G..."}],
            "value": {"i128":"10000000"},
            "createdAt": "2026-07-16T12:00:00Z"
          }
        }
      ],
      "nodes": [
        {
          "id": "0001099511627776-0000000001",
          "ledger": 256000,
          "createdAt": "2026-07-16T12:00:00Z"
        }
      ],
      "pageInfo": { "hasNextPage": true, "endCursor": "eyJpZCI6..." },
      "totalCount": 4321
    }
  }
}
```

Pass `endCursor` back as `page.after` to retrieve the next page.
Cursors are opaque — base64-JSON `{LastID, OrderBy, Order}` — so
clients should treat them as strings.

#### Example 2 — list token events with spec decoding

```graphql
query TokenEvents($id: ID!) {
  tokenEvents(
    filter: { contractId: $id, topic: "transfer", topicContains: [{"symbol":"transfer"}] }
    page: { first: 5, orderBy: LEDGER, order: DESC }
  ) {
    edges { cursor node { id ledger } }
    nodes {
      id
      decoded
      decodedEvent { name fields }
      topics
      value
    }
    pageInfo { hasNextPage endCursor }
    totalCount
  }
}
```

Variables:

```json
{ "id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC" }
```

Response (200 OK; `decodedEvent.fields` is only populated when
`decoded == true`):

```json
{
  "data": {
    "tokenEvents": {
      "edges": [{"cursor": "...", "node": {"id": "...", "ledger": 256100}}],
      "nodes": [
        {
          "id": "0001099511627776-0000000042",
          "decoded": true,
          "decodedEvent": {
            "name": "transfer",
            "fields": {"from": "G...", "to": "G...", "amount": "10000000"}
          },
          "topics": [{"symbol":"transfer"}, {"address":"G..."}, {"address":"G..."}],
          "value": {"i128":"10000000"}
        }
      ],
      "pageInfo": { "hasNextPage": false, "endCursor": null },
      "totalCount": 1
    }
  }
}
```

#### Filter + pagination parity with REST

Both transports share `internal/api/queries`: type whitelists, topic
positional rules, ledger/time bounds, cursor validation, page-size
caps are identical. A REST request rejected with `400 invalid cursor`
returns the same `errors[].message` from GraphQL. Conversely a
GraphQL topic/topic0 conflict returns the same `errors[].message` as
the REST `/events?topic=…&topic0=…` handler.


### Webhooks

Consumers can register callback URLs that receive matching events as they are
ingested. Delivery is asynchronous — it never blocks ingestion — and includes
HMAC-SHA256 signatures so subscribers can verify payload authenticity.

#### `POST /subscriptions`

Register a new webhook subscription.

```sh
curl -s -X POST localhost:8080/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://example.com/webhook",
    "secret": "whsec_z8eP5qL3vR2xK9yB4w",
    "filters": {
      "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
      "type": "contract",
      "topic": {"symbol":"transfer"}
    }
  }'
```

Response (`201 Created`):

```json
{
  "id": 1,
  "url": "https://example.com/webhook",
  "filters": {
    "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
    "type": "contract",
    "topic": {"symbol":"transfer"}
  },
  "secret": "whsec_z8eP5qL3vR2xK9yB4w",
  "enabled": true,
  "failure_count": 0,
  "created_at": "2026-07-24T12:00:00Z"
}
```

`filters` has the same shape as `GET /events` query parameters — an empty
object `{}` matches every event. `enabled` defaults to `true`.

#### `GET /subscriptions`

List all subscriptions.

```sh
curl -s localhost:8080/subscriptions
```

#### `GET /subscriptions/{id}`

Fetch a single subscription by ID. `404` if unknown.

```sh
curl -s localhost:8080/subscriptions/1
```

#### `PUT /subscriptions/{id}`

Update a subscription. Only fields present in the body are changed; omit a
field to leave it unchanged.

```sh
curl -s -X PUT localhost:8080/subscriptions/1 \
  -H "Content-Type: application/json" \
  -d '{"enabled": false}'
```

#### `DELETE /subscriptions/{id}`

Delete a subscription and its delivery history. `204 No Content` on success.

```sh
curl -s -X DELETE localhost:8080/subscriptions/1
```

#### `GET /subscriptions/{id}/deliveries`

List delivery attempts for a subscription, newest first. Optional `?limit=`
(default 50, max configurable via `API_MAX_LIMIT`, default 500).

```sh
curl -s localhost:8080/subscriptions/1/deliveries?limit=10
```

```json
[
  {
    "id": 42,
    "subscription_id": 1,
    "event_id": "0001099511627776-0000000001",
    "status": "success",
    "response_code": 200,
    "duration_ms": 87,
    "created_at": "2026-07-24T12:01:00Z"
  },
  {
    "id": 41,
    "subscription_id": 1,
    "event_id": "0001099511627776-0000000000",
    "status": "failed",
    "response_code": 500,
    "duration_ms": 1024,
    "error": "HTTP 500",
    "created_at": "2026-07-24T12:00:55Z"
  }
]
```

#### Webhook payload

When an ingested event matches a subscription's filters, SoroTrail POSTs the
event to the subscription's URL with this body:

```json
{
  "event": {
    "id": "0001099511627776-0000000001",
    "contract_id": "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
    "ledger": 256000,
    "type": "contract",
    "tx_hash": "9f5c...",
    "tx_index": 1,
    "op_index": 0,
    "in_successful_call": true,
    "topics": [{"symbol":"transfer"},{"address":"G..."},{"address":"G..."}],
    "value": {"i128":"10000000"},
    "created_at": "2026-07-24T12:00:00Z"
  }
}
```

Every request includes an `X-SoroTrail-Signature` header holding the
hex-encoded HMAC-SHA256 digest of the request body, keyed with the
subscription's secret. Subscribers **must verify** this signature to
confirm the payload came from SoroTrail and has not been tampered with.

When the event matches the SEP-41 token standard, the payload also
includes the `sep41_event` envelope described under `GET /events` —
subscribers can rely on `payload.event.sep41_event` (inside the existing
`event` field of the posted JSON) to identify the transfer / mint /
burn / clawback / approve semantics without re-implementing SEP-41
themselves. The signature is computed over the full body including the
`sep41_event` field, so subscribers who add or remove the field would
change the signature and fail verification.

**Verifying signatures — code samples:**

<details>
<summary>Go</summary>

```go
import (
    "crypto/hmac"
    "crypto/sha256"
    "encoding/hex"
    "io"
    "net/http"
)

func verifySignature(r *http.Request, secret string) ([]byte, bool) {
    body, _ := io.ReadAll(r.Body)
    mac := hmac.New(sha256.New, []byte(secret))
    mac.Write(body)
    expected := hex.EncodeToString(mac.Sum(nil))
    if !hmac.Equal([]byte(r.Header.Get("X-SoroTrail-Signature")), []byte(expected)) {
        return nil, false
    }
    return body, true
}
```

</details>

<details>
<summary>Python</summary>

```python
import hmac
import hashlib

def verify_signature(request_body: bytes, signature_header: str, secret: str) -> bool:
    expected = hmac.new(secret.encode(), request_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)

# Example Flask endpoint:
# @app.route("/webhook", methods=["POST"])
# def webhook():
#     body = request.get_data()
#     if not verify_signature(body, request.headers.get("X-SoroTrail-Signature", ""), SECRET):
#         return "bad signature", 401
#     payload = json.loads(body)
#     # process payload["event"]
```

</details>

<details>
<summary>JavaScript (Node.js)</summary>

```js
const crypto = require('crypto');

function verifySignature(body, signatureHeader, secret) {
  const expected = crypto.createHmac('sha256', secret).update(body).digest('hex');
  return crypto.timingSafeEqual(Buffer.from(expected), Buffer.from(signatureHeader));
}

// Example Express endpoint:
// app.post('/webhook', express.raw({ type: 'application/json' }), (req, res) => {
//   const sig = req.headers['x-sorotrail-signature'] || '';
//   if (!verifySignature(req.body, sig, SECRET)) return res.status(401).end();
//   const { event } = JSON.parse(req.body);
//   // process event
// });
</details><details> <summary>TypeScript (Bun / Deno)</summary>
TypeScript

```

</details>

<details>
<summary>TypeScript (Bun / Deno)</summary>

```ts
async function verifySignature(req: Request, secret: string): Promise<boolean> {
  const body = await req.arrayBuffer();
  const key = await crypto.subtle.importKey('raw', new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const expected = await crypto.subtle.sign('HMAC', key, body);
  const expectedHex = Array.from(new Uint8Array(expected))
    .map(b => b.toString(16).padStart(2, '0')).join('');
  const sigHeader = req.headers.get('X-SoroTrail-Signature') || '';
  return crypto.subtle.timingSafeEqual(
    new TextEncoder().encode(expectedHex),
    new TextEncoder().encode(sigHeader)
  );
}
</details>
Delivery semantics
Delivery is at-least-once: a subscriber may receive the same event more
than once. Deduplicate by event id.
Failed deliveries are retried up to 5 times with exponential backoff
(1s → 2s → 4s → 8s → 16s).
After 5 consecutive failures the subscription is auto-disabled. A
successful delivery resets the failure counter to 0.
Delivery attempts are recorded in delivery_attempts and queryable via
GET /subscriptions/{id}/deliveries.
Subscribers should return a 2xx status code to acknowledge receipt.
Non-2xx responses are treated as failures and retried.
GET /stats
Shell
```

</details>

#### Delivery semantics

- Delivery is **at-least-once**: a subscriber may receive the same event more
  than once. Deduplicate by event `id`.
- Failed deliveries are retried up to **5 times** with exponential backoff
  (1s → 2s → 4s → 8s → 16s).
- After **5 consecutive failures** the subscription is **auto-disabled**. A
  successful delivery resets the failure counter to 0.
- Delivery attempts are recorded in `delivery_attempts` and queryable via
  `GET /subscriptions/{id}/deliveries`.
- Subscribers should return a **2xx status code** to acknowledge receipt.
  Non-2xx responses are treated as failures and retried.

### `GET /stats`

curl -s localhost:8080/stats
JSON

```json
{"total_events":18234,"last_ingested_ledger":260123,"verified_through_ledger":258900,"oldest_stored_ledger":242001,"chain_head_ledger":260130,"ingest_lag_ledgers":7,"contract_count":57,"watched_contracts":0,"auditor":{"passes_run":87,"ledgers_checked":1200,"findings_opened":2,"findings_repaired":1,"findings_unverifiable":0,"findings_unrecoverable":1,"rpc_requests":340},"decode":{"decodes":4210,"decode_failures":12}}
```

`oldest_stored_ledger` is the lowest ledger currently present in the
store. `chain_head_ledger` is read from Stellar RPC `getHealth`, and
`ingest_lag_ledgers` is `chain_head_ledger - last_ingested_ledger`. If
the RPC is temporarily unreachable, `/stats` still returns HTTP 200 with
the stored fields populated and the RPC-derived freshness fields
(`chain_head_ledger`, `ingest_lag_ledgers`) set to `null`.

The `decode` block (present only when a spec enricher is wired) counts
spec-enrichment decode attempts and failures, so the decode failure rate
(`decode_failures` / `decodes`) is observable without parsing logs.

`verified_through_ledger` is the inclusive highest ledger whose stored
events have been proven to match a fresh RPC fetch by the auditor. When
AUDIT_ENABLED=false it stays at 0. See the Data integrity section
below for the contract the field implies.

`ingester.effective_poll_interval_ms` is the ingester's current adaptive
poll interval (see [Adaptive polling](#ingestion-behavior-additions)),
in milliseconds. With `POLL_INTERVAL_MIN`/`POLL_INTERVAL_MAX` unset it
always equals `POLL_INTERVAL`.

### `GET /metrics`

Serves `http_request_duration_seconds`, a Prometheus histogram of HTTP
request latency labeled by `route` (the matched chi route pattern, e.g.
`/events/{id}` — never the raw path, so path parameters don't blow up
cardinality), `method`, and `status` — plus the `sorotrail_*` pipeline
and RPC metrics (see the [Metrics](#metrics) section).

```sh
curl -s localhost:8080/metrics | grep http_request_duration_seconds
curl -s localhost:8080/metrics | grep sorotrail_rpc_
```

Exempt from the rate limiter for the same reason `/health` is: a
Prometheus scraper polling this endpoint on its own schedule shouldn't be
throttled like a regular client.

### `GET /events/ws` (WebSocket live stream)

Pushes ingested events to the client over a single WebSocket connection
as soon as they are written to the store. There is no replay — the
stream starts at "now", and the client only sees events the indexer
ingests after it connects. See [Live Subscriptions](docs/subscriptions.md)
for delivery guarantees, reconnection guidance, and the catch-up pattern.

Query parameters share the same EventFilter shape as GET /events
(contract_id, type, topic, from_ledger, to_ledger,
from_time, to_time), so any filter that works against the query
Query parameters share the same `EventFilter` shape as `GET /events`
(`contract_id`, `type`, `topic`, `from_ledger`, `to_ledger`,
`from_time`, `to_time`), so any filter that works against the query
API works against the stream.

Frame format:

One store.Event per WebSocket text frame, JSON-encoded.
Server-to-client only — clients do not send messages; the nhooyr.io/websocket
library handles ping/pong internally.
The server pings every 30s so proxies don't idle the connection.
Behavior:

Slow-consumer eviction: each subscriber gets a bounded channel
buffer (broadcast.DefaultBufferSize = 64). A subscriber whose
channel fills is evicted silently: its Events() channel is closed,
the handler returns, and the WebSocket is closed from the server side.
This protects the indexer from one stuck client back-pressuring the
broadcaster.
Broadcaster unwired: returns 501 Not Implemented (only happens
if the binary was built without the broadcaster wired).
Bad filter: returns 400 Bad Request before the WebSocket
upgrade, with the standard {"error": "..."} JSON body.
Example with websocat:

Shell

websocat 'ws://localhost:8080/events/ws?contract_id=CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC&topic=mint'
{"id":"…","contract_id":"…","topics":["mint"], …}
{"id":"…","contract_id":"…","topics":["mint"], …}
Data integrity
- One `store.Event` per WebSocket text frame, JSON-encoded.
- Server-to-client only — clients do not send messages; the `nhooyr.io/websocket`
  library handles ping/pong internally.
- The server pings every 30s so proxies don't idle the connection.

Behavior:

- **Slow-consumer eviction**: each subscriber gets a bounded channel
  buffer (`broadcast.DefaultBufferSize` = 64). A subscriber whose
  channel fills is evicted silently: its `Events()` channel is closed,
  the handler returns, and the WebSocket is closed from the server side.
  This protects the indexer from one stuck client back-pressuring the
  broadcaster.
- **Broadcaster unwired**: returns `501 Not Implemented` (only happens
  if the binary was built without the broadcaster wired).
- **Bad filter**: returns `400 Bad Request` before the WebSocket
  upgrade, with the standard `{"error": "..."}` JSON body.

Example with [`websocat`](https://github.com/vi/websocat):

```sh
websocat 'ws://localhost:8080/events/ws?contract_id=CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC&topic=mint'
{"id":"…","contract_id":"…","topics":["mint"], …}
{"id":"…","contract_id":"…","topics":["mint"], …}
```

## Data integrity

A background auditor walks recently-ingested ledger ranges (behind the
ingest frontier, inside the RPC's retention window) and re-fetches each
range with the same filter configuration the ingester uses, comparing
the stored event counts and IDs against the fresh response. Mismatches
are logged, recorded in the audit_findings table, and auto-repaired
by re-ingesting the affected range with ReplaceEventsInRange (which
deletes orphans and updates same-ID rows so topic/value drift on the
RPC side is corrected).

Each pass advances an audit-only verified_through_ledger high-water
mark past the clean prefix of the audited range; that field, exposed via
GET /stats, is the strongest trust signal SoroTrail can offer: it
names the highest ledger whose stored events have been verified against
the RPC, not merely ingested.

Audit behaviour:

Filter parity: the auditor uses the ingester's exact filter batch
(see Ingester.BuildFilterBatches), so events the RPC has for
contracts you're not watching are intentionally not checked and never
produce false findings.
Idempotency: re-running the auditor over a clean range is a no-op;
crashes mid-repair leave the finding open so the next pass can retry.
Budget: the auditor shares the request-rate budget with the
ingester via rpc.Budget; AUDIT_BUDGET_SHARE (default 10%) caps
the audit pool while the ingest pool gets the remainder.
Lag pause: if ingest hasn't moved at least AUDIT_LAG_THRESHOLD
ledgers past verified_through_ledger, the auditor sleeps until it
does — it never races ingestion.
Retention edges: when a finding's range ages out of the RPC's
retention window during repair, the auditor moves the finding to
status='unverifiable' instead of crashing or false-alarming.
Self-disagreement: if the RPC keeps returning different events
for the same range across repair iterations, the auditor stops after
AUDIT_MAX_REPAIR_ATTEMPTS attempts and keeps the finding visible
with status='unrecoverable' — operators see it via /stats.
Set AUDIT_ENABLED=false (the default) to disable the auditor entirely;
the binary's behavior is identical to a pre-audit build.

## API key authentication

Optional and off by default. Set `API_KEY_AUTH_ENABLED=true` to require a
valid API key on the write, streaming, subscription-management, and
key-management routes:

- Webhook subscriptions: `POST /subscriptions`, `PUT /subscriptions/{id}`,
  `DELETE /subscriptions/{id}`, and the read routes (`GET /subscriptions`,
  `GET /subscriptions/{id}`, `GET /subscriptions/{id}/deliveries`).
  Subscriptions carry the HMAC signing secrets subscribers use to verify
  webhook payloads, so the whole subtree is protected — an unauthenticated
  read would leak them.
- Streaming: `GET /events/ws` (the WebSocket live stream).
- Key management: `POST /apikeys`, `GET /apikeys`, `DELETE /apikeys/{id}`.
  Key management is always authenticated, so an open create endpoint can't
  be used to mint keys and walk around auth.

Read-only query endpoints (`GET /events`, `GET /events/{id}`,
`GET /contracts/{id}/events`, `GET /stats`, `GET /health`) stay public.

Keys look like `sorotrail_<prefix>_<secret>` and are presented via either
the `Authorization: Bearer <key>` header or the `X-API-Key: <key>` header.
Only a bcrypt hash of the secret is stored in Postgres — the full key is
displayed exactly once at creation and cannot be recovered later. See
[API Key Lifecycle and Scopes](docs/api-keys.md) for full documentation on
bootstrap keys, scopes, rotation procedures, and backend constraints.

### Managing keys

Via the CLI (no auth needed — it talks to the database directly, so it is
the bootstrap path for the first key):

```sh
sorotrail apikey create --name "deploy"   # prints the full key exactly once
sorotrail apikey list                      # id, name, prefix, status
sorotrail apikey revoke 3                  # immediate; cannot be undone
```

Or via the API (requires an already-valid key):

```sh
# Issue a key (the response includes the full key, shown exactly once):
curl -s -X POST localhost:8080/apikeys \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"name":"ci"}'

# List keys (prefixes only — never hashes or full keys):
curl -s localhost:8080/apikeys -H "Authorization: Bearer $KEY"

# Revoke a key (204 No Content):
curl -s -X DELETE localhost:8080/apikeys/3 -H "Authorization: Bearer $KEY"
```

Revocation is immediate: key lookups only ever return non-revoked rows, so
a revoked key is rejected on the very next request.

With auth on, write requests carry the key:

```sh
curl -s -X POST localhost:8080/subscriptions \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/webhook","secret":"whsec_...","filters":{}}'
```

Requests without a valid key are rejected with `401` and
`{"error":"missing or invalid API key"}`.
## Retention / pruning

SoroTrail exists because the RPC drops history, but “keep everything
forever” is not viable for everyone indexing busy contracts. The optional
pruner bounds on-disk growth without requiring an external cron job.

Configure **one or both** policies and the pruner runs in its own
goroutine on the same lifecycle as the ingester:

- `RETENTION_MAX_AGE` — delete events whose `created_at` is older than the
  duration (e.g. `RETENTION_MAX_AGE=2160h` keeps ~90 days).
- `RETENTION_MIN_LEDGER` — delete events **strictly below** this ledger.
  Events at exactly `RETENTION_MIN_LEDGER` are kept. The SQL is
  `ledger < bound`.

If neither is set the pruner is a no-op goroutine that returns without
deleting anything — matching the pre-pruner behaviour. Tuning knobs:

| Variable | Default | Effect |
| --- | --- | --- |
| `RETENTION_BATCH_SIZE` | `5000` | Rows per `DELETE` statement; smaller = less lock pressure, slower. |
| `RETENTION_PAUSE` | `100ms` | Sleep between DELETE batches so ingestion stays responsive. |
| `RETENTION_INTERVAL` | `1h` | Sleep after a sweep that found nothing to delete. |

**Safety guard.** The pruner never deletes an event whose ledger is at or
above the last ingested ledger. `RETENTION_MIN_LEDGER` is therefore an
**upper bound** on the cutoff whenever it is lower than the last ingested
ledger, so a misconfiguration above the chain head (e.g. setting
`RETENTION_MIN_LEDGER=200` when only ledger 100 has been ingested) is a
no-op rather than a destructive mistake. Pruning runs in batches of
`RETENTION_BATCH_SIZE` with a `RETENTION_PAUSE` between batches; rows are
not selected in any particular order — the safety guarantee is the
`ledger < last_ingested_ledger` predicate inside `DELETE FROM events`,
not the scan order, so the ingester is never starved for IO.

**Metrics.** `GET /stats` adds a `pruner` object when retention is
configured:

```json
{
  "total_events": 12345,
  "last_ingested_ledger": 260123,
  "..."": "...",
  "pruner": { "runs_completed": 7, "total_rows_purged": 1804321 }
}
```

`runs_completed` is the number of full sweeps; `total_rows_purged` is the
cumulative rows deleted since the process started.

**Lifecycle.** The pruner is a single background goroutine started from
`cmd/sorotrail/main.go` alongside the ingester (and, when enabled, the
auditor). On `SIGINT` / `SIGTERM` every goroutine drains through a shared
error channel and the pruner exits the same way as the others — a
context-cancelled return is not an error.

**Dependent tables.** When the SEP-41 `token_events` table lands, it will
be defined with a foreign key to `events(id)` and `ON DELETE CASCADE`. The
pruner therefore deletes only from `events` and lets Postgres cascade the
dependent rows; today's single-table DELETE is correct because no such
table exists yet, and the contract is “derived tables ride along”.

### Bulk event deletion

The pruner is the routine path. For a one-off correction there is also an
admin-only `DELETE /events?before_ledger=<ledger>` endpoint. It deletes
every stored event with `ledger < before_ledger` in one unbatched
statement, across every network, with no archive step and no
`last_ingested_ledger` guard. It is not reversible; unlike the pruner it
does not respect retention configuration, and it can race the auditor
(which may re-ingest the range while the RPC still has it).

| Method | Path | Authentication | Description |
| --- | --- | --- | --- |
| `DELETE` | `/events` | `X-API-Key: $API_KEY` | Deletes all events with `ledger < before_ledger` across all networks. Returns `{"deleted": N}`. |

Use the [bulk event deletion runbook](docs/runbook.md#bulk-event-deletion-delete-events)
before calling it: it covers the required export, the RPC retention check,
archive coverage, auditor and backfill interaction, and post-delete
verification.

## Contract metadata enrichment

SoroTrail runs a background worker that enriches contracts with
human-readable token metadata (name, symbol, decimals) by calling the
SEP-41 token interface via RPC simulation.

**How it works:**

1. The worker periodically scans the events table for contracts that don't
   yet have cached metadata (or whose cached metadata has exceeded the
   TTL).
2. For each candidate, it simulates calling `name()`, `symbol()`, and
   `decimals()` on the contract via the RPC's `simulateTransaction`
   endpoint.
3. Results are stored in the `contract_meta` table with a `fetched_at`
   timestamp.
4. Contracts that don't implement the SEP-41 token interface (the
   simulation traps or returns an error) are negatively cached so they're
   never re-probed.
5. Metadata surfaces in `/contracts` and `/contracts/{id}/stats` responses;
   fields are `null` when unknown.

**Design principles:**

- **Never blocks ingestion** — the enrichment worker runs on its own
  goroutine with its own poll interval.
- **Rate-limited** — simulation calls go through the same RPC client with
  the same ~10 req/s limiter, so enrichment doesn't overwhelm the endpoint.
- **Failures are data, not errors** — failed RPC calls are logged at debug
  level and the contract is retried on the next pass.
- **Negative caching is permanent** — non-token contracts are cached with
  `is_token=false` and never re-fetched, so contracts that emit events but
  aren't tokens don't cause wasteful RPC calls.
- **TTL-based refresh** — token metadata is re-fetched after
  `CONTRACT_META_TTL` (default 24h) so name/symbol changes (e.g. a token
  upgrade) are eventually picked up.
- **Postgres-only** — the contract metadata table is Postgres-only. On a
  ClickHouse backend the whole contract-metadata surface refuses with
  `ErrUnsupported`, so the worker stands down instead of reporting success
  while storing nothing, and the API answers 501 on the endpoints that need
  it. See [ClickHouse backend support](docs/clickhouse.md).

Disable enrichment entirely with `CONTRACT_META_ENABLED=false`.

## Caching

Stored events are immutable — a row written by ingest is never rewritten
in normal operation — so the API serves two distinct cache policies:

- **`GET /events/{id}`** carries a strong `ETag` equal to the event ID
  and `Cache-Control: public, max-age=31536000, immutable`. Clients
  and CDNs can cache the response for a year without revalidating.
  Conditional requests with a matching `If-None-Match` return
  `304 Not Modified` without re-serializing the row.
- **List endpoints** (`/events`, `/contracts/{id}/events`) split on a
  moving ingest frontier: a page whose upper bound (`to_ledger`) sits
  entirely below the last-ingested ledger cannot gain new rows, so the
  response is declared immutable with a strong ETag derived from the
  filter — every filter parameter that narrows the result set, so two
  different queries can never share a validator. Pages that are
  open-ended (`to_ledger` unset) or have bounds
  at/above the frontier are still growing, so they get
  `Cache-Control: no-cache` — a deliberate "when in doubt, don't
  cache" choice rather than a guess with a short max-age.
- **`GET /health`**, **`GET /livez`**, **`GET /readyz`** and **`GET /stats`**
  are always `Cache-Control: no-store` so monitoring tooling, dashboards,
  and alerting see real state rather than a stale replica.

All cacheable responses set `Vary: Accept-Encoding` so a future
compression middleware (#25) can serve distinct encoded variants
without reconciling caches that warmed on a non-encoded version.

Retention/pruning (#8)
Immutability is conditional on the row existing. When pruning deletes an
event that was previously cached by a client or CDN, that cache will
hold a stale copy until its max-age expires — clients can hit the
fresh 404 immediately by sending their If-None-Match validator, at
which point SoroTrail's EventExists probe correctly returns the
not-found status. We accept this self-healing delay rather than
arbitrarily shortening the immutable max-age, because for un-deleted
rows the long `max-age` is the whole point of the cache.

### Auth'd deployments

API key authentication ([above](#api-key-authentication)) protects writes
and subscriptions, but read endpoints stay public. When a deployment puts
a per-user auth layer in front of the API, caching must "never leak across
keys": the `CACHE_PRIVATE` config flag flips every cacheable response from
`Cache-Control: public` to `Cache-Control: private` (with the same
`max-age` and `immutable` preset), so the same build can serve shared
caches in one deployment and per-user scenarios in another. Set
`CACHE_PRIVATE=true` in any deployment that serves per-user data behind an
auth layer.
Caching must never leak across keys. The `CACHE_PRIVATE` flag flips every
cacheable response from `Cache-Control: public` to `Cache-Control: private`
(same `max-age` and `immutable` preset), so the same build can serve shared
caches in one deployment and per-user scenarios in another. Set
`CACHE_PRIVATE=true` whenever an auth layer sits in front of the API.

Under `MULTI_TENANT=true` this is not left to configuration. Responses are
forced to `private`, `Vary` gains `Authorization` and `X-API-Key`, and the
`ETag` incorporates a digest of the caller's scope — so two tenants issuing
identical requests cannot share a cache entry, and a conditional request
carrying another tenant's validator cannot be answered `304`. The last of
those matters most: it is the only one of the three that does not need a CDN
to misbehave. See [Caching](docs/multi-tenancy.md#caching).

Development
Shell

make build        # compile to bin/sorotrail
make test         # unit tests (Postgres tests skip without a database)
make test-db      # full suite incl. Postgres integration tests
make lint         # golangci-lint
make migrate-up   # apply migrations manually (needs the migrate CLI)
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for architecture notes and extension
points, and [docs/architecture.md](docs/architecture.md) for a full
architecture document describing the system's components, data flow, and
design decisions.

## Roadmap / future work
See [docs/architecture.md](docs/architecture.md) for the full system architecture
diagram and component descriptions. [CONTRIBUTING.md](CONTRIBUTING.md) covers extension
points and development conventions.

Roadmap / future work
Deliberately out of scope for the MVP, with seams left for contributors:

- Per-standard event decoders (e.g. SEP-41 token transfers) on top of
  `decode.Decoder`.
- Per-contract cursors (mesh-point for the parallel sweep redesign:
  the scheduler is now parallel but still shares one cursor per
  window).
- GraphQL / websocket subscriptions.
- Metrics (Prometheus) and tracing.
- Alternative storage backends behind `store.Store`.

## API documentation UI

The OpenAPI 3.1 specification lives at [`api/openapi.yaml`](api/openapi.yaml) and
is browsable through a self-hosted Swagger UI at `/docs` when the server is
running:

```
http://localhost:8080/docs/
```

No external CDN is required — all assets (HTML, CSS, JS) are compiled into the
binary via Go's `//go:embed` mechanism.

### Editing the spec

`api/openapi.yaml` is the source of truth. `internal/api/openapi.json` is the
copy the binary embeds and serves at `/openapi.json`, and it is generated
rather than hand-edited:

```sh
make spec
```

Editing the YAML without regenerating leaves the served spec behind, so
`TestSpecCopiesAreIdentical` renders the YAML and compares bytes against the
committed JSON.

### Route-drift validation

A dedicated test ensures the router and the OpenAPI spec stay in sync:

```sh
go test ./pkg/docs/ -run TestNoRouteDrift -v
```

The test reads `api/openapi.yaml`, walks the live chi router tree, and fails
with `t.Fatalf` if the two diverge in either direction. Run it as part of CI
to catch endpoint/spec drift before it reaches production.

### Error-response validation

Documenting a status the handlers never return is as misleading as omitting
one they do, so the spec's failure responses are checked against the running
router rather than reviewed by eye:

```sh
go test ./internal/api/ -run TestDocumentedErrorsMatchTheHandlers -v
```

Each case drives a real request through the real router until it produces a
400, 401, 403, 404, 409, 429, 500, 501 or 503, then requires the spec to
document that status on that route. Companion tests check the 429 documents
its `Retry-After` header, the authentication failures name the scheme a
caller has to satisfy, and every error body reaches the one shared
`ErrorResponse` envelope through a `$ref` instead of restating it per path.

### Parameter validation

A parameter documented with the wrong bound is worse than one documented with
no bound at all: a generated client refuses a legal request before it is ever
sent. The declared constraints are therefore checked against the running
handlers rather than reviewed by eye:

```sh
go test ./internal/api/ -run TestDeclaredBoundsMatchTheHandlers -v
```

The test reads each parameter's `minimum`, `maximum`, `maxLength` and `enum`
out of the shipped spec and drives the real router at those edges, requiring
the handler to accept the boundary value and reject the one immediately
outside it. Companion tests check that each enum is exactly the set the
parsing code allows, that required parameters really are refused when absent,
and that no parameter is documented which the handler discards.

## Monitoring

SoroTrail emits OpenTelemetry traces over OTLP, so any OTLP-compatible
backend can collect them. This section is the end-to-end guide to viewing
traces **locally** with Jaeger; Prometheus metrics for the ingestion
pipeline are documented separately under
[Operational Monitoring](#operational-monitoring).

Tracing is opt-in: unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set, the
exporter is a no-op and spans are discarded in-process at zero overhead,
so shipping the default build costs nothing.

### Run Jaeger locally with Docker Compose

The simplest way to view traces is the Jaeger all-in-one image, which
bundles a collector, a storage backend, and the UI into one container and
enables an OTLP HTTP receiver out of the box. Run it with Docker Compose (a
standalone snippet you can paste anywhere, not tied to SoroTrail's stack):

```yaml
services:
  jaeger:
    image: jaegertracing/all-in-one:1.76.0
    ports:
      - "16686:16686" # Jaeger UI
      - "4318:4318" # OTLP over HTTP
    environment:
      COLLECTOR_OTLP_ENABLED: "true"
```

SoroTrail's own [`docker-compose.yml`](docker-compose.yml) also ships this
exact service behind the `jaeger` profile, and forwards
`OTEL_EXPORTER_OTLP_ENDPOINT` from the shell into the container. So if
you're already using the repo's Compose stack, run:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile jaeger up
```

This starts Jaeger and the full stack together on one Compose network,
where the indexer reaches the collector by its service name (`jaeger`, not
`localhost`). The UI is then available at http://localhost:16686.

### Point SoroTrail at the collector

Jaeger's OTLP HTTP receiver listens on port `4318`. The exact value of
`OTEL_EXPORTER_OTLP_ENDPOINT` depends on where SoroTrail runs relative to
the collector:

```sh
# Bare-metal SoroTrail, dockerized Jaeger
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318

# SoroTrail + Jaeger on the same Compose network
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318
```

Inside a container, `localhost` refers to the container itself, so only
reach the collector by `localhost` when both run on the host (or map the
port through).

Then open the Jaeger UI, pick the `sorotrail` service, and search for
traces by operation; spans cover the RPC calls, ingestion sweeps, and HTTP
API requests that carry OpenTelemetry context.

### Notes

- Only the OTLP “traces” signal is configured. `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`
  is honored as an alternate way to set just the traces endpoint, and
  `OTEL_TRACES_SAMPLER` controls sampling (default: always sample).
- Service metadata (name and version) is attached to every exported span
  under `service.name=sorotrail`, so you can filter the UI to SoroTrail's
  spans even when other services share the same collector.

## Operational Monitoring

SoroTrail exports Prometheus metrics at `GET /metrics` that cover the
entire ingestion pipeline, RPC health, database latency, and webhook
delivery. This section documents the key metrics and provides pre-built
Grafana dashboards and Prometheus alerting rules so operators don't have
to reinvent the same panels.

### Available metrics

| Metric | Type | Description |
|---|---|---|
| `sorotrail_events_ingested_total` | Counter | Total events persisted (including idempotent upserts). |
| `sorotrail_ingest_errors_total` | Counter | Terminal ingestion pass failures (RPC, decode, DB). |
| `sorotrail_rpc_call_duration_seconds` | Histogram | RPC call latency (HTTP round trip + parse). |
| `sorotrail_db_write_duration_seconds` | Histogram | Database write latency (upsert, replace-in-range). |
| `sorotrail_db_query_duration_seconds` | HistogramVec | Store operation latency, labelled by `operation` (Store method name). |
| `sorotrail_db_operations_total` | CounterVec | Store operations, labelled by `operation` and `outcome` (`success` \| `error` \| `cancelled`). |
| `sorotrail_ingestion_lag_ledgers` | Gauge | Ledgers behind the chain head. |
| `sorotrail_event_batch_writes_total` | Counter | UpsertEvents calls issued by the ingester. |
| `sorotrail_event_batch_size` | Gauge | Current adaptive batch size per write. |
| `sorotrail_event_backpressure_total` | Counter | Throttle sleeps between batch writes. |
| `sorotrail_event_backpressure_seconds_total` | Counter | Cumulative seconds spent under backpressure. |
| `http_request_duration_seconds` | HistogramVec | HTTP request duration, labelled by `route`, `method`, `status`. |

### Grafana dashboard

A pre-built Grafana dashboard is provided at
[`deploy/grafana/sorotrail-dashboard.json`](deploy/grafana/sorotrail-dashboard.json).
It contains four rows:

1. **Ingestion** — lag gauge, lag trend, events/sec, errors/sec.
2. **RPC & Network** — RPC latency percentiles, RPC calls/sec.
3. **Store / Database** — DB write latency percentiles, query latency by operation.
4. **Backpressure & Batch Health** — batch size, batch writes/sec, backpressure rate, backpressure duration.

#### Import via UI

1. Open Grafana → **Dashboards → Import**.
2. Click **Upload JSON file** and select `deploy/grafana/sorotrail-dashboard.json`.
3. Select your Prometheus datasource when prompted.
4. Click **Import**.

#### Import via provisioning

Add to your Grafana provisioning config:

```yaml
apiVersion: 1
providers:
  - name: SoroTrail
    orgId: 1
    folder: SoroTrail
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /var/lib/grafana/dashboards/sorotrail
      foldersFromFilesStructure: false
```

Copy `deploy/grafana/sorotrail-dashboard.json` to the provisioning path.

### Prometheus alerting rules

Pre-built recording and alerting rules are at
[`deploy/prometheus/sorotrail-rules.yml`](deploy/prometheus/sorotrail-rules.yml).
They cover six alerts across the four operational concerns:

| Alert | Metric | Threshold | Duration | Severity |
|---|---|---|---|---|
| `IngestionLagHigh` | `sorotrail_ingestion_lag_ledgers` | > 200 | 5m | warning |
| `IngestionErrorsBurst` | `rate(sorotrail_ingest_errors_total[5m])` | > 0 | 10m | warning |
| `RPCP99LatencyHigh` | P99 RPC call duration | > 5 s | 10m | warning |
| `StoreWriteLatencyHigh` | P99 DB write duration | > 10 s | 10m | warning |
| `BackpressureActive` | `rate(sorotrail_event_backpressure_total[5m])` | > 0 | 15m | warning |
| `EventBatchSizeCritical` | `sorotrail_event_batch_size` | < 10 | 10m | critical |

Each alert includes a `runbook_url` annotation pointing to this section
and a detailed `description` explaining what it means and what to check.
Thresholds are justified in the rules file comments.

#### Loading rules into Prometheus

Add to your `prometheus.yml`:

```yaml
rule_files:
  - "deploy/prometheus/sorotrail-rules.yml"
```

Then reload Prometheus (`kill -HUP <pid>` or `POST /-/reload` if enabled).

#### Verifying rules load

```sh
promtool check rules deploy/prometheus/sorotrail-rules.yml
```

### Key environment variables affecting alerts

| Variable | Default | Alert it affects | Why |
|---|---|---|---|
| `LAG_WARN_LEDGERS` | `100` | `IngestionLagHigh` | The log-level alarm; the Prometheus alert uses 200 for a wider safety margin. |
| `RPC_RATE_LIMIT` | `10` | `RPCP99LatencyHigh` | Lower values may cause HTTP 429s that look like latency. |
| `RPC_MAX_ATTEMPTS` | `3` | `IngestionErrorsBurst` | More retries mask transient errors but delay the alert. |
| `POLL_INTERVAL` | `5s` | `RPCP99LatencyHigh` | The 5 s P99 threshold is derived from this default. |
| `WATCHED_CONTRACTS` | empty | `IngestionLagHigh`, `RPCP99LatencyHigh` | More contracts = more RPC calls = higher latency risk. |

## License

[Apache-2.0](LICENSE)

token bucket before its quota is examined. Token buckets remain per-process to smooth bursts, but request quotas are stored in Postgres and enforced atomically across all replicas.

## Quota Semantics Across Replicas

Request quotas (`HOURLY_QUOTA` and `DAILY_QUOTA`) are enforced atomically across all replicas using Postgres-backed shared quota storage to ensure strict cost and contractual limits. Token buckets remain per-process to smooth request bursts. When using SQLite, quotas remain per-process (single-node by definition). If the shared store is unreachable, enforcement falls back according to the configured `QUOTA_FAIL_MODE` (open or closed), which is logged appropriately.

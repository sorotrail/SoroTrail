// Package store persists contract events and ingestion state in Postgres.
//
// The primary abstraction is the [Store] interface: the ingester, auditor,
// and API layer depend on it rather than on Postgres directly, so
// alternative backends can be contributed by implementing the interface.
//
// Sentinel errors:
//   - [ErrNotFound] – returned by lookups that match no rows ([Store.GetEvent],
//     [Store.GetIngestionState], [Store.GetAuditState], [Store.ListOpenFindingsByRange]).
//   - [ErrReplayLocked] – returned when another replay holds the advisory lock.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sorotrail/sorotrail/internal/sep41"
)

// DefaultQueryLimit is the default number of events returned when ?limit=
// is omitted. It matches the value used in QueryEvents when Limit is <= 0.
const DefaultQueryLimit = 50

// MaxQueryLimit is the store-level clamp on page size: every query caps
// limit at this value before hitting the database. The API layer enforces
// its own configurable ceiling first — maxLimit in internal/api/server.go,
// driven by API_MAX_LIMIT, default 500 — so this only bites when the API
// allows more than 500 (API_MAX_LIMIT > MaxQueryLimit): the API then
// accepts a limit the store silently clamps, and the caller gets a short
// page with no error. Keep API_MAX_LIMIT <= MaxQueryLimit.
const MaxQueryLimit = 500

// Event is a Soroban contract event as persisted by SoroTrail.
//
// Fields are populated by the ingester from Stellar RPC getEvents responses
// and stored durably in Postgres. The ingester upserts events by [Event.ID],
// so re-scans and restarts never produce duplicates.
//
// The raw XDR fields ([Event.RawTopicXDR], [Event.RawValueXDR]) preserve
// the RPC's base64-encoded XDR so that an improved decoder can re-derive
// [Event.Topics] and [Event.Value] later without an RPC round-trip (see
// internal/replay). They are excluded from the JSON API representation.
type Event struct {
	ID               string          `json:"id"`
	ContractID       string          `json:"contract_id"`
	Ledger           int64           `json:"ledger"`
	Type             string          `json:"type"`
	TxHash           string          `json:"tx_hash"`
	TxIndex          int32           `json:"tx_index"`
	OpIndex          int32           `json:"op_index"`
	InSuccessfulCall bool            `json:"in_successful_call"`
	Topics           json.RawMessage `json:"topics"`
	Value            json.RawMessage `json:"value"`
	CreatedAt        time.Time       `json:"created_at"`
	Network          string          `json:"network"`

	// RawTopicXDR and RawValueXDR keep the base64 XDR the RPC delivered, so
	// an improved decoder can re-derive Topics/Value later without the RPC
	// (see internal/replay). Both are empty when the RPC returned
	// already-decoded JSON, or for rows ingested before raw XDR was stored.
	// They are not part of the API representation.
	RawTopicXDR []string `json:"-"`
	RawValueXDR string   `json:"-"`

	// SEP41Event carries the SEP-41 normalized envelope when the event's
	// topics and value match the SEP-41 / CAP-46-6 shapes (transfer, mint,
	// burn, clawback, approve). It is computed at render time by
	// internal/sep41 and is nil for non-matching events, so the field is
	// omitted entirely from the JSON.
	SEP41Event *json.RawMessage `json:"sep41_event,omitempty"`
}

// WithSEP41 populates SEP41Event from the SEP-41 normalizer when the
// event matches any of the SEP-41 / CAP-46-6 token event shapes
// (transfer, mint, burn, clawback, approve). Non-matches leave the
// field nil and the JSON output without the slot, which keeps the
// augmentation additive and never destructive.
//
// Both delivery points (API render, webhook signing) call this before
// JSON serialization so the same envelope surfaces in both
// representations.
func (e *Event) WithSEP41() {
	if e == nil {
		return
	}
	// sep41.Normalize returns a json.RawMessage ([]byte) value; nil on no
	// match. We need to take its address so the field's pointer stays
	// nil when nothing matched (omitempty drops the slot in JSON).
	if n := sep41.Normalize(e.Topics, e.Value); n != nil {
		e.SEP41Event = &n
	}
}

// EnrichedEvent wraps an Event with decoded field information derived from
// the contract's spec. The original Event is preserved in full; DecodedEvent
// carries the enriched view when decoding succeeded.
//
// When enrichment fails to decode the event's payload, DecodeError carries a
// human-readable reason so consumers can see *why* an event was not decoded.
// The raw Event is always available alongside it (embedded above), so a
// failed decode returns the original payload plus decode_error rather than
// silently dropping the event.
// EnrichedEvent wraps an Event with decoded field information.
type EnrichedEvent struct {
	Event        `json:",inline"`
	DecodedEvent *DecodedEventResponse `json:"decoded_event,omitempty"`
	Decoded      bool                  `json:"decoded"`
	DecodeError  string                `json:"decode_error,omitempty"`
}

// DecodedEventResponse is the JSON shape returned when an event is successfully
// enriched with spec-driven field names.
type DecodedEventResponse struct {
	Event  string         `json:"event"`
	Fields map[string]any `json:"fields,omitempty"`
}

// DecodedEvent is one event's replayable payload: the raw XDR inputs plus
// the decoded columns currently stored for it. It is used by the replay
// engine (internal/replay) to re-derive Topics and Value from the raw XDR.
type DecodedEvent struct {
	ID             string
	ContractID     string
	Ledger         int64
	Network        string
	RawTopicXDR    []string
	DecoderVersion int32

	// RawValueXDR is the base64-encoded value XDR the RPC delivered.
	// Same semantics as [DecodedEvent.RawTopicXDR].
	RawValueXDR string

	// Topics is the currently-stored decoded topics, as JSON.
	Topics json.RawMessage

	// Value is the currently-stored decoded value, as JSON.
	Value json.RawMessage
}

// HasRawXDR reports whether the event carries enough raw XDR to be replayed.
func (d DecodedEvent) HasRawXDR() bool {
	return len(d.RawTopicXDR) > 0 || d.RawValueXDR != ""
}

// ReplayState is the single persisted progress row for the replay tool.
type ReplayState struct {
	// FromLedger is the inclusive start of the ledger range being replayed.
	FromLedger int64

	// ToLedger is the inclusive end of the ledger range being replayed.
	ToLedger int64

	// LastEventID is the ID of the last event whose rewrite committed.
	// The next batch starts after this ID.
	LastEventID string

	// Processed is the total number of events examined so far.
	Processed int64

	// Changed is the number of events whose decoded columns actually
	// differed from what was stored.
	Changed int64

	// Skipped is the number of events skipped because they lack raw XDR.
	Skipped int64

	// StartedAt records when the current replay run was initialized.
	StartedAt time.Time

	// UpdatedAt records when progress was last persisted.
	UpdatedAt time.Time

	// CompletedAt is non-nil when the run finished its whole range. Nil
	// means the run is still in progress or was interrupted.
	CompletedAt *time.Time

	// DecoderVersion is the decoder version used for the replay run.
	DecoderVersion int32
}

// ContractMeta holds cached token metadata fetched via RPC simulation.
// Fields are nil when unknown — a row with IsToken=false means the contract
// was probed and does not implement the SEP-41 token interface (negative
// cache). A row with IsToken=true and nil fields means the contract IS a
// token but the RPC call hasn't resolved yet (should be rare).
type ContractMeta struct {
	ContractID string    `json:"contract_id"`
	Name       *string   `json:"name"`
	Symbol     *string   `json:"symbol"`
	Decimals   *int      `json:"decimals"`
	IsToken    bool      `json:"is_token"`
	FetchedAt  time.Time `json:"fetched_at"`
}

// HasMetadata reports whether the contract has resolved token metadata
// (name, symbol, and decimals are all non-nil).
func (m ContractMeta) HasMetadata() bool {
	return m.IsToken && m.Name != nil && m.Symbol != nil && m.Decimals != nil
}

// Done reports whether the recorded run finished its whole range.
func (s ReplayState) Done() bool { return s.CompletedAt != nil }

// EventFilter narrows a [Store.QueryEvents] call. Zero values mean "no
// constraint" — all filters are optional and combinable.
//
// A zero [EventFilter] returns all events in ascending ID order with the
// default page size (see [DefaultQueryLimit]).
type EventFilter struct {
	// Network limits results to one configured Stellar network.
	Network string
	// ContractID is a single contract ID to filter by. For backward
	// compatibility with callers that set a single ID (e.g.
	// handleContractEvents). When set alongside ContractIDs, the two are
	// merged — an event matching either is returned.
	ContractID string
	// ContractIDs is a list of contract IDs to filter by (SQL IN / ANY).
	// When non-empty, the store generates `contract_id = ANY($N)` instead
	// of `contract_id = $N`. Together with ContractID the union is
	// matched — an event for any of these contracts qualifies.
	ContractIDs []string
	// ContractIDPrefix matches events whose contract_id starts with this
	// prefix via a LIKE query. Mutually exclusive with ContractID.
	ContractIDPrefix string
	// Types filters by event type. Multiple values are accepted (ANDed
	// together at the SQL level via type = ANY(...)). An empty or nil
	// slice means "no constraint".
	Types []string
	// Topic matches events whose topics array contains this JSON value at any
	// position (Postgres jsonb containment).
	Topic json.RawMessage
	// TxHash limits results to events from a specific transaction.
	TxHash string
	// InSuccessfulCall limits results to events from successful or failed
	// calls. nil means no constraint — use a non-nil pointer to opt in;
	// the zero-value convention doesn't apply to booleans.
	InSuccessfulCall *bool
	// Topic0-Topic3 match the exact JSON value at that specific topic array
	// position. Unspecified positions are wildcards.
	Topic0 json.RawMessage
	Topic1 json.RawMessage
	Topic2 json.RawMessage
	Topic3 json.RawMessage
	// TopicContains matches events whose topics array jsonb-contains this
	// value (Postgres @> operator). Unlike Topic, the value is passed
	// directly without array-wrapping, so callers can use multi-element
	// arrays: topic_contains=[{"symbol":"transfer"},{"address":"C..."}].
	// Uses the GIN index on events.topics.
	TopicContains json.RawMessage
	// HasValue filters events by whether they carry a value payload.
	// nil means no constraint; true means value IS NOT NULL;
	// false means value IS NULL.
	HasValue *bool
	// TxIndex is an exact-match filter on the transaction index within a
	// ledger. A nil pointer means "no constraint". Use TxIndexToPtr for
	// inline construction of a non-nil pointer from a literal.
	TxIndex *int32 // exact match on tx index, nil = unset
	// OpIndex is an exact-match filter on the operation index within a
	// transaction. A nil pointer means "no constraint".
	OpIndex    *int32    // exact match on op index, nil = unset
	FromLedger int64     // inclusive
	ToLedger   int64     // inclusive, zero = no constraint
	FromTime   time.Time // inclusive, zero = no constraint
	ToTime     time.Time // inclusive, zero = no constraint
	// Cursor is the ID of the last event from the previous page.
	Cursor string

	// Limit is the maximum number of events to return. Capped at
	// [MaxQueryLimit]. When 0, [DefaultQueryLimit] is used.
	Limit int

	// Order is "asc" or "desc". Defaults to "asc" (oldest-first) for
	// backward compatibility.
	Order string
	// OrderBy selects the sort column: OrderByID (default), OrderByLedger,
	// or OrderByCreatedAt. Every ordering is made total by appending id as
	// a tiebreaker, so keyset pagination stays stable when the sort column
	// has duplicates.
	OrderBy string

	// Scope is the tenant authorization boundary, ANDed into the generated
	// SQL alongside the user-supplied filters above. Unlike every other
	// field on this struct, its zero value is a constraint and not the
	// absence of one: an unset Scope matches nothing. See the Scope type
	// for why it fails closed rather than open.
	//
	// The API layer populates this from the authenticated request in
	// exactly one place (filterFromQuery), so no handler decides for
	// itself whether a caller is entitled to a row.
	Scope Scope
}

// IsAll reports whether the filter has no narrowing constraints set,
// meaning it would match every event in the store.
func (f EventFilter) IsAll() bool {
	return f.ContractID == "" &&
		len(f.ContractIDs) == 0 &&
		f.ContractIDPrefix == "" &&
		len(f.Types) == 0 &&
		len(f.Topic) == 0 &&
		f.TxHash == "" &&
		f.InSuccessfulCall == nil &&
		len(f.Topic0) == 0 &&
		len(f.Topic1) == 0 &&
		len(f.Topic2) == 0 &&
		len(f.Topic3) == 0 &&
		len(f.TopicContains) == 0 &&
		f.HasValue == nil &&
		f.TxIndex == nil &&
		f.OpIndex == nil &&
		f.FromLedger == 0 &&
		f.ToLedger == 0 &&
		f.FromTime.IsZero() &&
		f.ToTime.IsZero() &&
		f.Cursor == "" &&
		f.Limit == 0 &&
		f.Network == ""
}

// Sort columns accepted in EventFilter.OrderBy. The zero value means
// OrderByID, which is the historical behavior.
const (
	OrderByID        = "id"
	OrderByLedger    = "ledger"
	OrderByCreatedAt = "created_at"
)

// ValidOrderBy reports whether s names a supported sort column. The empty
// string is valid and means OrderByID.
func ValidOrderBy(s string) bool {
	switch s {
	case "", OrderByID, OrderByLedger, OrderByCreatedAt:
		return true
	default:
		return false
	}
}

// AggregateBucket is one entry in an AggregateEvents result:
// a bucket label and the number of events in that bucket.
type AggregateBucket struct {
	Bucket string `json:"bucket"`
	Count  int64  `json:"count"`
}

// IngestionState tracks how far ingestion has progressed for one network.
type IngestionState struct {
	Network            string
	LastIngestedLedger int64
	LastCursor         string
	LastSuccessfulPoll *time.Time
	UpdatedAt          time.Time
}

func defaultNetwork(network string) string {
	if network == "" {
		return "default"
	}
	return network
}

// ContractCursor tracks a single watched contract's resume position.
// The ingester persists one cursor per contract so a lagging contract
// never delays the others, and a contract added after ingestion has
// already started automatically backfills from the retention window.
type ContractCursor struct {
	ContractID         string
	LastIngestedLedger int64

	// LastCursor is the opaque RPC cursor from the last getEvents call.
	// Used to resume ingestion without re-fetching already-seen events.
	LastCursor string

	// UpdatedAt records when this state was last written.
	UpdatedAt time.Time
}

// ContractSpecOverrideVersion is one entry in a contract's spec-override
// history. It records what the override was, which key changed it, and when.
//
// A tombstone entry (Spec == nil) means the override was deleted rather than
// replaced: the history keeps the fact that a delete happened, which is what
// makes "the override disappeared" answerable.
type ContractSpecOverrideVersion struct {
	// ID is the monotonic version number. It is the pagination cursor.
	ID int64 `json:"id"`
	// ContractID is the contract whose override changed.
	ContractID string `json:"contract_id"`
	// Spec is the override document that was in force. Nil for a tombstone.
	Spec json.RawMessage `json:"spec,omitempty"`
	// APIKeyPrefix identifies the key that made the change. It is the
	// public routing prefix of the key, never the secret.
	APIKeyPrefix string `json:"api_key_prefix"`
	// CreatedAt is when the change was recorded.
	CreatedAt time.Time `json:"created_at"`
}

// AuditState tracks how far the background auditor has verified stored
// ranges against the RPC for one network.
type AuditState struct {
	Network               string
	VerifiedThroughLedger int64

	// UpdatedAt records when this state was last written.
	UpdatedAt time.Time
}

// WatchedContract is one entry of the watch list: a contract ID, the
// network it is watched on, and the time it was added (either by env
// seeding on startup, or by a runtime POST). The API uses this to render
// the GET response; the ingester reads ContractID and Network for its
// filter batches so a contract watched on one network is not fetched
// with the filters of another.
type WatchedContract struct {
	ContractID string    `json:"contract_id"`
	Network    string    `json:"network,omitempty"`
	AddedAt    time.Time `json:"added_at"`
}

// LedgerCensus is one row of a per-ledger census over a contiguous range.
type LedgerCensus struct {
	// Ledger is the ledger sequence number.
	Ledger int64

	// Count is the number of stored events in this ledger.
	Count int

	// IDs is the lexicographically sorted list of stored event IDs in the
	// ledger. Populated only when the census is requested with idsOnly=true
	// (the full-diff path). Empty in a count-only census (the cheap
	// "all good" sweep).
	IDs []string
}

// ContractSummary is one row of the indexed-contract listing: a contract
// ID alongside the aggregate metrics the /contracts endpoint exposes.
// FirstLedger and LastLedger bracket the contract's known activity;
// LastSeen is the wall-clock time of the most recent event ingested
// for it. EventCount is the total number of events for the contract.
type ContractSummary struct {
	ContractID  string    `json:"contract_id"`
	EventCount  int64     `json:"event_count"`
	FirstLedger int64     `json:"first_ledger"`
	LastLedger  int64     `json:"last_ledger"`
	LastSeen    time.Time `json:"last_seen"`
}

// ContractsFilter narrows a ListContracts call.
//
// SortKey selects the ordering column. Defaults to SortByContractID — a
// stable alphabetical listing, which is what the /contracts endpoint
// documents; pass an explicit key to rank by activity instead. Order
// still controls the direction; the comparison pair (SortValue,
// ContractID) is total because ContractID is unique, so keyset
// pagination stays stable.
//
// ContractIDPrefix, when set, constrains the result to contracts whose
// ID starts with the prefix. Indexed lookups (the contract_id index)
// can serve this directly; no full scan.

// ContractEventTypeCount is one entry in a per-type event count breakdown
// for a single contract.
type ContractEventTypeCount struct {
	Type  string `json:"type"`
	Count int64  `json:"count"`
}

// ContractStats is the full per-contract statistics response, including
// the summary row and the event-type breakdown.
type ContractStats struct {
	ContractSummary
	TypeBreakdown []ContractEventTypeCount `json:"type_breakdown"`
}

// ContractsFilter holds the options for listing contracts: a contract ID
// prefix, the sort key and order, a pagination cursor, a page limit, and
// the caller's scope.
type ContractsFilter struct {
	ContractIDPrefix string
	SortKey          string // "" | "contract_id" | "count" | "first_ledger" | "last_ledger" | "last_seen"
	Order            string // "asc" | "desc"; "" defaults to "asc" for contract_id and "desc" otherwise
	Cursor           string
	Limit            int
	// Scope restricts the listing and count to contracts the caller is
	// granted. Like EventFilter.Scope, a zero Scope denies all.
	Scope Scope
}

// SortKey constants for ContractsFilter.SortKey. The zero value
// (empty string) is treated as SortByContractID so the default listing
// walks contracts in ascending ID order; the other keys exist to rank
// by activity instead.
const (
	SortByContractID  = "contract_id"
	SortByActivity    = "count"
	SortByFirstLedger = "first_ledger"
	SortByLastLedger  = "last_ledger"
	SortByLastSeen    = "last_seen"
)

// ErrInvalidContractsCursor is returned when the pagination cursor cannot
// be decoded for the requested sort. The API maps it to 400.
var ErrInvalidContractsCursor = errors.New("invalid contracts cursor")

// ErrUnsupported is returned by a Store implementation for an operation it
// deliberately does not implement. It exists so a backend can be honest about
// its gaps: an unimplemented method returns this instead of a zero value that
// reads as success, which is how a missing feature silently becomes an empty
// 200. Callers detect it with errors.Is and map it to a clear status (501 or
// the backend's documented fallback) rather than trusting the empty result.
var ErrUnsupported = errors.New("operation not supported by this store backend")

// errUnsupported builds a backend's explicit refusal for one operation. It
// names both the operation and the backend so the API layer can map it to a
// clear status and an operator reading a log knows exactly which capability
// is missing, while wrapping ErrUnsupported so errors.Is works uniformly.
func errUnsupported(backend, op string) error {
	return fmt.Errorf("%s: not supported by the %s backend: %w", op, backend, ErrUnsupported)
}

// DeadLetter is one event that the ingester could not persist into the
// events table. It carries enough context (raw XDR + the error) for an
// operator to inspect the row, hand-replay it through a future
// decoder, and DELETE it once it's been dealt with.
//
// The row is intentionally distinct from the events table: events are
// append-only and immutable, while dead letters are a working queue.
// The same event ID can be dead-lettered more than once across runs,
// so the row's primary key is a fresh bigserial ID rather than the
// TOID-based event ID.
type DeadLetter struct {
	ID          int64     `json:"id"`
	EventID     string    `json:"event_id"`
	ContractID  string    `json:"contract_id"`
	Ledger      int64     `json:"ledger"`
	Type        string    `json:"type"`
	TxHash      string    `json:"tx_hash"`
	TopicXDR    []string  `json:"topic_xdr,omitempty"`
	ValueXDR    string    `json:"value_xdr,omitempty"`
	Error       string    `json:"error"`
	Attempts    int       `json:"attempts"`
	LastAttempt time.Time `json:"last_attempt"`
	CreatedAt   time.Time `json:"created_at"`
}

// Finding statuses the auditor records in audit_findings.
const (
	// FindingOpen indicates a newly detected mismatch that has not yet
	// been repaired.
	FindingOpen = "open"
	// FindingRepaired indicates the mismatch was corrected by
	// re-ingesting the affected range.
	FindingRepaired = "repaired"
	// FindingUnverifiable indicates the finding's ledger range aged out
	// of the RPC's retention window before repair could succeed. The
	// finding cannot be verified or repaired.
	FindingUnverifiable = "unverifiable"
	// FindingUnrecoverable indicates the RPC kept returning different
	// events for the same range across AUDIT_MAX_REPAIR_ATTEMPTS
	// iterations. The finding remains visible so operators can
	// investigate.
	FindingUnrecoverable = "unrecoverable"
)

// AuditFinding is one outstanding mismatch the auditor found between the
// store and the RPC.
type AuditFinding struct {
	ID              int64
	Network         string
	FromLedger      int64
	ToLedger        int64
	ExpectedCount   int
	ActualCount     int
	MissingIDs      []string
	Status          string
	Attempts        int
	LastAttemptedAt time.Time

	// LastError contains the error message from the most recent failed
	// repair attempt, if any.
	LastError string

	// CreatedAt records when the finding was first recorded.
	CreatedAt time.Time
}

// SubscriptionFilter is a JSON-serializable filter that subscription
// callbacks use to select which events to deliver.
type SubscriptionFilter struct {
	ContractID    string          `json:"contract_id,omitempty"`
	Type          string          `json:"type,omitempty"`
	Topic         json.RawMessage `json:"topic,omitempty"`
	TopicContains json.RawMessage `json:"topic_contains,omitempty"`
	FromLedger    int64           `json:"from_ledger,omitempty"`
	ToLedger      int64           `json:"to_ledger,omitempty"`
	Network       string          `json:"network,omitempty"`
}

// MatchesEvent reports whether an event passes this filter.
func (f SubscriptionFilter) MatchesEvent(e Event) bool {
	if f.Network != "" && e.Network != f.Network {
		return false
	}
	if f.ContractID != "" && e.ContractID != f.ContractID {
		return false
	}
	if f.Type != "" && e.Type != f.Type {
		return false
	}
	if f.FromLedger > 0 && e.Ledger < f.FromLedger {
		return false
	}
	if f.ToLedger > 0 && e.Ledger > f.ToLedger {
		return false
	}
	if len(f.Topic) > 0 && len(e.Topics) > 0 {
		var topics []json.RawMessage
		if err := json.Unmarshal(e.Topics, &topics); err != nil {
			return false
		}
		matched := false
		for _, t := range topics {
			if string(t) == string(f.Topic) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// Subscription is one registered webhook callback.
type Subscription struct {
	ID           int64              `json:"id"`
	URL          string             `json:"url"`
	Filters      SubscriptionFilter `json:"filters"`
	Secret       string             `json:"secret"`
	Enabled      bool               `json:"enabled"`
	FailureCount int                `json:"failure_count"`
	CreatedAt    time.Time          `json:"created_at"`
	// TenantID is the owning tenant, or nil for an operator-owned
	// subscription — which is what every subscription created before
	// multi-tenancy, or in single-tenant mode, is.
	TenantID *int64 `json:"tenant_id,omitempty"`
}

// SubscriptionOwner scopes subscription CRUD to one tenant's rows.
//
// A subscription delivers event data to an arbitrary external URL, which
// makes it the most valuable thing in the API to an attacker: subscribing to
// a contract you cannot read would exfiltrate it to a server you control.
// Ownership is therefore enforced in the query, exactly like Scope, and for
// the same reason.
//
// Like Scope, its zero value denies: it matches tenant_id = 0, and the
// column is a bigserial reference that never takes that value.
type SubscriptionOwner struct {
	tenantID int64
	all      bool
}

// AllSubscriptions matches every subscription regardless of owner. Used in
// single-tenant mode, by admin tenants, and by the delivery worker, which
// serves all tenants at once.
func AllSubscriptions() SubscriptionOwner { return SubscriptionOwner{all: true} }

// OwnedBy matches only the given tenant's subscriptions.
func OwnedBy(tenantID int64) SubscriptionOwner {
	return SubscriptionOwner{tenantID: tenantID}
}

// APIKey is a stored API key. Only the bcrypt hash of the secret token
// is persisted (KeyHash, never serialized); Prefix identifies the key in
// the full token and is the indexed lookup key. RevokedAt is non-nil
// once the key has been revoked — revoked keys fail validation
// immediately.
type APIKey struct {
	ID            int64      `json:"id"`
	Name          string     `json:"name"`
	Prefix        string     `json:"prefix"`
	CreatedAt     time.Time  `json:"created_at"`
	RevokedAt     *time.Time `json:"revoked_at,omitempty"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
	LastUsedAt    *time.Time `json:"last_used_at,omitempty"`
	PredecessorID *int64     `json:"predecessor,omitempty"`

	// KeyHash is the bcrypt hash of the secret part of the key. It is
	// write-only: it is set on create and compared on validation, but
	// never returned to callers.
	KeyHash string `json:"-"`
}

// Revoked reports whether the key has been revoked.
func (k APIKey) Revoked() bool { return k.RevokedAt != nil }

// IsAll reports whether the owner filter is unrestricted.
func (o SubscriptionOwner) IsAll() bool { return o.all }

// TenantID returns the tenant this owner is restricted to; 0 when
// unrestricted or unset.
func (o SubscriptionOwner) TenantID() int64 { return o.tenantID }

// DeliveryAttempt records one attempt to POST an event to a subscriber's
// callback URL.
type DeliveryAttempt struct {
	ID             int64     `json:"id"`
	SubscriptionID int64     `json:"subscription_id"`
	EventID        string    `json:"event_id"`
	Status         string    `json:"status"`
	ResponseCode   int       `json:"response_code"`
	DurationMs     int       `json:"duration_ms"`
	Error          string    `json:"error,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

// AddressRef records one address→event mapping. Populated during ingestion
// from decoded event topics and value JSON.
type AddressRef struct {
	Address string `json:"address"`
	EventID string `json:"event_id"`
	Role    string `json:"role"`
}

// AddressSummary is the aggregate view returned by GetAddressSummary.
type AddressSummary struct {
	Address           string   `json:"address"`
	FirstSeenLedger   int64    `json:"first_seen_ledger"`
	LastSeenLedger    int64    `json:"last_seen_ledger"`
	EventCount        int64    `json:"event_count"`
	DistinctContracts []string `json:"distinct_contracts"`
}

// Stats summarizes what the indexer has stored so far. VerifiedThroughLedger
// is the inclusive highest ledger whose stored events have been confirmed
// to match a fresh RPC fetch; 0 means no ledger has been verified yet.
// TableSizeBytes is the approximate on-disk size of the events table
// (including its partitions, indexes, and TOAST) reported by PostgreSQL's
// pg_total_relation_size; it is 0 on backends that don't report it.
// Auditor counters are filled in by the API layer when an auditor is wired.
type Stats struct {
	TotalEvents           int64  `json:"total_events"`
	LastIngestedLedger    int64  `json:"last_ingested_ledger"`
	VerifiedThroughLedger int64  `json:"verified_through_ledger"`
	OldestStoredLedger    int64  `json:"oldest_stored_ledger"`
	ChainHeadLedger       *int64 `json:"chain_head_ledger"`
	IngestLagLedgers      *int64 `json:"ingest_lag_ledgers"`
	// LastSuccessfulPoll is the wall-clock time of the most recent poll
	// cycle that completed without error, as recorded by the ingester and
	// persisted in ingestion_state. Absent (omitted) until the ingester has
	// finished its first successful pass, so a fresh instance reports
	// "never polled" rather than a fake zero timestamp.
	LastSuccessfulPoll *time.Time `json:"last_successful_poll,omitempty"`
	ContractCount      int64      `json:"contract_count"`
	WatchedContracts   int64      `json:"watched_contracts"`
	// TableSizeBytes is the approximate on-disk size of the events table
	// (including partitions, indexes, and TOAST). 0 when the backend does
	// not report it.
	TableSizeBytes int64 `json:"table_size_bytes"`
	// QueryErrors is the number of store queries that have returned an
	// error (timeout, connection failure, etc.) since the process started.
	// Set by the guarded store wrapper; zero when the store is used
	// directly or when no errors have occurred.
	QueryErrors uint64 `json:"query_errors"`
	// EventsIngestedTotal is the total number of events successfully
	// persisted to the store since process start, read from the
	// sorotrail_events_ingested_total Prometheus counter. It resets across
	// restarts, same as every other in-memory counter in this struct.
	EventsIngestedTotal uint64 `json:"events_ingested_total"`
	// PanicsRecovered is the number of panics the HTTP middleware has
	// recovered since process start. Set by the API handler.
	PanicsRecovered uint64 `json:"panics_recovered"`
	// RPCErrors counts RPC call failures by method name since the process
	// started. Populated by the CountingClient wrapper; zero-valued when
	// the wrapper is not in use.
	RPCErrors RPCErrorStats `json:"rpc_errors,omitempty"`
	// Auditor counters are populated only when the audit package is
	// active; omitted from JSON when the auditor is nil.
	Auditor AuditStats `json:"auditor,omitempty"`
	// Decode counters are populated only when a spec enricher is wired;
	// omitted from JSON when it is nil (decoded=true is unavailable).
	Decode *DecodeStats `json:"decode,omitempty"`
	// Spec-cache counters are populated only when the API layer is given
	// a spec cache; omitted from JSON otherwise.
	SpecCache SpecCacheStats `json:"spec_cache,omitempty"`
	// Pruner counters are populated only when retention is configured;
	// omitted from JSON when the pruner is a no-op.
	Pruner PrunerStats `json:"pruner,omitempty"`
	// Ingester surfaces adaptive-polling state (issue #146); populated
	// only when an ingester is wired via api.SetIngester, omitted from
	// JSON otherwise.
	Ingester IngesterStats `json:"ingester,omitempty"`
}

// DecodeStats is a JSON-friendly view of spec-enrichment decode counters,
// surfaced via /stats so the decode failure rate is observable. Failures over
// Decodes is the per-frame decode failure rate: when the enricher is disabled
// the field stays nil and is omitted from JSON.
type DecodeStats struct {
	Decodes        uint64 `json:"decodes"`
	DecodeFailures uint64 `json:"decode_failures"`
}

// SpecCacheStats is a JSON-friendly view of spec.CacheStats. Defined here
// so json.Marshal sees concrete field tags (same pattern as AuditStats).
type SpecCacheStats struct {
	CachedSpecs   int    `json:"cached_specs"`
	Hits          uint64 `json:"hits"`
	Misses        uint64 `json:"misses"`
	Fetches       uint64 `json:"fetches"`
	Expiries      uint64 `json:"expiries"`
	Invalidations uint64 `json:"invalidations"`
}

// PrunerStats is a JSON-friendly view of pruner.Metrics.
type PrunerStats struct {
	RunsCompleted   uint64 `json:"runs_completed"`
	TotalRowsPurged int64  `json:"total_rows_purged"`
}

// IngesterStats is a JSON-friendly view of the ingester's adaptive
// polling state (issue #146). EffectivePollIntervalMs follows the same
// "_ms" millisecond-integer convention already used for durations in
// this package (see DeliveryAttempt.DurationMs).
type IngesterStats struct {
	EffectivePollIntervalMs int64 `json:"effective_poll_interval_ms"`
}

// RPCErrorStats is a JSON-friendly snapshot of per-method RPC error counts.
type RPCErrorStats struct {
	GetEvents        uint64 `json:"getEvents,omitempty"`
	GetLatestLedger  uint64 `json:"getLatestLedger,omitempty"`
	GetHealth        uint64 `json:"getHealth,omitempty"`
	GetLedgerEntries uint64 `json:"getLedgerEntries,omitempty"`
}

// AuditStats is a JSON-friendly view of audit.Metrics.
type AuditStats struct {
	// PassesRun is the number of audit passes completed.
	PassesRun uint64 `json:"passes_run"`

	// LedgersChecked is the total number of ledgers verified against the
	// RPC across all passes.
	LedgersChecked uint64 `json:"ledgers_checked"`

	// FindingsOpened is the total number of audit findings created.
	FindingsOpened uint64 `json:"findings_opened"`

	// FindingsRepaired is the total number of findings resolved by
	// successful re-ingestion.
	FindingsRepaired uint64 `json:"findings_repaired"`

	// FindingsUnverifiable is the number of findings that aged out of the
	// RPC's retention window before repair.
	FindingsUnverifiable uint64 `json:"findings_unverifiable"`

	// FindingsUnrecoverable is the number of findings where the RPC kept
	// returning inconsistent data across repair attempts.
	FindingsUnrecoverable uint64 `json:"findings_unrecoverable"`

	// RPCRequests is the total number of RPC requests made by the auditor.
	RPCRequests uint64 `json:"rpc_requests"`
}

// ReplayBatch is one transactional unit of replay work.
type ReplayBatch struct {
	Events         []EventDecoding
	State          ReplayState
	DecoderVersion int32
}

// EventDecoding is a freshly decoded events row, keyed by event ID. It
// contains only the columns that the replay engine rewrites.
type EventDecoding struct {
	// ID is the event's TOID-based identifier (same as [Event.ID]).
	ID string

	// Topics is the newly decoded topics JSON.
	Topics json.RawMessage

	// Value is the newly decoded value JSON.
	Value json.RawMessage
}

// Store is the persistence boundary.
type Store interface {
	UpsertEvents(ctx context.Context, events []Event) (int64, error)
	ReplaceEventsInRange(ctx context.Context, events []Event, fromLedger, toLedger int64) error
	// GetEvent returns the event with the given ID, or ErrNotFound.
	//
	// An event outside sc is reported as ErrNotFound, not as a permission
	// error. Event IDs are dense and guessable (they are TOIDs), so
	// distinguishing "exists but forbidden" from "does not exist" would let
	// a caller enumerate the existence of other tenants' events one probe
	// at a time. Named-contract endpoints answer 403 instead, because there
	// the caller already supplied the contract ID and learns nothing from
	// being told they lack access to it.
	GetEvent(ctx context.Context, id string, sc Scope) (Event, error)
	// GetEventsByTxHash returns all events emitted by the transaction
	// identified by txHash, excluding the event with id excludeID (when
	// non-empty). Returns an empty slice when no other events exist.
	GetEventsByTxHash(ctx context.Context, txHash, excludeID string) ([]Event, error)
	// EventExists reports whether an event with the given ID is in the
	// store. It is the cheap 304 path used by the API when a conditional
	// GET carries an If-None-Match whose validator matches the request
	// URL: we want to confirm "still here" without re-serializing the
	// full row, so retention/pruning (when it lands, see #8) can't leave
	// cached clients believing a deleted event is still available.
	//
	// Scoped for the same reason as GetEvent, and more urgently: this is a
	// pure existence oracle, so an unscoped version would be the cheapest
	// possible cross-tenant enumeration primitive.
	EventExists(ctx context.Context, id string, sc Scope) (bool, error)
	// QueryEvents returns a page of events in ascending ID order, plus a
	// cursor for the next page ("" when there are no more results).
	// Default order is ascending (oldest-first) for backward compatibility.
	// The query is scoped to f.Network when set.
	QueryEvents(ctx context.Context, f EventFilter) ([]Event, string, error)
	// CountEvents returns the total number of events matching the filter
	// (ignoring pagination: cursor, order, and limit are not applied).
	CountEvents(ctx context.Context, f EventFilter) (int64, error)
	// AggregateEvents returns event counts grouped by ledger or by a
	// time interval. Buckets with zero events are omitted. Filters
	// (contract_id, type, etc.) are applied to the aggregation query.
	AggregateEvents(ctx context.Context, f EventFilter, bucket string) ([]AggregateBucket, error)
	// LedgerRangeCensus returns one LedgerCensus row per ledger in the
	// inclusive [fromLedger, toLedger] range that contains at least one
	// stored event, in ascending ledger order. Ledgers with zero events
	// are omitted.
	//
	// When idsOnly is false the response contains only counts (the cheap
	// path used for the common "all good" verify sweep). When idsOnly is
	// true each [LedgerCensus.IDs] is populated with the lexicographically
	// sorted list of stored event IDs in that ledger (used to diff a
	// ledger whose count disagrees with the RPC).
	//
	// Returns an empty slice (not an error) when no ledgers in the range
	// contain events.
	LedgerRangeCensus(ctx context.Context, fromLedger, toLedger int64, idsOnly bool) ([]LedgerCensus, error)

	// ListContracts returns one ContractSummary per indexed contract
	// matching f, plus a cursor for the next page ("" when there are no
	// more results). Pagination is keyset over (SortValue, ContractID);
	// the cursor encodes both halves so pages land at stable boundaries.
	ListContracts(ctx context.Context, f ContractsFilter) ([]ContractSummary, string, error)
	// CountContracts returns the total number of indexed contracts
	// matching f (ignoring pagination: cursor, order, and limit).
	CountContracts(ctx context.Context, f ContractsFilter) (int64, error)

	// GetContractSummary returns a single contract's summary row
	// (event count, ledger range, last-seen timestamp), or ErrNotFound
	// when the contract has no stored events.
	GetContractSummary(ctx context.Context, contractID string) (ContractSummary, error)
	// ContractEventTypeCounts returns per-type event counts for a single
	// contract, newest-friendly ordering not guaranteed.
	ContractEventTypeCounts(ctx context.Context, contractID string) ([]ContractEventTypeCount, error)

	// DeadLetterEvent records a single event the ingester could not
	// persist (decode failure, constraint violation, etc.) along with
	// the original RPC payload and the error that dropped it. Retry-safe:
	// re-submitting the same rpc.Event with a different err text
	// increments `attempts` and updates last_attempt + error.
	DeadLetterEvent(ctx context.Context, ev DeadLetterInput) (DeadLetter, error)
	// ListDeadLetters returns one DeadLetter per row, newest first,
	// filtered by contractID ("" means all). Pagination is keyset: the
	// returned cursor encodes the last row's id so a follow-up call
	// resumes cleanly.
	ListDeadLetters(ctx context.Context, contractID string, limit int, cursor string) ([]DeadLetter, string, error)
	// CountDeadLetters returns the total number of dead-letter rows
	// matching the same contract filter as ListDeadLetters ("" means
	// all contracts). Pagination is ignored: the count is the full
	// match set behind any page, and feeds the X-Total-Count header.
	CountDeadLetters(ctx context.Context, contractID string) (int64, error)
	// GetDeadLetter returns a single row by id, or ErrNotFound.
	GetDeadLetter(ctx context.Context, id int64) (DeadLetter, error)
	// DeleteDeadLetter removes a row (call after the row has been
	// inspected and replayed manually). ErrNotFound when no row matches.
	DeleteDeadLetter(ctx context.Context, id int64) error

	// Ping(ctx context.Context) error

	// GetIngestionState returns the default network's ingestion state.
	// The network argument lives on GetIngestionStateForNetwork; this
	// convenience wrapper keeps the common single-network call sites
	// one line.
	GetIngestionState(ctx context.Context) (IngestionState, error)

	// SaveIngestionState upserts one network's ingestion state row,
	// replacing all fields unconditionally. A row whose Network field is
	// empty is stored under the "default" network.
	SaveIngestionState(ctx context.Context, s IngestionState) error

	GetAuditState(ctx context.Context, network string) (AuditState, error)
	SaveAuditState(ctx context.Context, s AuditState) error
	// SaveAuditStateIfGreater atomically sets verified_through_ledger
	// only when it is strictly greater than the stored value for the
	// network named in the AuditState argument. Returns the
	// post-write AuditState (whether or not it was modified). It's an
	// UPDATE ... WHERE clause, so concurrent auditors can't regress the
	// HWM even if they race.
	SaveAuditStateIfGreater(ctx context.Context, network string, ledger int64) (AuditState, error)

	// Watched-contract state. Every method is network-scoped: entries
	// carry the network they were added on, List returns the union
	// across networks (one row per (network, contract)), and mutation
	// methods apply to one network at a time. An empty Network argument
	// means the "default" network.
	//
	// ListWatchedContracts returns the union of the operator-configured
	// watch list and every tenant's request, all networks included,
	// which is what ingestion must fetch. It is intentionally not
	// scoped by a caller-side tenant: ingestion serves all tenants at
	// once, and a contract two tenants both want is fetched once.
	// Removal is implicit per network — an entry disappears from the
	// union when the last row naming it on that network is gone.
	ListWatchedContracts(ctx context.Context) ([]WatchedContract, error)
	// ListWatchedContractsScoped returns the watched contracts restricted to
	// the caller's Scope (used by the GraphQL contracts query so a tenant
	// cannot enumerate another tenant's watched contracts).
	ListWatchedContractsScoped(ctx context.Context, sc Scope) ([]WatchedContract, error)
	AddWatchedContract(ctx context.Context, w WatchedContract) error
	// RemoveWatchedContract stops future ingestion for the given
	// contract on the given network by removing its row from
	// watched_contracts. It does NOT delete any (event) rows already in
	// storage — removal is "stop watching", not "drop history", so a
	// removed contract's events stay queryable. ErrNotFound is returned
	// when no row matches the pair, so the API can surface 404 for
	// typos.
	RemoveWatchedContract(ctx context.Context, w WatchedContract) error

	// Per-contract resume cursors for watched-contract ingestion. A
	// contract that falls behind does not hold back the others; each
	// (network, contract) row tracks its own last ingested ledger +
	// pagination cursor.
	GetContractCursor(ctx context.Context, contractID string) (ContractCursor, error)
	SaveContractCursor(ctx context.Context, c ContractCursor) error
	DeleteContractCursor(ctx context.Context, contractID string) error
	ListContractCursors(ctx context.Context) ([]ContractCursor, error)

	RecordAuditFinding(ctx context.Context, f AuditFinding) (AuditFinding, error)
	UpdateAuditFinding(ctx context.Context, f AuditFinding) error
	// ListOpenFindingsByRange returns the most recent open finding whose
	// range contains a single ledger, or ErrNotFound if none. The auditor
	// uses this to keep working while a finding is being repaired.
	ListOpenFindingsByRange(ctx context.Context, network string, fromLedger, toLedger int64) (AuditFinding, error)

	// Subscription CRUD. Every read and mutation is filtered by owner, so a
	// tenant cannot enumerate, read, modify or delete another's callbacks —
	// and, critically, cannot register one that would deliver events it is
	// not entitled to read.
	CreateSubscription(ctx context.Context, s Subscription) (Subscription, error)
	GetSubscription(ctx context.Context, id int64, owner SubscriptionOwner) (Subscription, error)
	ListSubscriptions(ctx context.Context, owner SubscriptionOwner) ([]Subscription, error)
	UpdateSubscription(ctx context.Context, s Subscription, owner SubscriptionOwner) (Subscription, error)
	DeleteSubscription(ctx context.Context, id int64, owner SubscriptionOwner) error

	// ListEnabledSubscriptions returns all subscriptions with enabled=true.
	ListEnabledSubscriptions(ctx context.Context) ([]Subscription, error)

	// API key management. Keys are stored as bcrypt hashes; the plaintext
	// secret is shown to the caller once at creation and never persisted.
	// CreateAPIKey persists k (KeyHash must already be the bcrypt hash of
	// the secret) and returns it with ID and CreatedAt populated.
	CreateAPIKey(ctx context.Context, k APIKey) (APIKey, error)
	// GetAPIKey returns the key with the given ID, or ErrNotFound.
	GetAPIKey(ctx context.Context, id int64) (APIKey, error)
	// LookupAPIKeyByPrefix returns the active (non-revoked) key with the
	// given prefix, or ErrNotFound. Validation always goes through this
	// method so a revocation takes effect on the next request.
	LookupAPIKeyByPrefix(ctx context.Context, prefix string) (APIKey, error)
	// ListAPIKeys returns every key, oldest first, including revoked ones.
	ListAPIKeys(ctx context.Context) ([]APIKey, error)
	// RevokeAPIKey marks the key with the given ID revoked. Returns
	// ErrNotFound when the key does not exist; revoking an already
	// revoked key is a no-op.
	RevokeAPIKey(ctx context.Context, id int64) error

	// IncrementSubscriptionFailures atomically increments failure_count
	// and returns the new value. When newCount >= maxFailures the
	// subscription is also disabled.
	IncrementSubscriptionFailures(ctx context.Context, id int64, maxFailures int) (newCount int, disabled bool, err error)
	ResetSubscriptionFailures(ctx context.Context, id int64) error
	RecordDeliveryAttempt(ctx context.Context, a DeliveryAttempt) (DeliveryAttempt, error)
	// ListDeliveryAttempts returns delivery attempts for a subscription,
	// newest first. Owner-filtered: delivery history reveals which events
	// matched, so it is as sensitive as the subscription itself.
	ListDeliveryAttempts(ctx context.Context, subscriptionID int64, limit int, owner SubscriptionOwner) ([]DeliveryAttempt, error)
	// CountDeliveryAttempts returns the total number of delivery attempts
	// recorded for a subscription, applying the same owner filter as
	// ListDeliveryAttempts so a tenant cannot count another's history.
	CountDeliveryAttempts(ctx context.Context, subscriptionID int64, owner SubscriptionOwner) (int64, error)

	// GetContractSpec returns the JSON-serialized spec for a wasm_hash,
	// or ErrNotFound when no spec is cached for that hash.
	GetContractSpec(ctx context.Context, wasmHash string) ([]byte, error)
	SetContractSpec(ctx context.Context, wasmHash, contractID string, specJSON []byte) error

	// Contract spec overrides: user-supplied spec JSON per contract_id,
	// preferred over the RPC-fetched spec during enrichment. Used when a
	// contract does not expose a fetchable spec.
	// GetContractSpecOverride returns the stored spec JSON for the contract,
	// or ErrNotFound when no override exists.
	GetContractSpecOverride(ctx context.Context, contractID string) ([]byte, error)
	// SetContractSpecOverride upserts the override for the contract.
	SetContractSpecOverride(ctx context.Context, contractID string, specJSON []byte) error
	// DeleteContractSpecOverride removes the override. Idempotent.
	DeleteContractSpecOverride(ctx context.Context, contractID string) error

	// Contract spec override history: an append-only log of every change to
	// a contract's spec override, so "did someone change the override?" has
	// an answer. The current-override read path never consults it.
	//
	// SetContractSpecOverrideWithHistory upserts the override and appends a
	// history row in the same transaction, so the recorded history can never
	// disagree with the stored override.
	SetContractSpecOverrideWithHistory(ctx context.Context, contractID string, specJSON []byte, apiKeyPrefix string) error
	// DeleteContractSpecOverrideWithHistory removes the override and appends
	// a tombstone row (a history entry with no spec) in the same transaction.
	DeleteContractSpecOverrideWithHistory(ctx context.Context, contractID string, apiKeyPrefix string) error
	// ListContractSpecOverrideHistory returns a contract's override history
	// newest first, with cursor pagination over the id column. The cursor is
	// empty when the page is the last one.
	ListContractSpecOverrideHistory(ctx context.Context, contractID string, limit int, cursor string) ([]ContractSpecOverrideVersion, string, error)

	// DeleteEventsBeforeLedger deletes all events with a ledger strictly less than
	// the given ledger number. It returns the number of rows deleted.
	// This is an admin operation and should be auth-gated at the API layer.
	DeleteEventsBeforeLedger(ctx context.Context, beforeLedger int64) (int64, error)
	// DeleteEventsBefore deletes up to limit events strictly below maxLedger
	// and (when beforeTime is non-zero) older than beforeTime. The limit
	// keeps a single DELETE from holding a long lock; the pruner loops.
	DeleteEventsBefore(ctx context.Context, maxLedger int64, beforeTime time.Time, limit int) (int64, error)
	// CountEventsBefore counts events strictly below maxLedger and
	// (when beforeTime is non-zero) older than beforeTime. Used by the
	// pruner in dry-run mode to report eligible rows without deleting.
	CountEventsBefore(ctx context.Context, maxLedger int64, beforeTime time.Time, limit int) (int64, error)

	// UpsertAddressRefs inserts address→event index rows idempotently.
	// Duplicate (address, event_id, role) combinations are silently ignored.
	UpsertAddressRefs(ctx context.Context, refs []AddressRef) error
	// QueryAddressEvents returns events involving the given address, in
	// chronological order (by event_id), cursor-paginated.
	QueryAddressEvents(ctx context.Context, address string, f EventFilter) ([]Event, string, error)
	// CountAddressEvents returns the total number of events involving the
	// given address (ignoring pagination).
	CountAddressEvents(ctx context.Context, address string) (int64, error)
	// GetAddressSummary returns aggregate information about an address's
	// event history: first/last seen ledger, total event count, and
	// distinct contracts interacted with.
	GetAddressSummary(ctx context.Context, address string) (AddressSummary, error)

	// MigrationVersion returns the currently applied migration version and
	// whether the schema_migrations table reports a dirty state. When the
	// migration table does not exist or returns no rows, it returns (0, false, nil).
	MigrationVersion(ctx context.Context) (version int, dirty bool, err error)

	// Stats summarizes the store within sc. Aggregates are scoped because
	// counts are an information leak in their own right: an unscoped
	// total_events or contract_count tells a tenant how much data exists
	// outside its grants, and watching those numbers move reveals other
	// tenants' ingestion activity.
	Stats(ctx context.Context, sc Scope) (Stats, error)
	Ping(ctx context.Context) error

	// Contract metadata (token enrichment).
	ListContractIDs(ctx context.Context) ([]string, error)
	GetContractMeta(ctx context.Context, contractID string) (ContractMeta, error)
	UpsertContractMeta(ctx context.Context, m ContractMeta) error
	CountContractEvents(ctx context.Context, contractID string) (int64, error)
	ListContractsNeedingRefresh(ctx context.Context, olderThan time.Time) ([]string, error)
}

// DeadLetterInput is the payload handed to Store.DeadLetterEvent. The
// RPC event is captured at the moment of failure (raw XDR if the RPC
// delivered it, JSON shapes) so a replay from this row reproduces the
// exact bytes the ingester saw. Err is the failure message; the row's
// error column always reflects the most recent attempt.
type DeadLetterInput struct {
	EventID    string
	ContractID string
	Ledger     int64
	Type       string
	TxHash     string
	TopicXDR   []string
	ValueXDR   string
	Err        error
}

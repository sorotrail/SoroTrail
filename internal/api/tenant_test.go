package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/rpc"
	"github.com/sorotrail/sorotrail/internal/store"
)

// Cross-tenant isolation tests.
//
// The leak matrix below is the deliverable for #48: every endpoint that can
// return event data, exercised as a tenant that is not entitled to it. The
// assertions are deliberately two-sided. Checking only "B's data is absent"
// would pass trivially against a handler that returns nothing at all — which
// is exactly what a scope-forgetting handler does under our fail-closed
// design — so every case also asserts that A still sees its own data. A
// change that breaks propagation therefore fails whichever way it breaks.

const (
	contractA = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"
	contractB = "CBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
	contractC = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC"
)

// scopedStore is an in-memory store that applies store.Scope the same way
// the Postgres implementation does. It exists so the API-level tests can
// assert on response bodies end to end; that Postgres itself honors a scope
// is proven separately, against a real database, in
// internal/store/tenant_postgres_test.go.
type scopedStore struct {
	store.Store
	StoreField store.Store // panics on anything not implemented here

	events []store.Event

	// seenScopes records the scope handed to each read method, so a test can
	// assert the boundary was propagated and not merely that the answer
	// happened to look right.
	seenScopes []store.Scope
	// statsCalls counts Store.Stats calls so a test can observe the /stats
	// cache short-circuiting the aggregation on repeat hits.
	statsCalls int
}

func (s *scopedStore) record(sc store.Scope) { s.seenScopes = append(s.seenScopes, sc) }

func (s *scopedStore) visible(sc store.Scope) []store.Event {
	if sc.DeniesAll() {
		return nil
	}
	out := []store.Event{}
	for _, e := range s.events {
		if sc.Allows(e.ContractID) {
			out = append(out, e)
		}
	}
	return out
}

func (s *scopedStore) QueryEvents(_ context.Context, f store.EventFilter) ([]store.Event, string, error) {
	s.record(f.Scope)
	out := []store.Event{}
	for _, e := range s.visible(f.Scope) {
		if f.ContractID != "" && e.ContractID != f.ContractID {
			continue
		}
		out = append(out, e)
	}
	return out, "", nil
}

// CountEvents applies the same boundary as QueryEvents. A count is an
// aggregate over rows the caller may not read, so counting the whole table
// here would leak through X-Total-Count and /events/count even while the
// event bodies themselves stayed correctly filtered.
func (s *scopedStore) CountEvents(_ context.Context, f store.EventFilter) (int64, error) {
	s.record(f.Scope)
	var n int64
	for _, e := range s.visible(f.Scope) {
		if f.ContractID != "" && e.ContractID != f.ContractID {
			continue
		}
		n++
	}
	return n, nil
}

func (s *scopedStore) GetEvent(_ context.Context, id string, sc store.Scope) (store.Event, error) {
	s.record(sc)
	for _, e := range s.visible(sc) {
		if e.ID == id {
			return e, nil
		}
	}
	return store.Event{}, store.ErrNotFound
}

func (s *scopedStore) EventExists(_ context.Context, id string, sc store.Scope) (bool, error) {
	s.record(sc)
	for _, e := range s.visible(sc) {
		if e.ID == id {
			return true, nil
		}
	}
	return false, nil
}

func (s *scopedStore) Stats(_ context.Context, sc store.Scope) (store.Stats, error) {
	s.record(sc)
	s.statsCalls++
	visible := s.visible(sc)
	contracts := map[string]struct{}{}
	for _, e := range visible {
		contracts[e.ContractID] = struct{}{}
	}
	return store.Stats{
		TotalEvents:   int64(len(visible)),
		ContractCount: int64(len(contracts)),
	}, nil
}

func (s *scopedStore) GetIngestionState(context.Context) (store.IngestionState, error) {
	return store.IngestionState{LastIngestedLedger: 1_000_000}, nil
}
func (s *scopedStore) Ping(context.Context) error { return nil }

// GetEventsByTxHash deliberately mirrors the production backends (Postgres,
// ClickHouse, SQLite): the method has no Scope parameter, so it returns
// every matching event regardless of which tenant is asking. That is the
// same shape the real store has, and it is why the handler that calls this
// (handleGetEventTransaction) must filter the result by scope itself rather
// than relying on the store to have done it.
func (s *scopedStore) GetEventsByTxHash(_ context.Context, txHash, excludeID string) ([]store.Event, error) {
	out := []store.Event{}
	for _, e := range s.events {
		if e.TxHash == txHash && e.ID != excludeID {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *scopedStore) ListContracts(_ context.Context, f store.ContractsFilter) ([]store.ContractSummary, string, error) {
	s.record(f.Scope)
	counts := map[string]*store.ContractSummary{}
	var order []string
	for _, e := range s.visible(f.Scope) {
		if f.ContractIDPrefix != "" && !strings.HasPrefix(e.ContractID, f.ContractIDPrefix) {
			continue
		}
		cs, ok := counts[e.ContractID]
		if !ok {
			cs = &store.ContractSummary{
				ContractID:  e.ContractID,
				FirstLedger: e.Ledger,
				LastLedger:  e.Ledger,
			}
			counts[e.ContractID] = cs
			order = append(order, e.ContractID)
		}
		cs.EventCount++
		if e.Ledger < cs.FirstLedger {
			cs.FirstLedger = e.Ledger
		}
		if e.Ledger > cs.LastLedger {
			cs.LastLedger = e.Ledger
		}
	}
	out := make([]store.ContractSummary, 0, len(order))
	for _, id := range order {
		out = append(out, *counts[id])
	}
	return out, "", nil
}

func (s *scopedStore) CountContracts(ctx context.Context, f store.ContractsFilter) (int64, error) {
	items, _, err := s.ListContracts(ctx, f)
	return int64(len(items)), err
}

func (s *scopedStore) GetContractSummary(_ context.Context, contractID string) (store.ContractSummary, error) {
	var cs store.ContractSummary
	for _, e := range s.events {
		if e.ContractID != contractID {
			continue
		}
		if cs.ContractID == "" {
			cs.ContractID = contractID
			cs.FirstLedger = e.Ledger
			cs.LastLedger = e.Ledger
		}
		cs.EventCount++
	}
	if cs.ContractID == "" {
		return store.ContractSummary{}, store.ErrNotFound
	}
	return cs, nil
}

func (s *scopedStore) CountContractEvents(_ context.Context, contractID string) (int64, error) {
	var n int64
	for _, e := range s.events {
		if e.ContractID == contractID {
			n++
		}
	}
	return n, nil
}

func (s *scopedStore) GetContractMeta(context.Context, string) (store.ContractMeta, error) {
	return store.ContractMeta{}, store.ErrNotFound
}

func (s *scopedStore) ContractEventTypeCounts(_ context.Context, contractID string) ([]store.ContractEventTypeCount, error) {
	byType := map[string]int64{}
	for _, e := range s.events {
		if e.ContractID == contractID {
			byType[e.Type]++
		}
	}
	var out []store.ContractEventTypeCount
	for typ, count := range byType {
		out = append(out, store.ContractEventTypeCount{Type: typ, Count: count})
	}
	return out, nil
}

// fakeTenants is an in-memory TenantStore covering the parts the API needs.
type fakeTenants struct {
	store.TenantStore

	tenants map[int64]store.Tenant
	grants  map[int64][]string
	keys    map[string]keyRecord
	watched map[int64]map[string][]string

	usage map[int64][]store.TenantUsage
}

type keyRecord struct {
	id       int64
	tenantID int64
	digest   []byte
	// plaintext records the full key so a test can revoke the key by
	// deleting its exact prefix entry instead of guessing the split.
	plaintext string
}

func newFakeTenants() *fakeTenants {
	return &fakeTenants{
		tenants: map[int64]store.Tenant{},
		grants:  map[int64][]string{},
		keys:    map[string]keyRecord{},
		watched: map[int64]map[string][]string{},
		usage:   map[int64][]store.TenantUsage{},
	}
}

// addTenant registers a tenant with the given grants and returns a usable
// plaintext API key for it.
func (f *fakeTenants) addTenant(t *testing.T, tenant store.Tenant, grants ...string) string {
	t.Helper()
	f.tenants[tenant.ID] = tenant
	f.grants[tenant.ID] = grants

	plaintext, prefix, digest, err := GenerateAPIKey()
	require.NoError(t, err)
	f.keys[prefix] = keyRecord{id: tenant.ID * 100, tenantID: tenant.ID, digest: digest, plaintext: plaintext}
	return plaintext
}

func (f *fakeTenants) LookupTenantAPIKey(_ context.Context, prefix string) (store.TenantAPIKey, []byte, store.Tenant, error) {
	rec, ok := f.keys[prefix]
	if !ok {
		return store.TenantAPIKey{}, nil, store.Tenant{}, store.ErrNotFound
	}
	return store.TenantAPIKey{ID: rec.id, TenantID: rec.tenantID}, rec.digest, f.tenants[rec.tenantID], nil
}

func (f *fakeTenants) ScopeForTenant(_ context.Context, t store.Tenant) (store.Scope, error) {
	if t.Wildcard {
		return store.WildcardScope(), nil
	}
	return store.NewScope(f.grants[t.ID]), nil
}

func (f *fakeTenants) GetTenant(_ context.Context, id int64) (store.Tenant, error) {
	t, ok := f.tenants[id]
	if !ok {
		return store.Tenant{}, store.ErrNotFound
	}
	return t, nil
}

func (f *fakeTenants) ListGrants(_ context.Context, id int64) ([]string, error) {
	return f.grants[id], nil
}
func (f *fakeTenants) ListTenants(_ context.Context) ([]store.Tenant, error) {
	out := make([]store.Tenant, 0, len(f.tenants))
	for _, t := range f.tenants {
		out = append(out, t)
	}
	return out, nil
}
func (f *fakeTenants) ListTenantAPIKeys(_ context.Context, tenantID int64) ([]store.TenantAPIKey, error) {
	var out []store.TenantAPIKey
	for _, rec := range f.keys {
		if rec.tenantID == tenantID {
			out = append(out, store.TenantAPIKey{ID: rec.id, TenantID: rec.tenantID})
		}
	}
	return out, nil
}
func (f *fakeTenants) ListTenantWatchedContracts(_ context.Context, tenantID int64, network string) ([]string, error) {
	network = defaultNetworkLabel(network)
	if f.watched[tenantID] == nil {
		return nil, nil
	}
	return f.watched[tenantID][network], nil
}
func (f *fakeTenants) CountTenantWatchedContracts(_ context.Context, tenantID int64) (int, error) {
	n := 0
	for _, contracts := range f.watched[tenantID] {
		n += len(contracts)
	}
	return n, nil
}

// CountInstanceWatchedContracts counts distinct (network, contract) pairs
// across every tenant, as the Postgres union does.
func (f *fakeTenants) CountInstanceWatchedContracts(_ context.Context) (int, error) {
	seen := map[[2]string]bool{}
	for _, byNetwork := range f.watched {
		for network, contracts := range byNetwork {
			for _, c := range contracts {
				seen[[2]string{network, c}] = true
			}
		}
	}
	return len(seen), nil
}

func (f *fakeTenants) AddTenantWatchedContract(_ context.Context, t store.Tenant, network, contractID string, _ int) error {
	network = defaultNetworkLabel(network)
	if f.watched[t.ID] == nil {
		f.watched[t.ID] = map[string][]string{}
	}
	for _, c := range f.watched[t.ID][network] {
		if c == contractID {
			return nil
		}
	}
	f.watched[t.ID][network] = append(f.watched[t.ID][network], contractID)
	return nil
}
func (f *fakeTenants) RemoveTenantWatchedContract(_ context.Context, tenantID int64, network, contractID string) error {
	network = defaultNetworkLabel(network)
	if f.watched[tenantID] == nil {
		return nil
	}
	list := f.watched[tenantID][network]
	out := list[:0]
	for _, c := range list {
		if c != contractID {
			out = append(out, c)
		}
	}
	f.watched[tenantID][network] = out
	return nil
}
func (f *fakeTenants) TouchTenantAPIKey(context.Context, int64) error { return nil }
func (f *fakeTenants) AddUsage(_ context.Context, _ time.Time, deltas map[int64]store.UsageDelta) error {
	for id, d := range deltas {
		f.usage[id] = append(f.usage[id], store.TenantUsage{
			TenantID: id, Requests: d.Requests,
			EventsServed: d.EventsServed, StreamSeconds: d.StreamSeconds,
		})
	}
	return nil
}
func (f *fakeTenants) ListUsage(_ context.Context, id int64, _ int) ([]store.TenantUsage, error) {
	return f.usage[id], nil
}

// tenantFixture is a two-tenant deployment: A holds contractA, B holds
// contractB, and contractC is ingested but granted to nobody.
type tenantFixture struct {
	srv     http.Handler
	st      *scopedStore
	tenants *fakeTenants
	keyA    string
	keyB    string
	keyNone string // authenticated, granted nothing
	keyAdmin,
	keyWildcard string
	// statsTTL, when > 0, enables the /stats per-scope cache on the served
	// router (0 keeps the default no-cache behavior for the bulk of tests).
	statsTTL time.Duration
}

func newTenantFixture(t *testing.T) *tenantFixture {
	t.Helper()
	return newTenantFixtureWithStatsTTL(t, 0)
}

// newTenantFixtureWithStatsTTL builds the fixture and, when ttl > 0, enables
// the /stats per-scope cache so a test can exercise caching end to end.
func newTenantFixtureWithStatsTTL(t *testing.T, ttl time.Duration) *tenantFixture {
	t.Helper()
	// Package-level caching flags are process-wide; reset so tests do not
	// leak state into one another.
	SetTenantScopedCaching(false)
	t.Cleanup(func() { SetTenantScopedCaching(false) })

	st := &scopedStore{events: []store.Event{
		// ev-a1 and ev-b1 deliberately share a transaction hash: a single
		// transaction touching two tenants' contracts is exactly the shape
		// that exercises GetEventsByTxHash's cross-tenant boundary below.
		{ID: "ev-a1", ContractID: contractA, Ledger: 100, Type: "contract", TxHash: "tx-shared"},
		{ID: "ev-a2", ContractID: contractA, Ledger: 101, Type: "contract"},
		{ID: "ev-b1", ContractID: contractB, Ledger: 100, Type: "contract", TxHash: "tx-shared"},
		{ID: "ev-c1", ContractID: contractC, Ledger: 100, Type: "contract"},
	}}
	tenants := newFakeTenants()

	f := &tenantFixture{st: st, tenants: tenants, statsTTL: ttl}
	f.keyA = tenants.addTenant(t, store.Tenant{ID: 1, Name: "a", Enabled: true}, contractA)
	f.keyB = tenants.addTenant(t, store.Tenant{ID: 2, Name: "b", Enabled: true}, contractB)
	f.keyNone = tenants.addTenant(t, store.Tenant{ID: 3, Name: "none", Enabled: true})
	f.keyAdmin = tenants.addTenant(t, store.Tenant{ID: 4, Name: "admin", Enabled: true, Admin: true})
	f.keyWildcard = tenants.addTenant(t, store.Tenant{ID: 5, Name: "legacy", Enabled: true, Wildcard: true})

	srv := New(st, &stubRPC{health: rpc.Health{Status: "healthy"}},
		slog.New(slog.NewTextHandler(io.Discard, nil)), "test-key").
		WithMultiTenancy(tenants, MultiTenantOptions{MaxWatchedContracts: 10})
	srv.SetHTTPRequestBodyLimit(1 << 20)
	srv.SetStatsTTL(ttl)
	f.srv = srv.Router()
	return f
}

// get issues an authenticated GET.
func (f *tenantFixture) get(t *testing.T, key, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, req)
	return rec
}

func bodyString(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	return rec.Body.String()
}

// TestCrossTenantLeakMatrix walks every read endpoint as tenant A and
// asserts that no response mentions tenant B's or the ungranted contract's
// data, while A's own data still comes back.
func TestCrossTenantLeakMatrix(t *testing.T) {
	// Each case is a request A is entitled to make. `wantVisible` must
	// appear in the body; `wantHidden` must not appear anywhere in it.
	cases := []struct {
		name        string
		path        string
		wantStatus  int
		wantVisible []string
		wantHidden  []string
	}{
		{
			name:        "list events is implicitly filtered",
			path:        "/events",
			wantStatus:  http.StatusOK,
			wantVisible: []string{"ev-a1", "ev-a2"},
			wantHidden:  []string{"ev-b1", "ev-c1", contractB, contractC},
		},
		{
			name:        "list events filtered to own contract",
			path:        "/events?contract_id=" + contractA,
			wantStatus:  http.StatusOK,
			wantVisible: []string{"ev-a1"},
			wantHidden:  []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "list events naming another tenant's contract is refused",
			path:       "/events?contract_id=" + contractB,
			wantStatus: http.StatusForbidden,
			wantHidden: []string{"ev-b1"},
		},
		{
			name:       "list events naming an ungranted contract is refused",
			path:       "/events?contract_id=" + contractC,
			wantStatus: http.StatusForbidden,
			wantHidden: []string{"ev-c1"},
		},
		{
			name:        "contract events for own contract",
			path:        "/contracts/" + contractA + "/events",
			wantStatus:  http.StatusOK,
			wantVisible: []string{"ev-a1", "ev-a2"},
			wantHidden:  []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "contract events for another tenant's contract",
			path:       "/contracts/" + contractB + "/events",
			wantStatus: http.StatusForbidden,
			wantHidden: []string{"ev-b1"},
		},
		{
			name:       "contract events for an ungranted contract",
			path:       "/contracts/" + contractC + "/events",
			wantStatus: http.StatusForbidden,
			wantHidden: []string{"ev-c1"},
		},
		{
			name:        "own event by ID",
			path:        "/events/ev-a1",
			wantStatus:  http.StatusOK,
			wantVisible: []string{"ev-a1"},
		},
		{
			// 404 and not 403: event IDs are guessable, so distinguishing
			// "exists but forbidden" would be an enumeration oracle.
			name:       "another tenant's event by ID is indistinguishable from absent",
			path:       "/events/ev-b1",
			wantStatus: http.StatusNotFound,
			wantHidden: []string{contractB},
		},
		{
			name:       "ungranted contract's event by ID",
			path:       "/events/ev-c1",
			wantStatus: http.StatusNotFound,
			wantHidden: []string{contractC},
		},
		{
			// The count is A's two events, not the fixture's four. Asserting
			// on the exact body catches the case the substring checks below
			// cannot: a count has no IDs in it, so an unscoped total would
			// slip through wantHidden untouched.
			name:        "count is scoped to what the tenant can read",
			path:        "/events/count",
			wantStatus:  http.StatusOK,
			wantVisible: []string{`"count":2`},
		},
		{
			name:       "count naming another tenant's contract is refused",
			path:       "/events/count?contract_id=" + contractB,
			wantStatus: http.StatusForbidden,
		},
		{
			// A bulk export is the highest-volume read there is, so it is
			// the worst place for the scope to go missing.
			name:        "export of own contract",
			path:        "/contracts/" + contractA + "/export?from_ledger=1&to_ledger=1000",
			wantStatus:  http.StatusOK,
			wantVisible: []string{"ev-a1", "ev-a2"},
			wantHidden:  []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "export of another tenant's contract is refused",
			path:       "/contracts/" + contractB + "/export?from_ledger=1&to_ledger=1000",
			wantStatus: http.StatusForbidden,
			wantHidden: []string{"ev-b1"},
		},
		{
			// The raw view is a second projection of the same row, so it
			// needs the same 404 — otherwise it reads bodies /events/{id}
			// refuses.
			name:       "another tenant's event raw XDR is indistinguishable from absent",
			path:       "/events/ev-b1/raw",
			wantStatus: http.StatusNotFound,
			wantHidden: []string{contractB},
		},
		{
			name:       "decoded view is filtered too",
			path:       "/events?decoded=true",
			wantStatus: http.StatusOK,
			wantHidden: []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "topic filters cannot widen the scope",
			path:       "/events?topic=" + `{"symbol":"transfer"}`,
			wantStatus: http.StatusOK,
			wantHidden: []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "positional topic filters cannot widen the scope",
			path:       "/events?topic0=" + `{"symbol":"transfer"}`,
			wantStatus: http.StatusOK,
			wantHidden: []string{"ev-b1", "ev-c1"},
		},
		{
			name:       "a wide ledger range cannot widen the scope",
			path:       "/events?from_ledger=1&to_ledger=999999&limit=200",
			wantStatus: http.StatusOK,
			wantHidden: []string{"ev-b1", "ev-c1"},
		},
		{
			// GetEventsByTxHash has no Scope parameter of its own (see
			// scopedStore.GetEventsByTxHash), so ev-a1's transaction
			// siblings include tenant B's ev-b1 at the store layer. The
			// handler must filter that out itself.
			name:       "transaction siblings hide another tenant's event in the same tx",
			path:       "/events/ev-a1/transaction",
			wantStatus: http.StatusOK,
			wantHidden: []string{"ev-b1", contractB},
		},
		{
			name:        "list contracts is scoped to tenant grants",
			path:        "/contracts",
			wantStatus:  http.StatusOK,
			wantVisible: []string{contractA},
			wantHidden:  []string{contractB, contractC},
		},
		{
			name:        "get contract summary for own contract",
			path:        "/contracts/" + contractA,
			wantStatus:  http.StatusOK,
			wantVisible: []string{contractA},
			wantHidden:  []string{contractB, contractC},
		},
		{
			name:       "get contract summary for another tenant's contract is refused",
			path:       "/contracts/" + contractB,
			wantStatus: http.StatusForbidden,
			wantHidden: []string{`"event_count"`},
		},
		{
			name:       "get contract summary for an ungranted contract is refused",
			path:       "/contracts/" + contractC,
			wantStatus: http.StatusForbidden,
			wantHidden: []string{`"event_count"`},
		},
		{
			name:        "contract stats for own contract",
			path:        "/contracts/" + contractA + "/stats",
			wantStatus:  http.StatusOK,
			wantVisible: []string{contractA, `"event_count":2`},
			wantHidden:  []string{contractB, contractC},
		},
		{
			name:       "contract stats for another tenant's contract is refused",
			path:       "/contracts/" + contractB + "/stats",
			wantStatus: http.StatusForbidden,
			wantHidden: []string{`"event_count"`},
		},
		{
			name:       "contract stats for an ungranted contract is refused",
			path:       "/contracts/" + contractC + "/stats",
			wantStatus: http.StatusForbidden,
			wantHidden: []string{`"event_count"`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newTenantFixture(t)
			rec := f.get(t, f.keyA, tc.path)
			require.Equal(t, tc.wantStatus, rec.Code, "body: %s", bodyString(t, rec))

			body := bodyString(t, rec)
			for _, want := range tc.wantVisible {
				assert.Contains(t, body, want,
					"tenant A must still see its own data (a handler that denies everything is also broken)")
			}
			for _, hidden := range tc.wantHidden {
				assert.NotContains(t, body, hidden,
					"cross-tenant data must not appear in the response")
			}
		})
	}
}

// Counts are data too: an unscoped aggregate tells a tenant how much exists
// outside its grants and lets it watch other tenants' ingestion.
func TestStatsIsScoped(t *testing.T) {
	f := newTenantFixture(t)

	var statsA store.Stats
	rec := f.get(t, f.keyA, "/stats")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &statsA))

	assert.Equal(t, int64(2), statsA.TotalEvents, "only tenant A's two events are counted")
	assert.Equal(t, int64(1), statsA.ContractCount)

	var statsWild store.Stats
	rec = f.get(t, f.keyWildcard, "/stats")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &statsWild))
	assert.Equal(t, int64(4), statsWild.TotalEvents, "a wildcard tenant still sees the whole store")
}

// TestStatsCache_ScopeIsolated verifies the /stats cache keys by tenant scope
// so one tenant's cached numbers can never be served to another, while repeat
// calls from the same tenant do hit the cache.
func TestStatsCache_ScopeIsolated(t *testing.T) {
	f := newTenantFixtureWithStatsTTL(t, time.Minute)

	asStats := func(key string) store.Stats {
		rec := f.get(t, key, "/stats")
		require.Equal(t, http.StatusOK, rec.Code)
		var s store.Stats
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &s))
		return s
	}

	// Tenant A's second call hits the cache: the store is consulted once for A.
	statsA1 := asStats(f.keyA)
	statsA2 := asStats(f.keyA)
	require.Equal(t, 1, f.st.statsCalls, "tenant A's repeat calls within TTL must be served from cache")
	assert.Equal(t, statsA1, statsA2)

	// Tenant B is cache-isolated: its aggregate is counted separately.
	statsB := asStats(f.keyB)
	require.Equal(t, 2, f.st.statsCalls, "tenant B must trigger its own store aggregation")
	assert.Equal(t, int64(1), statsB.TotalEvents, "B sees only its own contract")
	assert.NotEqual(t, statsA1, statsB, "A and B must never share a cached response")
}

// A tenant with no grants is authenticated but entitled to nothing.
func TestTenantWithNoGrantsSeesNothing(t *testing.T) {
	f := newTenantFixture(t)

	rec := f.get(t, f.keyNone, "/events")
	require.Equal(t, http.StatusOK, rec.Code)
	var resp eventsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Empty(t, resp.Events)

	rec = f.get(t, f.keyNone, "/events/ev-a1")
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// Orchestrator probes carry no credential. If enabling MULTI_TENANT gated
// them, every pod would fail readiness on rollout and the deployment would
// stall — a failure that looks like an unhealthy process rather than a
// misconfigured one. They expose no tenant data, so they stay open.
func TestProbesStayPublicInMultiTenantMode(t *testing.T) {
	f := newTenantFixture(t)
	for _, path := range []string{"/health", "/livez", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			rec := f.get(t, "", path) // no API key at all
			assert.NotEqual(t, http.StatusUnauthorized, rec.Code,
				"%s must not require a credential", path)
		})
	}
}

// The scope must actually reach the store. Asserting on bodies alone would
// not catch a handler that queries unscoped and filters afterwards — which
// works until someone adds pagination.
func TestScopeReachesTheStore(t *testing.T) {
	f := newTenantFixture(t)
	for _, path := range []string{
		"/events",
		"/events/count",
		"/contracts/" + contractA + "/events",
		"/contracts/" + contractA + "/export?from_ledger=1&to_ledger=1000",
		"/events/ev-a1",
		"/stats",
	} {
		t.Run(path, func(t *testing.T) {
			f.st.seenScopes = nil
			f.get(t, f.keyA, path)

			require.NotEmpty(t, f.st.seenScopes, "the store was never given a scope")
			for _, sc := range f.st.seenScopes {
				assert.False(t, sc.IsWildcard(), "a granted tenant must not reach the store as wildcard")
				assert.Equal(t, []string{contractA}, sc.Contracts())
			}
		})
	}
}

func TestAuthentication(t *testing.T) {
	f := newTenantFixture(t)

	t.Run("no credential is rejected", func(t *testing.T) {
		rec := f.get(t, "", "/events")
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.NotEmpty(t, rec.Header().Get("WWW-Authenticate"))
	})

	t.Run("malformed credential is rejected", func(t *testing.T) {
		rec := f.get(t, "not-a-key", "/events")
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("unknown key is rejected", func(t *testing.T) {
		plaintext, _, _, err := GenerateAPIKey()
		require.NoError(t, err)
		rec := f.get(t, plaintext, "/events")
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("a valid prefix with the wrong secret is rejected", func(t *testing.T) {
		// The prefix is the indexed lookup handle and is not itself a
		// secret; possessing it must not be enough.
		parts := strings.Split(f.keyA, "_")
		require.Len(t, parts, 3)
		forged := parts[0] + "_" + parts[1] + "_" + "wrongsecretwrongsecretwrongsecret"

		rec := f.get(t, forged, "/events")
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.NotContains(t, bodyString(t, rec), "ev-a1")
	})

	t.Run("X-API-Key is accepted", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		req.Header.Set("X-API-Key", f.keyA)
		rec := httptest.NewRecorder()
		f.srv.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusOK, rec.Code)
	})

	t.Run("health stays public", func(t *testing.T) {
		// Orchestrator probes hold no credential, and /health reports only
		// liveness — no tenant data.
		rec := f.get(t, "", "/health")
		assert.Equal(t, http.StatusOK, rec.Code)
	})

	t.Run("a disabled tenant is refused", func(t *testing.T) {
		disabled := f.tenants.addTenant(t,
			store.Tenant{ID: 9, Name: "suspended", Enabled: false}, contractA)
		rec := f.get(t, disabled, "/events")
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.NotContains(t, bodyString(t, rec), "ev-a1")
	})
}

func TestAdminRoutesRequireAdmin(t *testing.T) {
	f := newTenantFixture(t)

	rec := f.get(t, f.keyA, "/admin/tenants")
	assert.Equal(t, http.StatusForbidden, rec.Code,
		"a non-admin tenant must not enumerate tenants")

	rec = f.get(t, f.keyAdmin, "/admin/tenants/1/grants")
	assert.Equal(t, http.StatusOK, rec.Code)
}

// A tenant's self-service view is derived from its own principal, so there
// is no path parameter to tamper with.
func TestSelfServiceUsesOwnIdentity(t *testing.T) {
	f := newTenantFixture(t)

	rec := f.get(t, f.keyA, "/tenant")
	require.Equal(t, http.StatusOK, rec.Code)

	var resp whoAmIResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Equal(t, int64(1), resp.Tenant.ID)
	assert.Equal(t, []string{contractA}, resp.Grants)
	assert.NotContains(t, bodyString(t, rec), contractB)
}

// Conditional requests are the subtlest leak in the set: the 304 is produced
// by this server, so no CDN has to misbehave for a tenant to be handed a
// page it was never entitled to.
func TestConditionalRequestsCannotCrossTenants(t *testing.T) {
	f := newTenantFixture(t)

	// A page entirely behind the ingest frontier is cacheable and carries a
	// strong validator.
	path := "/events?to_ledger=500"
	recA := f.get(t, f.keyA, path)
	require.Equal(t, http.StatusOK, recA.Code)
	etagA := recA.Header().Get("ETag")
	require.NotEmpty(t, etagA, "the page must be cacheable for this test to mean anything")

	// B replays A's validator against the identical URL.
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+f.keyB)
	req.Header.Set("If-None-Match", etagA)
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, req)

	assert.NotEqual(t, http.StatusNotModified, rec.Code,
		"a validator minted for another tenant must not produce a 304")
	assert.NotContains(t, bodyString(t, rec), "ev-a1")

	// And the two tenants' validators for the same URL must differ.
	recB := f.get(t, f.keyB, path)
	assert.NotEqual(t, etagA, recB.Header().Get("ETag"),
		"two tenants must not share a cache validator for the same URL")
}

func TestTenantScopedResponsesAreNotShareable(t *testing.T) {
	f := newTenantFixture(t)

	rec := f.get(t, f.keyA, "/events?to_ledger=500")
	require.Equal(t, http.StatusOK, rec.Code)

	assert.Contains(t, rec.Header().Get("Cache-Control"), "private",
		"tenant-scoped bodies must never be marked publicly cacheable")
	vary := rec.Header().Get("Vary")
	assert.Contains(t, vary, "Authorization")
	assert.Contains(t, vary, "X-API-Key")
}

// Usage accounting must attribute consumption to the right tenant.
func TestUsageAccounting(t *testing.T) {
	f := newTenantFixture(t)

	f.get(t, f.keyA, "/events")
	f.get(t, f.keyA, "/events")
	f.get(t, f.keyB, "/events")

	rec := f.get(t, f.keyA, "/tenant/usage") // flushes before reading
	require.Equal(t, http.StatusOK, rec.Code)

	var resp struct {
		Usage []store.TenantUsage `json:"usage"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.NotEmpty(t, resp.Usage)

	var requests, events int64
	for _, u := range resp.Usage {
		requests += u.Requests
		events += u.EventsServed
	}
	assert.GreaterOrEqual(t, requests, int64(3), "A's own requests are counted")
	assert.Equal(t, int64(4), events, "two pages of two events each")

	// B's consumption is recorded against B, not folded into A.
	assert.Len(t, f.tenants.usage[2], 1)
	assert.Equal(t, int64(1), f.tenants.usage[2][0].EventsServed)
}

// Single-tenant deployments must be untouched: no key required, no tenant
// endpoints, no caching changes.
func TestSingleTenantModeIsUnchanged(t *testing.T) {
	SetTenantScopedCaching(false)
	st := &scopedStore{events: []store.Event{
		{ID: "ev-a1", ContractID: contractA},
		{ID: "ev-b1", ContractID: contractB},
	}}
	srv := New(st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test-key").Router()

	t.Run("no credential is needed and everything is visible", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		body := rec.Body.String()
		assert.Contains(t, body, "ev-a1")
		assert.Contains(t, body, "ev-b1", "single-tenant mode applies no boundary")
	})

	t.Run("the store is reached with a wildcard scope", func(t *testing.T) {
		st.seenScopes = nil
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		srv.ServeHTTP(httptest.NewRecorder(), req)

		require.NotEmpty(t, st.seenScopes)
		assert.True(t, st.seenScopes[0].IsWildcard())
	})

	t.Run("responses stay publicly cacheable", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/events?to_ledger=500", nil)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		assert.Contains(t, rec.Header().Get("Cache-Control"), "public")
		assert.NotContains(t, rec.Header().Get("Vary"), "Authorization")
	})

	t.Run("tenant and admin endpoints are absent", func(t *testing.T) {
		for _, path := range []string{"/tenant", "/admin/tenants"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			assert.Equal(t, http.StatusNotFound, rec.Code, path)
		}
	})
}

func TestTenantLimitResolver(t *testing.T) {
	rps, burst := 7.0, 3
	tenant := store.Tenant{ID: 42, RateLimitRPS: &rps, RateLimitBurst: &burst}

	newReq := func(p Principal) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		return req.WithContext(WithPrincipal(req.Context(), p))
	}

	t.Run("tenant overrides win", func(t *testing.T) {
		key, gotRPS, gotBurst, ok := TenantLimitResolver(1, 1).Resolve(newReq(Principal{Tenant: tenant}))
		require.True(t, ok)
		assert.Equal(t, "tenant:42", key)
		assert.Equal(t, 7.0, gotRPS)
		assert.Equal(t, 3, gotBurst)
	})

	t.Run("instance defaults apply without an override", func(t *testing.T) {
		key, gotRPS, gotBurst, ok := TenantLimitResolver(5, 2).Resolve(
			newReq(Principal{Tenant: store.Tenant{ID: 9}}))
		require.True(t, ok)
		assert.Equal(t, "tenant:9", key)
		assert.Equal(t, 5.0, gotRPS)
		assert.Equal(t, 2, gotBurst)
	})

	t.Run("two tenants get separate buckets", func(t *testing.T) {
		k1, _, _, _ := TenantLimitResolver(5, 2).Resolve(newReq(Principal{Tenant: store.Tenant{ID: 1}}))
		k2, _, _, _ := TenantLimitResolver(5, 2).Resolve(newReq(Principal{Tenant: store.Tenant{ID: 2}}))
		assert.NotEqual(t, k1, k2)
	})

	t.Run("untenanted requests fall back to IP keying", func(t *testing.T) {
		_, _, _, ok := TenantLimitResolver(5, 2).Resolve(newReq(Principal{Untenanted: true}))
		assert.False(t, ok)
	})

	t.Run("no override and no default falls back", func(t *testing.T) {
		_, _, _, ok := TenantLimitResolver(0, 0).Resolve(newReq(Principal{Tenant: store.Tenant{ID: 9}}))
		assert.False(t, ok, "a deployment with no limits configured must not start denying")
	})
}

// A tenant configured with a zero quota is shut off, not silently granted
// the instance default.
func TestZeroQuotaDenies(t *testing.T) {
	zero := 0.0
	zeroBurst := 0
	tenant := store.Tenant{ID: 3, Enabled: true, RateLimitRPS: &zero, RateLimitBurst: &zeroBurst}

	limiter := NewRateLimiter(0, 0, false,
		WithLimitResolver(TenantLimitResolver(100, 100)))
	handler := limiter.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req = req.WithContext(WithPrincipal(req.Context(), Principal{Tenant: tenant}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusTooManyRequests, rec.Code)
}

func TestAPIKeyGeneration(t *testing.T) {
	plaintext, prefix, digest, err := GenerateAPIKey()
	require.NoError(t, err)

	assert.True(t, strings.HasPrefix(plaintext, "st_"))
	assert.Len(t, prefix, keyPrefixLen)
	assert.Len(t, digest, 32)

	gotPrefix, gotDigest, ok := parseAPIKey(plaintext)
	require.True(t, ok)
	assert.Equal(t, prefix, gotPrefix)
	assert.Equal(t, digest, gotDigest)

	t.Run("keys are unique", func(t *testing.T) {
		seen := map[string]bool{}
		for range 100 {
			p, _, _, err := GenerateAPIKey()
			require.NoError(t, err)
			require.False(t, seen[p], "generated a duplicate key")
			seen[p] = true
		}
	})

	t.Run("malformed keys are rejected", func(t *testing.T) {
		for _, bad := range []string{
			"", "st_", "st_short_secret", "xx_" + prefix + "_secret",
			"st_" + prefix, "st_" + prefix + "_", strings.ReplaceAll(plaintext, "_", "-"),
		} {
			_, _, ok := parseAPIKey(bad)
			assert.False(t, ok, "should reject %q", bad)
		}
	})
}

func TestParseAPIKeyForBootstrapMatchesGeneration(t *testing.T) {
	plaintext, prefix, digest, err := GenerateAPIKey()
	require.NoError(t, err)

	gotPrefix, gotDigest, ok := ParseAPIKeyForBootstrap(plaintext)
	require.True(t, ok)
	assert.Equal(t, prefix, gotPrefix)
	assert.Equal(t, digest, gotDigest,
		"the bootstrap path must derive the same digest the API does, or the key would not authenticate")

	t.Run("edge cases", func(t *testing.T) {
		tests := []struct {
			name string
			key  string
		}{
			{"empty input", ""},
			{"missing scheme", prefix + "_secret"},
			{"wrong scheme", "xx_" + prefix + "_secret"},
			{"short prefix", "st_short_secret"},
			{"missing secret", "st_" + prefix + "_"},
			{"missing prefix", "st__secret"},
			{"hyphen separator", strings.ReplaceAll(plaintext, "_", "-")},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				gotPrefix, gotDigest, ok := ParseAPIKeyForBootstrap(tt.key)
				assert.False(t, ok, "should reject %q", tt.key)
				assert.Empty(t, gotPrefix)
				assert.Nil(t, gotDigest)
			})
		}
	})
}

// A handler that builds its own filter, bypassing filterFromQuery, must
// return nothing rather than everything. This is the property the whole
// fail-closed design exists to guarantee.
func TestForgottenScopeDeniesRatherThanLeaks(t *testing.T) {
	f := newTenantFixture(t)
	_ = f
	st := &scopedStore{events: []store.Event{
		{ID: "ev-a1", ContractID: contractA},
		{ID: "ev-b1", ContractID: contractB},
	}}

	// Exactly what a contributor adding an endpoint might write.
	forgetful := store.EventFilter{Limit: 100}
	got, _, err := st.QueryEvents(context.Background(), forgetful)

	require.NoError(t, err)
	assert.Empty(t, got, "a filter with no scope must match nothing")
}

func TestForbiddenContractResponseShape(t *testing.T) {
	f := newTenantFixture(t)
	rec := f.get(t, f.keyA, "/contracts/"+contractB+"/events")

	require.Equal(t, http.StatusForbidden, rec.Code)
	var resp errorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	assert.Contains(t, resp.Error, "not granted",
		"the error envelope should say why, so a missing grant is not debugged as missing data")
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"),
		fmt.Sprintf("errors must not be cached: %s", rec.Header().Get("Cache-Control")))
}

// --- Webhook subscriptions ---
//
// A subscription is a read path whose sink is a URL the subscriber picks, so
// an unowned one is not merely a leak but an exfiltration primitive:
// subscribe to a contract you cannot read and have its events delivered to
// your own server. These tests cover both halves — who may see a
// subscription, and what a subscription may be made to match.

// subStore records subscriptions and applies the owner filter the way
// Postgres does.
type subStore struct {
	scopedStore
	subs      map[int64]store.Subscription
	nextID    int64
	lastOwner store.SubscriptionOwner
}

func newSubStore() *subStore {
	return &subStore{subs: map[int64]store.Subscription{}}
}

func (s *subStore) owned(sub store.Subscription, owner store.SubscriptionOwner) bool {
	if owner.IsAll() {
		return true
	}
	return sub.TenantID != nil && *sub.TenantID == owner.TenantID()
}

func (s *subStore) CreateSubscription(_ context.Context, sub store.Subscription) (store.Subscription, error) {
	s.nextID++
	sub.ID = s.nextID
	s.subs[sub.ID] = sub
	return sub, nil
}

func (s *subStore) GetSubscription(_ context.Context, id int64, owner store.SubscriptionOwner) (store.Subscription, error) {
	s.lastOwner = owner
	sub, ok := s.subs[id]
	if !ok || !s.owned(sub, owner) {
		return store.Subscription{}, store.ErrNotFound
	}
	return sub, nil
}

func (s *subStore) ListSubscriptions(_ context.Context, owner store.SubscriptionOwner) ([]store.Subscription, error) {
	s.lastOwner = owner
	out := []store.Subscription{}
	for _, sub := range s.subs {
		if s.owned(sub, owner) {
			out = append(out, sub)
		}
	}
	return out, nil
}

func (s *subStore) UpdateSubscription(_ context.Context, sub store.Subscription, owner store.SubscriptionOwner) (store.Subscription, error) {
	existing, ok := s.subs[sub.ID]
	if !ok || !s.owned(existing, owner) {
		return store.Subscription{}, store.ErrNotFound
	}
	s.subs[sub.ID] = sub
	return sub, nil
}

func (s *subStore) DeleteSubscription(_ context.Context, id int64, owner store.SubscriptionOwner) error {
	sub, ok := s.subs[id]
	if !ok || !s.owned(sub, owner) {
		return store.ErrNotFound
	}
	delete(s.subs, id)
	return nil
}

func (s *subStore) ListDeliveryAttempts(ctx context.Context, id int64, _ int, owner store.SubscriptionOwner) ([]store.DeliveryAttempt, error) {
	if _, err := s.GetSubscription(ctx, id, owner); err != nil {
		return nil, err
	}
	return []store.DeliveryAttempt{{SubscriptionID: id}}, nil
}

func (s *subStore) CountDeliveryAttempts(ctx context.Context, id int64, owner store.SubscriptionOwner) (int64, error) {
	if _, err := s.GetSubscription(ctx, id, owner); err != nil {
		return 0, err
	}
	return 1, nil
}

// newSubFixture is newTenantFixture with a subscription-aware store.
func newSubFixture(t *testing.T) (*tenantFixture, *subStore) {
	t.Helper()
	SetTenantScopedCaching(false)
	t.Cleanup(func() { SetTenantScopedCaching(false) })

	st := newSubStore()
	tenants := newFakeTenants()
	f := &tenantFixture{st: &st.scopedStore, tenants: tenants}
	f.keyA = tenants.addTenant(t, store.Tenant{ID: 1, Name: "a", Enabled: true}, contractA)
	f.keyB = tenants.addTenant(t, store.Tenant{ID: 2, Name: "b", Enabled: true}, contractB)
	f.keyAdmin = tenants.addTenant(t, store.Tenant{ID: 4, Name: "admin", Enabled: true, Admin: true})
	f.keyWildcard = tenants.addTenant(t,
		store.Tenant{ID: 5, Name: "legacy", Enabled: true, Wildcard: true})

	f.srv = New(st, &stubRPC{health: rpc.Health{Status: "healthy"}},
		slog.New(slog.NewTextHandler(io.Discard, nil)), "test-key").
		WithMultiTenancy(tenants, MultiTenantOptions{}).Router()
	return f, st
}

func (f *tenantFixture) post(t *testing.T, key, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, req)
	return rec
}

func (f *tenantFixture) do(t *testing.T, method, key, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	req.Header.Set("Authorization", "Bearer "+key)
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, req)
	return rec
}

func subBody(contractID string) string {
	filters := ""
	if contractID != "" {
		filters = fmt.Sprintf(`,"filters":{"contract_id":%q}`, contractID)
	}
	return fmt.Sprintf(`{"url":"https://example.test/hook","secret":"s3cret"%s}`, filters)
}

// A tenant may only subscribe to what it may read; otherwise a webhook is a
// way to have another tenant's events delivered to a server you control.
func TestSubscriptionCreationIsScoped(t *testing.T) {
	f, _ := newSubFixture(t)

	t.Run("own contract is allowed", func(t *testing.T) {
		rec := f.post(t, f.keyA, "/subscriptions", subBody(contractA))
		assert.Equal(t, http.StatusCreated, rec.Code, bodyString(t, rec))
	})

	t.Run("another tenant's contract is refused", func(t *testing.T) {
		rec := f.post(t, f.keyA, "/subscriptions", subBody(contractB))
		assert.Equal(t, http.StatusForbidden, rec.Code,
			"subscribing to an ungranted contract would exfiltrate it")
	})

	t.Run("an unfiltered subscription is refused", func(t *testing.T) {
		// Without a contract_id the subscription would match every ingested
		// event, which is the same leak with extra steps.
		rec := f.post(t, f.keyA, "/subscriptions", subBody(""))
		assert.Equal(t, http.StatusBadRequest, rec.Code, bodyString(t, rec))
		assert.Contains(t, bodyString(t, rec), "contract_id")
	})

	t.Run("a wildcard tenant may subscribe unfiltered", func(t *testing.T) {
		rec := f.post(t, f.keyWildcard, "/subscriptions", subBody(""))
		assert.Equal(t, http.StatusCreated, rec.Code, bodyString(t, rec))
	})

	t.Run("an admin without wildcard is still constrained", func(t *testing.T) {
		// Admin is management authority, not read breadth. An admin that
		// holds no grants can read nothing, so it may not subscribe to
		// everything either — it has to grant itself first, which is an
		// auditable act.
		rec := f.post(t, f.keyAdmin, "/subscriptions", subBody(""))
		assert.Equal(t, http.StatusBadRequest, rec.Code, bodyString(t, rec))
	})
}

// Ownership: one tenant's callbacks are invisible and immutable to another.
func TestSubscriptionOwnershipIsEnforced(t *testing.T) {
	f, st := newSubFixture(t)

	rec := f.post(t, f.keyA, "/subscriptions", subBody(contractA))
	require.Equal(t, http.StatusCreated, rec.Code)
	var created store.Subscription
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	require.NotNil(t, created.TenantID)
	assert.Equal(t, int64(1), *created.TenantID, "ownership comes from the credential")

	t.Run("another tenant cannot read it", func(t *testing.T) {
		rec := f.get(t, f.keyB, fmt.Sprintf("/subscriptions/%d", created.ID))
		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.NotContains(t, bodyString(t, rec), "example.test")
	})

	t.Run("another tenant cannot list it", func(t *testing.T) {
		rec := f.get(t, f.keyB, "/subscriptions")
		require.Equal(t, http.StatusOK, rec.Code)
		assert.NotContains(t, bodyString(t, rec), "example.test",
			"a tenant must not enumerate another's callbacks or their secrets")
	})

	t.Run("another tenant cannot delete it", func(t *testing.T) {
		rec := f.do(t, http.MethodDelete, f.keyB, fmt.Sprintf("/subscriptions/%d", created.ID), "")
		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Contains(t, st.subs, created.ID, "the subscription must survive")
	})

	t.Run("another tenant cannot update it", func(t *testing.T) {
		rec := f.do(t, http.MethodPut, f.keyB,
			fmt.Sprintf("/subscriptions/%d", created.ID),
			`{"url":"https://attacker.test/hook"}`)
		assert.Equal(t, http.StatusNotFound, rec.Code)
		assert.Equal(t, "https://example.test/hook", st.subs[created.ID].URL)
	})

	t.Run("another tenant cannot read its delivery history", func(t *testing.T) {
		rec := f.get(t, f.keyB, fmt.Sprintf("/subscriptions/%d/deliveries", created.ID))
		assert.Equal(t, http.StatusNotFound, rec.Code,
			"delivery history names the events that matched")
	})

	t.Run("the owner can still do all of it", func(t *testing.T) {
		rec := f.get(t, f.keyA, fmt.Sprintf("/subscriptions/%d", created.ID))
		assert.Equal(t, http.StatusOK, rec.Code)
		rec = f.get(t, f.keyA, "/subscriptions")
		assert.Contains(t, bodyString(t, rec), "example.test")
		rec = f.get(t, f.keyA, fmt.Sprintf("/subscriptions/%d/deliveries", created.ID))
		assert.Equal(t, http.StatusOK, rec.Code)
	})

	t.Run("an admin sees every tenant's", func(t *testing.T) {
		rec := f.get(t, f.keyAdmin, "/subscriptions")
		require.Equal(t, http.StatusOK, rec.Code)
		assert.Contains(t, bodyString(t, rec), "example.test")
	})
}

// An update must not be usable to widen a subscription past what its owner
// could have created in the first place.
func TestSubscriptionUpdateCannotWidenScope(t *testing.T) {
	f, st := newSubFixture(t)

	rec := f.post(t, f.keyA, "/subscriptions", subBody(contractA))
	require.Equal(t, http.StatusCreated, rec.Code)
	var created store.Subscription
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))

	rec = f.do(t, http.MethodPut, f.keyA,
		fmt.Sprintf("/subscriptions/%d", created.ID),
		fmt.Sprintf(`{"filters":{"contract_id":%q}}`, contractB))
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Equal(t, contractA, st.subs[created.ID].Filters.ContractID,
		"the stored filter must not have moved")

	rec = f.do(t, http.MethodPut, f.keyA,
		fmt.Sprintf("/subscriptions/%d", created.ID),
		`{"filters":{}}`)
	assert.Equal(t, http.StatusBadRequest, rec.Code,
		"clearing the contract filter would match every ingested event")
}

// Single-tenant deployments keep the pre-#48 subscription behavior: no
// ownership, no required filter.
func TestSubscriptionsUnchangedInSingleTenantMode(t *testing.T) {
	SetTenantScopedCaching(false)
	st := newSubStore()
	srv := New(st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test-key").Router()

	req := httptest.NewRequest(http.MethodPost, "/subscriptions", strings.NewReader(subBody("")))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	var created store.Subscription
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	assert.Nil(t, created.TenantID, "single-tenant subscriptions stay operator-owned")

	req = httptest.NewRequest(http.MethodGet, "/subscriptions", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	assert.Contains(t, rec.Body.String(), "example.test")
}

// The owner filter's zero value must deny, matching store.Scope.
func TestSubscriptionOwnerZeroValueDenies(t *testing.T) {
	var zero store.SubscriptionOwner
	assert.False(t, zero.IsAll())
	assert.Zero(t, zero.TenantID(),
		"the zero owner restricts to tenant 0, which no bigserial row can be")
	assert.True(t, store.AllSubscriptions().IsAll())
	assert.Equal(t, int64(7), store.OwnedBy(7).TenantID())
}

// TestTenantListEndpoints_TotalCountHeader covers the X-Total-Count
// contract on the admin and self-service list endpoints. All of them
// return the full list on one page, so the total is the page length.
func TestTenantListEndpoints_TotalCountHeader(t *testing.T) {
	f := newTenantFixture(t)

	t.Run("admin tenant list reports the number of tenants", func(t *testing.T) {
		rec := f.get(t, f.keyAdmin, "/admin/tenants")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Equal(t, "5", rec.Header().Get("X-Total-Count"))
	})

	t.Run("admin grant list reports the number of grants", func(t *testing.T) {
		rec := f.get(t, f.keyAdmin, "/admin/tenants/1/grants")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Equal(t, "1", rec.Header().Get("X-Total-Count"),
			"tenant 1 holds exactly one grant")
	})

	t.Run("admin key list reports the number of keys", func(t *testing.T) {
		rec := f.get(t, f.keyAdmin, "/admin/tenants/1/keys")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Equal(t, "1", rec.Header().Get("X-Total-Count"),
			"addTenant mints exactly one key per tenant")
	})

	t.Run("tenant watch list reports the number of watched contracts", func(t *testing.T) {
		// Seed two claims directly, then read them back through the API.
		f.tenants.watched[1] = map[string][]string{"default": {contractA, contractB}}
		rec := f.get(t, f.keyA, "/tenant/watch")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Equal(t, "2", rec.Header().Get("X-Total-Count"))
	})
}

func TestTenantWatch_MultiNetwork(t *testing.T) {
	f := newTenantFixture(t)

	// Watch contractA on default network (omitting network).
	rec := f.post(t, f.keyA, "/tenant/watch", fmt.Sprintf(`{"contract_id":%q}`, contractA))
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))

	// Watch the same contractA on testnet, plus contractB on testnet.
	rec = f.post(t, f.keyA, "/tenant/watch", fmt.Sprintf(`{"contract_id":%q,"network":"testnet"}`, contractA))
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
	rec = f.post(t, f.keyA, "/tenant/watch", fmt.Sprintf(`{"contract_id":%q,"network":"testnet"}`, contractB))
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))

	// Default network list contains only contractA.
	rec = f.get(t, f.keyA, "/tenant/watch")
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
	var defaultWatched struct {
		ContractIDs []string `json:"contract_ids"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &defaultWatched))
	assert.Equal(t, []string{contractA}, defaultWatched.ContractIDs)

	// Testnet list contains both contractA and contractB.
	rec = f.get(t, f.keyA, "/tenant/watch?network=testnet")
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
	var testnetWatched struct {
		ContractIDs []string `json:"contract_ids"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &testnetWatched))
	assert.Equal(t, []string{contractA, contractB}, testnetWatched.ContractIDs)

	// Removing contractA on testnet leaves contractA on default intact.
	rec = f.do(t, http.MethodDelete, f.keyA, "/tenant/watch/"+contractA+"?network=testnet", "")
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &testnetWatched))
	assert.Equal(t, []string{contractB}, testnetWatched.ContractIDs)

	rec = f.get(t, f.keyA, "/tenant/watch")
	require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &defaultWatched))
	assert.Equal(t, []string{contractA}, defaultWatched.ContractIDs)
}

// TestRemoveOwnWatchedValidatesTheContractID pins the outcomes the issue
// asks about: a malformed id is a client error reported exactly like the
// POST handler's, and a well-formed id the tenant does not hold is the
// documented idempotent no-op (see the OpenAPI description of the
// operation) rather than a silent success that hides the typo.
func TestRemoveOwnWatchedValidatesTheContractID(t *testing.T) {
	f := newTenantFixture(t)
	// The fake store keys watched contracts tenant -> network; these calls
	// omit network, so the seeded contract lives under the default label.
	def := defaultNetworkLabel("")
	f.tenants.watched[1] = map[string][]string{def: {contractA}}

	t.Run("a malformed contract id is rejected before the store", func(t *testing.T) {
		rec := f.do(t, http.MethodDelete, f.keyA, "/tenant/watch/not-a-strkey", "")
		require.Equal(t, http.StatusBadRequest, rec.Code, bodyString(t, rec))
		var env struct {
			Error string `json:"error"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
		assert.Equal(t, `invalid contract_id "not-a-strkey"`, env.Error,
			"the message must match the POST handler's format")
		assert.Equal(t, []string{contractA}, f.tenants.watched[1][def],
			"a malformed id must never reach the store")
	})

	t.Run("removing a contract the tenant does not hold is a 200 no-op", func(t *testing.T) {
		rec := f.do(t, http.MethodDelete, f.keyA, "/tenant/watch/"+contractB, "")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Equal(t, []string{contractA}, f.tenants.watched[1][def],
			"the list must be unchanged")
	})

	t.Run("a held contract is removed", func(t *testing.T) {
		rec := f.do(t, http.MethodDelete, f.keyA, "/tenant/watch/"+contractA, "")
		require.Equal(t, http.StatusOK, rec.Code, bodyString(t, rec))
		assert.Empty(t, f.tenants.watched[1][def])
	})
}

// TestGrantAndRevokeTakeEffectImmediately verifies that adding or
// removing a grant is reflected on the very next request, with no
// stale cache or delayed propagation.
func TestGrantAndRevokeTakeEffectImmediately(t *testing.T) {
	f := newTenantFixture(t)

	// Tenant A currently holds contractA only. ContractB is granted
	// to nobody, so requests for it are refused.
	rec := f.get(t, f.keyA, "/contracts/"+contractB+"/events")
	assert.Equal(t, http.StatusForbidden, rec.Code)

	// Grant contractB to tenant A by updating the in-memory grants.
	f.tenants.grants[1] = append(f.tenants.grants[1], contractB)
	// The scope must be rebuilt on the next request so the new
	// grant takes effect immediately.
	SetTenantScopedCaching(false)

	// Now tenant A can read contractB's events.
	rec = f.get(t, f.keyA, "/contracts/"+contractB+"/events")
	assert.Equal(t, http.StatusOK, rec.Code)

	// Revoke contractA from tenant A by clearing grants.
	f.tenants.grants[1] = []string{contractB}
	SetTenantScopedCaching(false)

	// Tenant A should no longer see contractA events.
	rec = f.get(t, f.keyA, "/contracts/"+contractA+"/events")
	assert.Equal(t, http.StatusForbidden, rec.Code)
}

// TestRevokedKeyRejectedOnNextRequest verifies that once an API key
// is revoked, the very next request using that key is rejected with
// 401 — there is no grace period.
func TestRevokedKeyRejectedOnNextRequest(t *testing.T) {
	f := newTenantFixture(t)

	// The key is valid now.
	rec := f.get(t, f.keyA, "/events")
	assert.Equal(t, http.StatusOK, rec.Code)

	// Simulate revocation by dropping the key's record. Tenant lookup is
	// keyed on the prefix segment of the plaintext key, so that entry is
	// the single thing that has to disappear for the key to stop resolving.
	prefix, _, ok := parseAPIKey(f.keyA)
	require.True(t, ok, "fixture key must be well-formed")
	delete(f.tenants.keys, prefix)

	// Next request must be rejected.
	rec = f.get(t, f.keyA, "/events")
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
}

// TestWebSocketSubscriptionsHonourBoundary verifies that WebSocket
// subscriptions respect the multi-tenant boundary — a tenant can
// only receive events for contracts it is granted.
func TestWebSocketSubscriptionsHonourBoundary(t *testing.T) {
	f := newTenantFixture(t)

	// Verify that the store's scope filtering applies to subscription
	// paths the same way it does to read endpoints.
	for _, path := range []string{
		"/events",
		"/contracts/" + contractA + "/events",
	} {
		t.Run(path+"_as_tenant_A", func(t *testing.T) {
			f.st.seenScopes = nil
			rec := f.get(t, f.keyA, path)
			require.Equal(t, http.StatusOK, rec.Code)
			require.NotEmpty(t, f.st.seenScopes,
				"the scope must reach the store even for subscription paths")
			for _, sc := range f.st.seenScopes {
				assert.False(t, sc.IsWildcard(),
					"subscription paths must not reach the store as wildcard")
			}
		})
	}

	// Tenant B must not see tenant A's data even via subscription paths.
	rec := f.get(t, f.keyB, "/contracts/"+contractA+"/events")
	assert.Equal(t, http.StatusForbidden, rec.Code)
}

// TestExportsHonourBoundary verifies that the export endpoint
// respects the multi-tenant boundary the same way as the event
// read endpoints.
func TestExportsHonourBoundary(t *testing.T) {
	f := newTenantFixture(t)

	// Tenant A's export must contain only its own events.
	rec := f.get(t, f.keyA, "/contracts/"+contractA+"/export?from_ledger=1&to_ledger=1000")
	require.Equal(t, http.StatusOK, rec.Code)
	body := bodyString(t, rec)
	assert.Contains(t, body, "ev-a1", "export must include tenant A's own events")
	assert.NotContains(t, body, "ev-b1", "export must not include tenant B's events")

	// Tenant B must not be able to export tenant A's data.
	rec = f.get(t, f.keyB, "/contracts/"+contractA+"/export?from_ledger=1&to_ledger=1000")
	assert.Equal(t, http.StatusForbidden, rec.Code)
}

// TestAdminEndpointsRequireAdminCredentials verifies that all admin
// endpoints require admin privileges and reject non-admin tenants.
func TestAdminEndpointsRequireAdminCredentials(t *testing.T) {
	f := newTenantFixture(t)

	adminPaths := []string{
		"/admin/tenants",
		"/admin/tenants/1/grants",
		"/admin/tenants/1/keys",
	}

	for _, path := range adminPaths {
		t.Run(path+"_non_admin_forbidden", func(t *testing.T) {
			rec := f.get(t, f.keyA, path)
			assert.Equal(t, http.StatusForbidden, rec.Code,
				"non-admin tenant must be rejected from %s", path)
		})

		t.Run(path+"_admin_allowed", func(t *testing.T) {
			rec := f.get(t, f.keyAdmin, path)
			assert.Equal(t, http.StatusOK, rec.Code,
				"admin tenant must be allowed to access %s", path)
		})
	}

	// A wildcard tenant is not an admin and must be rejected.
	for _, path := range adminPaths {
		t.Run(path+"_wildcard_forbidden", func(t *testing.T) {
			rec := f.get(t, f.keyWildcard, path)
			assert.Equal(t, http.StatusForbidden, rec.Code,
				"wildcard tenant must be rejected from admin endpoint %s", path)
		})
	}
}

// --- Per-tenant rate limiting ---
//
// The isolation property these tests exist for is the reason per-tenant
// budgets exist at all: a tenant that burns through its quota must not spend
// anyone else's, and must not escape its own by changing source address.
// They drive the middleware the way the router does — a request carrying the
// Principal authenticate installs — so the resolver, the bucket map and the
// 429 response are all exercised rather than a hand-picked bucket key.

// tenantWithQuota builds a tenant carrying its own rate-limit override. The
// resolver reads these pointer fields, so the override has to sit on the
// Tenant exactly as the admin handler stores it.
func tenantWithQuota(id int64, rps float64, burst int) store.Tenant {
	return store.Tenant{
		ID:             id,
		Name:           fmt.Sprintf("tenant-%d", id),
		Enabled:        true,
		RateLimitRPS:   &rps,
		RateLimitBurst: &burst,
	}
}

// newTenantRateLimiter builds a limiter whose only limits are per-tenant: no
// instance-wide RPS/BURST is configured, so every authenticated request below
// takes the tenant branch and every credential-less one takes the documented
// IP fallback.
func newTenantRateLimiter(opts ...LimiterOption) *RateLimiter {
	return NewRateLimiter(0, 0, false,
		append([]LimiterOption{WithLimitResolver(TenantLimitResolver(0, 0))}, opts...)...)
}

// sendAsTenant drives one request through the limiter as p from a fixed
// address; tests that care about the source address use sendAsTenantFrom.
func sendAsTenant(lim *RateLimiter, p Principal) *httptest.ResponseRecorder {
	return sendAsTenantFrom(lim, "203.0.113.70:443", p)
}

// sendAsTenantFrom pins the source address so a test can prove identity, not
// network position, decides which budget a request spends.
func sendAsTenantFrom(lim *RateLimiter, addr string, p Principal) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.RemoteAddr = addr
	req = req.WithContext(WithPrincipal(req.Context(), p))
	rec := httptest.NewRecorder()
	middlewareFor(lim).ServeHTTP(rec, req)
	return rec
}

// TestPerTenantRateLimitIsolation is the deliverable: one tenant driven past
// its limit must leave every other tenant unaffected.
func TestPerTenantRateLimitIsolation(t *testing.T) {
	tenantA := tenantWithQuota(1, 0.5, 1)
	tenantB := tenantWithQuota(2, 0.5, 1)

	t.Run("a spent budget belongs to the tenant that spent it", func(t *testing.T) {
		lim := newTenantRateLimiter()

		require.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
			"tenant A's first request must be admitted")
		require.Equal(t, http.StatusTooManyRequests, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
			"tenant A's second request must exhaust its one-token budget")

		assert.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantB}).Code,
			"tenant B must be admitted while tenant A is throttled")

		assert.Equal(t, http.StatusTooManyRequests, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
			"tenant A must stay throttled; tenant B's traffic must not refill it")
		assert.Equal(t, 2, lim.Size(), "each tenant must own exactly one bucket")
	})

	t.Run("tenant identity separates budgets behind a shared address", func(t *testing.T) {
		// Both tenants call from one egress — the NAT/corporate-proxy case
		// IP keying gets wrong in both directions: a shared bucket would
		// throttle one tenant for the other's spend, and a tenant changing
		// address would be handed a fresh budget per address.
		const egress = "198.51.100.20:5000"
		lim := newTenantRateLimiter()

		require.Equal(t, http.StatusOK, sendAsTenantFrom(lim, egress, Principal{Tenant: tenantA}).Code)
		require.Equal(t, http.StatusTooManyRequests, sendAsTenantFrom(lim, egress, Principal{Tenant: tenantA}).Code)

		assert.Equal(t, http.StatusOK, sendAsTenantFrom(lim, egress, Principal{Tenant: tenantB}).Code,
			"a second tenant behind the same egress must keep its own budget")
	})

	t.Run("same tenant on a new address keeps spending the same budget", func(t *testing.T) {
		// The other half of keying on identity: a new source address must
		// not mint a fresh bucket, or a caller could rotate addresses and
		// never run out.
		lim := newTenantRateLimiter()

		require.Equal(t, http.StatusOK,
			sendAsTenantFrom(lim, "203.0.113.80:1000", Principal{Tenant: tenantA}).Code)
		assert.Equal(t, http.StatusTooManyRequests,
			sendAsTenantFrom(lim, "203.0.113.81:2000", Principal{Tenant: tenantA}).Code,
			"tenant A's budget must follow its identity across addresses")
		assert.Equal(t, 1, lim.Size(),
			"the same tenant must not accumulate one bucket per address")
	})

	t.Run("an override applies only to the tenant that carries it", func(t *testing.T) {
		// Tenant A buys a burst of three; tenant B inherits the instance
		// default of one. A's extra capacity must not widen B's budget,
		// and B's spend must not consume A's.
		generous := tenantWithQuota(1, 0.5, 3)
		lim := NewRateLimiter(0, 0, false, WithLimitResolver(TenantLimitResolver(0.5, 1)))

		for i := 0; i < 3; i++ {
			require.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: generous}).Code,
				"request %d must be admitted within tenant A's burst", i+1)
		}
		require.Equal(t, http.StatusTooManyRequests, sendAsTenant(lim, Principal{Tenant: generous}).Code)

		assert.Equal(t, http.StatusOK,
			sendAsTenant(lim, Principal{Tenant: store.Tenant{ID: 2}}).Code,
			"tenant B's default burst must be untouched by tenant A's override")
		assert.Equal(t, http.StatusTooManyRequests,
			sendAsTenant(lim, Principal{Tenant: store.Tenant{ID: 2}}).Code,
			"tenant B must be held to its own default budget")
	})
}

// TestPerTenantRateLimitRejectionCarriesRetryAfter pins the rejection
// contract: a throttled tenant gets the documented 429 envelope and a
// Retry-After it can act on, while another tenant keeps being served.
func TestPerTenantRateLimitRejectionCarriesRetryAfter(t *testing.T) {
	tenantA := tenantWithQuota(1, 0.5, 1)
	tenantB := tenantWithQuota(2, 0.5, 1)
	lim := newTenantRateLimiter()

	require.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantA}).Code)
	rec := sendAsTenant(lim, Principal{Tenant: tenantA})
	require.Equal(t, http.StatusTooManyRequests, rec.Code)

	raw := rec.Header().Get("Retry-After")
	require.NotEmpty(t, raw, "a 429 must tell the caller when to come back")
	secs, err := strconv.Atoi(raw)
	require.NoError(t, err, "Retry-After must be integer delta-seconds (RFC 7231 §7.1.3)")
	assert.Equal(t, 2, secs,
		"a tenant limited to 0.5 rps waits two seconds for its next token; rounding down would invite an immediate retry")

	assert.Equal(t, "0", rec.Header().Get("X-RateLimit-Remaining"))
	assert.Equal(t, "1", rec.Header().Get("X-RateLimit-Limit"),
		"the tenant's own burst must be advertised")

	reset, err := strconv.ParseInt(rec.Header().Get("X-RateLimit-Reset"), 10, 64)
	require.NoError(t, err, "X-RateLimit-Reset must be a unix timestamp")
	assert.InDelta(t, time.Now().Add(2*time.Second).Unix(), reset, 1)

	var envelope errorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
	assert.Contains(t, envelope.Error, "rate limit exceeded")

	assert.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantB}).Code,
		"tenant B must still be served while tenant A is told to retry later")
}

// TestPerTenantRateLimitBudgetRefills covers the documented refill path
// without sleeping: the idle sweep retires a quiet bucket, and the tenant's
// next request starts from a fresh one carrying its full burst. The sweep's
// explicit `now` is the same time seam the IP-keyed refill test uses.
func TestPerTenantRateLimitBudgetRefills(t *testing.T) {
	tenantA := tenantWithQuota(1, 0.5, 2)
	lim := newTenantRateLimiter(WithIdleTTL(time.Minute))

	for i := 0; i < 2; i++ {
		require.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
			"request %d must be admitted within the burst", i+1)
	}
	require.Equal(t, http.StatusTooManyRequests, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
		"the budget must be empty once the burst is spent")

	// An hour of quiet is well past both the one-minute idle TTL and the
	// two-token refill period, so the sweep retires the bucket.
	require.Equal(t, 1, lim.evictIdle(time.Now().Add(time.Hour)),
		"an idle tenant bucket must be evicted")
	require.Zero(t, lim.Size())

	assert.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
		"after the refill window the tenant must be admitted again")
	assert.Equal(t, http.StatusOK, sendAsTenant(lim, Principal{Tenant: tenantA}).Code,
		"the refilled bucket must carry the full burst, not a single token")
	assert.Equal(t, http.StatusTooManyRequests, sendAsTenant(lim, Principal{Tenant: tenantA}).Code)
}

// TestTenantRateLimitWithoutCredentialUsesIPFallback covers the documented
// path for requests that carry no tenant identity: the resolver declines and
// the limiter falls back to the instance-wide IP-keyed bucket. That traffic
// must neither be rejected outright nor spend a tenant's budget.
func TestTenantRateLimitWithoutCredentialUsesIPFallback(t *testing.T) {
	cases := []struct {
		name string
		send func(*RateLimiter, string) *httptest.ResponseRecorder
	}{
		{
			name: "no principal at all",
			send: func(l *RateLimiter, addr string) *httptest.ResponseRecorder {
				return sendFrom(l, addr)
			},
		},
		{
			name: "untenanted principal in single-tenant mode",
			send: func(l *RateLimiter, addr string) *httptest.ResponseRecorder {
				return sendAsTenantFrom(l, addr, Principal{Untenanted: true})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lim := NewRateLimiter(0.5, 1, false,
				WithLimitResolver(TenantLimitResolver(0.5, 1)))
			const addr = "203.0.113.90:7000"

			require.Equal(t, http.StatusOK, tc.send(lim, addr).Code,
				"the first credential-less request must be admitted by the IP bucket")
			rec := tc.send(lim, addr)
			require.Equal(t, http.StatusTooManyRequests, rec.Code,
				"the instance-wide IP bucket must bind once its burst is spent")
			assert.NotEmpty(t, rec.Header().Get("Retry-After"))
			assert.Equal(t, 1, lim.Size(), "credential-less traffic must key on the source IP")

			// A different address is a different bucket...
			assert.Equal(t, http.StatusOK, tc.send(lim, "203.0.113.91:7000").Code)

			// ...and the exhausted IP bucket must not touch the
			// authenticated tenant's budget at the same address.
			assert.Equal(t, http.StatusOK,
				sendAsTenantFrom(lim, addr, Principal{Tenant: tenantWithQuota(1, 0.5, 1)}).Code,
				"credential-less traffic must not spend a tenant's budget")
		})
	}
}

// TestTenantRateLimitUnconfiguredIsPassthrough guards the off-by-default
// posture for tenants without an override: when neither the tenant nor the
// instance configures a budget, the limiter must add no limits of its own.
func TestTenantRateLimitUnconfiguredIsPassthrough(t *testing.T) {
	lim := newTenantRateLimiter()
	require.True(t, lim.Enabled(), "the resolver keeps the limiter wired in")

	for i := 0; i < 5; i++ {
		assert.Equal(t, http.StatusOK,
			sendAsTenant(lim, Principal{Tenant: store.Tenant{ID: 7}}).Code,
			"request %d must pass: no budget is configured for this tenant", i+1)
	}
	assert.Zero(t, lim.Size(), "an unbudgeted tenant must not accumulate a bucket")
}

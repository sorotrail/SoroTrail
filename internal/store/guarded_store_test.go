package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/metrics"
)

type testGuardedStore struct {
	Store
	queryCalls int
}

func (s *testGuardedStore) QueryEvents(ctx context.Context, f EventFilter) ([]Event, string, error) {
	s.queryCalls++
	<-ctx.Done()
	return nil, "", ctx.Err()
}

func TestGuardedStore_EnforcesContextTimeout(t *testing.T) {
	base := &testGuardedStore{}
	guarded := NewGuardedStore(base, GuardedStoreOptions{Timeout: 10 * time.Millisecond, SlowQueryThreshold: time.Millisecond, Logger: slog.New(slog.NewTextHandler(&strings.Builder{}, nil))})

	_, _, err := guarded.QueryEvents(context.Background(), EventFilter{})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 1, base.queryCalls)
}

func TestGuardedStore_LogsSlowQueries(t *testing.T) {
	var buf strings.Builder
	base := &testGuardedStore{}
	guarded := NewGuardedStore(base, GuardedStoreOptions{Timeout: 50 * time.Millisecond, SlowQueryThreshold: 1 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(&buf, nil))})

	_, _, err := guarded.QueryEvents(context.Background(), EventFilter{})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, buf.String(), "slow store query")
}

// errorStore is a stub that returns errors for every method so we can
// verify the query-error counter increments independently of the
// slow-query threshold.
type errorStore struct {
	Store
	err error
}

func (s *errorStore) Ping(ctx context.Context) error { return s.err }
func (s *errorStore) QueryEvents(ctx context.Context, f EventFilter) ([]Event, string, error) {
	return nil, "", s.err
}
func (s *errorStore) GetEvent(ctx context.Context, id string, sc Scope) (Event, error) {
	return Event{}, s.err
}
func (s *errorStore) EventExists(ctx context.Context, id string, sc Scope) (bool, error) {
	return false, s.err
}
func (s *errorStore) Stats(ctx context.Context, sc Scope) (Stats, error) { return Stats{}, s.err }

func TestGuardedStore_CountsQueryErrors(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(s Store) // runs queries that should fail
		expect uint64
	}{
		{
			name:   "no errors",
			setup:  func(s Store) {},
			expect: 0,
		},
		{
			name: "single QueryEvents error",
			setup: func(s Store) {
				_, _, _ = s.QueryEvents(context.Background(), EventFilter{})
			},
			expect: 1,
		},
		{
			name: "errors from multiple methods accumulate",
			setup: func(s Store) {
				_, _, _ = s.QueryEvents(context.Background(), EventFilter{})
				_, _ = s.GetEvent(context.Background(), "e1", WildcardScope())
				_, _ = s.EventExists(context.Background(), "e2", WildcardScope())
				_ = s.Ping(context.Background())
			},
			expect: 4,
		},
		{
			name: "Stats call error counted once via logSlowQuery",
			setup: func(s Store) {
				_, _ = s.Stats(context.Background(), WildcardScope())
			},
			expect: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := &errorStore{err: assert.AnError}
			guarded := NewGuardedStore(base, GuardedStoreOptions{
				Timeout:            time.Second,
				SlowQueryThreshold: time.Hour,
				Logger:             slog.New(slog.NewTextHandler(&strings.Builder{}, nil)),
			})

			tt.setup(guarded)

			// Now read back the counter through Stats().  The underlying
			// errorStore.Stats() also returns an error so this call itself
			// will increment the counter by one — account for it.
			stats, err := guarded.Stats(context.Background(), WildcardScope())
			require.Error(t, err)
			assert.Equal(t, tt.expect+1, stats.QueryErrors)
		})
	}
}

func (m *errorStore) GetContractSummary(context.Context, string) (ContractSummary, error) {
	return ContractSummary{}, nil
}
func (m *errorStore) ContractEventTypeCounts(context.Context, string) ([]ContractEventTypeCount, error) {
	return nil, nil
}

func (m *errorStore) ListContracts(context.Context, ContractsFilter) ([]ContractSummary, string, error) {
	return nil, "", nil
}
func (m *errorStore) CountContracts(context.Context, ContractsFilter) (int64, error) { return 0, nil }
func (m *errorStore) DeadLetterEvent(context.Context, DeadLetterInput) (DeadLetter, error) {
	return DeadLetter{}, nil
}
func (m *errorStore) ListDeadLetters(context.Context, string, int, string) ([]DeadLetter, string, error) {
	return nil, "", nil
}
func (m *errorStore) GetDeadLetter(context.Context, int64) (DeadLetter, error) {
	return DeadLetter{}, ErrNotFound
}
func (m *errorStore) DeleteDeadLetter(context.Context, int64) error { return nil }

// metricsOKStore and metricsFailStore give the metrics test one operation
// that succeeds and one that fails without needing to implement all 60-odd
// Store methods by hand.
type metricsOKStore struct{ Store }

func (metricsOKStore) Ping(context.Context) error { return nil }

type metricsFailStore struct{ Store }

func (metricsFailStore) Ping(context.Context) error { return errors.New("boom") }

// metricsCancelledStore returns context.Canceled to simulate a client disconnect.
type metricsCancelledStore struct{ Store }

func (metricsCancelledStore) Ping(context.Context) error { return context.Canceled }
func (metricsCancelledStore) Stats(_ context.Context, _ Scope) (Stats, error) {
	return Stats{}, nil
}

// metricsDeadlineStore returns context.DeadlineExceeded to simulate a timeout.
type metricsDeadlineStore struct{ Store }

func (metricsDeadlineStore) Ping(context.Context) error { return context.DeadlineExceeded }
func (metricsDeadlineStore) Stats(_ context.Context, _ Scope) (Stats, error) {
	return Stats{}, nil
}

// TestGuardedStore_RecordsOperationOutcomes asserts that a wrapped operation
// records a duration and an outcome, and that failures are counted separately
// from successes. The operation label is the Store method name, so cardinality
// stays bounded to the interface's method set rather than growing with data.
func TestGuardedStore_RecordsOperationOutcomes(t *testing.T) {
	opts := GuardedStoreOptions{
		Timeout:            time.Second,
		SlowQueryThreshold: time.Hour,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	successBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "success"))
	errorBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "error"))

	ok := NewGuardedStore(metricsOKStore{}, opts)
	require.NoError(t, ok.Ping(context.Background()))

	bad := NewGuardedStore(metricsFailStore{}, opts)
	require.Error(t, bad.Ping(context.Background()))

	assert.Equal(t, successBefore+1,
		testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "success")),
		"a successful operation must increment the success outcome")
	assert.Equal(t, errorBefore+1,
		testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "error")),
		"a failing operation must increment the error outcome, separately from success")
}

// TestGuardedStore_CancellationNotCountedAsError verifies that a cancelled
// query (context.Canceled or context.DeadlineExceeded) is recorded with
// outcome="cancelled", not "error", and does not increment queryErrors.
// A client disconnect or request timeout is not a server fault and must
// not pollute the error rate or burn error budget.
func TestGuardedStore_CancellationNotCountedAsError(t *testing.T) {
	opts := GuardedStoreOptions{
		Timeout:            time.Second,
		SlowQueryThreshold: time.Hour,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	tests := []struct {
		name  string
		store Store
		want  error
	}{
		{"context.Canceled", metricsCancelledStore{}, context.Canceled},
		{"context.DeadlineExceeded", metricsDeadlineStore{}, context.DeadlineExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cancelledBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "cancelled"))
			errorBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "error"))

			g := NewGuardedStore(tt.store, opts)
			err := g.Ping(context.Background())
			require.ErrorIs(t, err, tt.want)

			assert.Equal(t, cancelledBefore+1,
				testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "cancelled")),
				"a cancelled operation must increment the cancelled outcome")
			assert.Equal(t, errorBefore,
				testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.Ping", "error")),
				"a cancelled operation must NOT increment the error outcome")

			// Verify the internal queryErrors counter is not incremented by
			// reading it back through Stats (which reports queryErrors directly).
			stats, statsErr := g.Stats(context.Background(), WildcardScope())
			require.NoError(t, statsErr)
			assert.Equal(t, uint64(0), stats.QueryErrors,
				"cancelled queries must not appear in QueryErrors")
		})
	}
}

// TestGuardedStore_CancellationNotCountedInQueryErrors verifies that
// context.Canceled returned by a store method does not increment queryErrors.
func TestGuardedStore_CancellationNotCountedInQueryErrors(t *testing.T) {
	opts := GuardedStoreOptions{
		Timeout:            time.Second,
		SlowQueryThreshold: time.Hour,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	g := NewGuardedStore(metricsCancelledStore{}, opts)

	err := g.Ping(context.Background())
	require.ErrorIs(t, err, context.Canceled)

	stats, err := g.Stats(context.Background(), WildcardScope())
	require.NoError(t, err)
	assert.Equal(t, uint64(0), stats.QueryErrors,
		"a cancelled query must not increment the QueryErrors counter")
}

// TestGuardedStore_OwnTimeoutIsStillAnError verifies that a query cut off by
// the guarded store's own server-side timeout is not mistaken for a caller
// cancellation: the deadline is the server's bound on a query, so hitting it
// is a server fault and must stay on the error outcome.
func TestGuardedStore_OwnTimeoutIsStillAnError(t *testing.T) {
	errorBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.QueryEvents", "error"))
	cancelledBefore := testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.QueryEvents", "cancelled"))

	g := NewGuardedStore(&testGuardedStore{}, GuardedStoreOptions{
		Timeout:            10 * time.Millisecond,
		SlowQueryThreshold: time.Hour,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	_, _, err := g.QueryEvents(context.Background(), EventFilter{})
	require.ErrorIs(t, err, context.DeadlineExceeded)

	assert.Equal(t, errorBefore+1,
		testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.QueryEvents", "error")),
		"hitting the guarded store's own timeout must count as an error")
	assert.Equal(t, cancelledBefore,
		testutil.ToFloat64(metrics.DBOperationsTotal.WithLabelValues("store.QueryEvents", "cancelled")),
		"hitting the guarded store's own timeout is not a caller cancellation")
}

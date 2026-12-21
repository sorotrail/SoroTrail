package horizon

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntervalLimiter_Wait covers the happy paths of intervalLimiter.Wait:
// no configured interval means no wait, the first call is immediate, and a
// call that arrives inside the interval blocks until the interval has passed.
func TestIntervalLimiter_Wait(t *testing.T) {
	const interval = 40 * time.Millisecond

	tests := []struct {
		name     string
		interval time.Duration
		// calls is the number of sequential Wait calls made on a fresh limiter.
		calls int
		// wantMinElapsed is the lower bound for the total time all calls take.
		wantMinElapsed time.Duration
	}{
		{
			name:     "zero interval never waits",
			interval: 0,
			calls:    3,
		},
		{
			name:     "negative interval never waits",
			interval: -time.Second,
			calls:    3,
		},
		{
			name:     "the first call is immediate",
			interval: interval,
			calls:    1,
		},
		{
			name:           "later calls are spaced by the interval",
			interval:       interval,
			calls:          2,
			wantMinElapsed: interval,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := newIntervalLimiter(tc.interval)
			start := time.Now()
			for i := 0; i < tc.calls; i++ {
				require.NoError(t, l.Wait(context.Background()))
			}
			assert.GreaterOrEqual(t, time.Since(start), tc.wantMinElapsed)
		})
	}
}

// TestIntervalLimiter_Wait_NilLimiterIsANoOp covers the nil-receiver error
// guard in Wait: a client without a limiter must not panic or block.
func TestIntervalLimiter_Wait_NilLimiterIsANoOp(t *testing.T) {
	var l *intervalLimiter
	require.NoError(t, l.Wait(context.Background()))
}

// TestIntervalLimiter_Wait_ContextCanceled covers the error path: a call that
// has to wait returns the context error as soon as the context is canceled.
func TestIntervalLimiter_Wait_ContextCanceled(t *testing.T) {
	l := newIntervalLimiter(time.Hour)
	require.NoError(t, l.Wait(context.Background()), "the first call must not wait")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := l.Wait(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), time.Second, "a canceled context must not sleep")
}

// TestIntervalLimiter_Wait_DeadlineExceeded covers the second error path: an
// expired deadline is reported instead of waiting for the full interval.
func TestIntervalLimiter_Wait_DeadlineExceeded(t *testing.T) {
	l := newIntervalLimiter(time.Hour)
	require.NoError(t, l.Wait(context.Background()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := l.Wait(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

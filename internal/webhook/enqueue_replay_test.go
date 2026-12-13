package webhook

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/store"
)

func TestEnqueueReplay(t *testing.T) {
	origTimestamp := time.Date(2026, 7, 24, 15, 30, 0, 0, time.UTC)
	sub := store.Subscription{ID: 42, URL: "https://receiver.example/hook", Secret: "s3cret", Enabled: true}
	ev := testEvent("00001073741824-0000000007")

	tests := []struct {
		name    string
		prefill int
		wantOK  bool
		wantLen int
	}{
		{
			name:    "enqueues replay when the worker queue has capacity",
			wantOK:  true,
			wantLen: 1,
		},
		{
			name:    "drops replay and logs a warning when the worker queue is full",
			prefill: WorkerQueueSize,
			wantOK:  false,
			wantLen: WorkerQueueSize,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			n := NewNotifier(nil, log)

			for i := 0; i < tc.prefill; i++ {
				n.queue <- deliveryTask{}
			}

			got := n.EnqueueReplay(sub, ev, origTimestamp)
			require.Equal(t, tc.wantOK, got)
			require.Len(t, n.queue, tc.wantLen)

			if !tc.wantOK {
				assert.Contains(t, logs.String(), "webhook delivery queue full; dropping replay")
				assert.Contains(t, logs.String(), ev.ID)
				assert.Contains(t, logs.String(), "subscription_id=42")
				return
			}

			task := <-n.queue
			assert.Equal(t, sub, task.Subscription)
			assert.Equal(t, ev, task.Event)
			assert.Equal(t, origTimestamp, task.OriginalTimestamp,
				"replay must preserve the original delivery timestamp")
			assert.Equal(t, "sub-42:00001073741824-0000000007",
				IdempotencyKey(task.Subscription.ID, task.Event.ID))
		})
	}
}

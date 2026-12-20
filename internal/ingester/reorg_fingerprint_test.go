package ingester

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/sorotrail/sorotrail/internal/store"
)

func fingerprintEvent(id string, ledger int64) store.Event {
	return store.Event{
		ID:               id,
		ContractID:       "CABC",
		Ledger:           ledger,
		Type:             "contract",
		TxHash:           "tx-" + id,
		TxIndex:          1,
		OpIndex:          0,
		InSuccessfulCall: true,
		Topics:           json.RawMessage(`["a"]`),
		Value:            json.RawMessage(`{"amount":"1"}`),
	}
}

// TestComputeLedgerFingerprint covers the happy path: the digest is stable
// for the same ledger, independent of the order of the input events, and
// changes when any canonical field changes.
func TestComputeLedgerFingerprint(t *testing.T) {
	events := []store.Event{
		fingerprintEvent("b", 10),
		fingerprintEvent("a", 10),
		fingerprintEvent("c", 10),
	}
	reordered := []store.Event{events[2], events[0], events[1]}

	fp := ComputeLedgerFingerprint(10, events)

	assert.Len(t, fp, 64, "a SHA-256 digest encodes to 64 hex characters")
	assert.Equal(t, fp, ComputeLedgerFingerprint(10, events), "the digest must be deterministic")
	assert.Equal(t, fp, ComputeLedgerFingerprint(10, reordered), "the digest must not depend on input order")

	changed := append([]store.Event(nil), events...)
	changed[0].Value = json.RawMessage(`{"amount":"2"}`)
	assert.NotEqual(t, fp, ComputeLedgerFingerprint(10, changed),
		"a changed event value must change the digest")

	renamed := append([]store.Event(nil), events...)
	renamed[0].ID = "renamed"
	assert.NotEqual(t, fp, ComputeLedgerFingerprint(10, renamed),
		"a changed event ID must change the digest")
}

// TestComputeLedgerFingerprint_FiltersToLedger covers the boundary paths: only
// events of the requested ledger are hashed, and an empty event set still
// produces a stable, non-empty digest instead of an error.
func TestComputeLedgerFingerprint_FiltersToLedger(t *testing.T) {
	events := []store.Event{
		fingerprintEvent("b", 10),
		fingerprintEvent("a", 10),
		fingerprintEvent("z", 11),
	}

	onlyLedger10 := []store.Event{events[0], events[1]}
	assert.Equal(t, ComputeLedgerFingerprint(10, onlyLedger10), ComputeLedgerFingerprint(10, events),
		"events from other ledgers must be ignored")

	empty := ComputeLedgerFingerprint(10, nil)
	assert.Len(t, empty, 64)
	assert.Equal(t, empty, ComputeLedgerFingerprint(10, []store.Event{}),
		"an empty event set must hash deterministically")
	assert.NotEqual(t, empty, ComputeLedgerFingerprint(10, onlyLedger10),
		"the event count is part of the digest")
	assert.NotEqual(t, empty, ComputeLedgerFingerprint(11, nil),
		"the ledger number is part of the digest")
}

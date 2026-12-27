package main

import "testing"

func TestDemoEnv(t *testing.T) {
	retained := demoEnv(demoStartLedger)
	if retained["WATCHED_CONTRACTS"] != demoContract || retained["START_LEDGER"] == "" {
		t.Fatalf("retained demo ledger: want the demo contract watched, got %v", retained)
	}

	expired := demoEnv(demoStartLedger + 1)
	if _, watching := expired["WATCHED_CONTRACTS"]; watching {
		t.Fatalf("expired demo ledger: want live ingestion, got %v", expired)
	}
}

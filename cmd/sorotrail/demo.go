package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/sorotrail/sorotrail/internal/rpc"
)

// The demo asset (TRAIL) contract on testnet, and the ledger it was deployed
// in. See the "Verify it on testnet" section of the README for the
// transactions that emitted its events.
const (
	demoContract    = "CCYM4EB2MUU6UWSS737K47EOAXCUF334UPWDBKEKKNR35PAV7GSLTCQH"
	demoStartLedger = 6474466
	demoRPCURL      = "https://soroban-testnet.stellar.org"
	demoAddr        = "127.0.0.1:8080"
)

// demoEnv returns the settings the demo starts with, given the oldest ledger
// the RPC still retains. While the demo contract's events are retained it is
// watched from its deploy ledger. After that the RPC can no longer return
// them, so the demo indexes live testnet events instead.
func demoEnv(oldestLedger uint32) map[string]string {
	env := map[string]string{
		"NETWORK":      "testnet",
		"RPC_URL":      demoRPCURL,
		"DATABASE_URL": "sqlite:./sorotrail-demo.db",
		"HTTP_ADDR":    demoAddr,
	}
	if oldestLedger <= demoStartLedger {
		env["WATCHED_CONTRACTS"] = demoContract
		env["START_LEDGER"] = fmt.Sprint(demoStartLedger)
	} else {
		env["RETENTION_LEDGERS"] = "500"
	}
	return env
}

// runDemo starts the indexer and API with no setup: SQLite storage and public
// testnet. Variables already set in the environment take precedence.
func runDemo() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	health, err := rpc.NewHTTPClient(demoRPCURL).GetHealth(ctx)
	if err != nil {
		return fmt.Errorf("demo: reaching testnet RPC: %w", err)
	}

	env := demoEnv(health.OldestLedger)
	for k, v := range env {
		if _, set := os.LookupEnv(k); !set {
			if err := os.Setenv(k, v); err != nil {
				return err
			}
		}
	}

	base := "http://" + os.Getenv("HTTP_ADDR")
	if _, watching := env["WATCHED_CONTRACTS"]; watching {
		fmt.Printf("SoroTrail demo: indexing testnet contract %s\n", demoContract)
		fmt.Printf("  events:  %s/events?contract_id=%s\n", base, demoContract)
	} else {
		fmt.Println("SoroTrail demo: the RPC no longer retains the demo contract's events, indexing live testnet events instead")
		fmt.Printf("  events:  %s/events?order=desc&limit=10\n", base)
	}
	fmt.Printf("  stats:   %s/stats\n  API UI:  %s/docs\n\n", base, base)
	return run()
}

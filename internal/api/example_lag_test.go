package api

import (
	"context"
	"fmt"
	"time"
)

type exampleFixedLedgerProvider struct{ head uint32 }

func (p exampleFixedLedgerProvider) GetLatestLedger(context.Context) (uint32, error) {
	return p.head, nil
}

func ExampleNewLagTracker() {
	tracker := NewLagTracker(exampleFixedLedgerProvider{head: 120}, time.Minute)
	lag, err := tracker.Lag(context.Background(), 100)
	fmt.Println(lag, err)
	// Output: 20 <nil>
}

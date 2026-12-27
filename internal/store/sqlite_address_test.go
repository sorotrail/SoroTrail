package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestSQLiteAddressSummaryAndTypeFilter(t *testing.T) {
	ctx := context.Background()
	s := newSQLiteStore(t)
	const addr = "GCSNTOEEAKGEKQS66OVRXSKGPJYL6MFFUQAJ2HY2KGZOSFUK4UTW6YGR"

	if _, err := s.GetAddressSummary(ctx, addr); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown address: want ErrNotFound, got %v", err)
	}

	ev := Event{
		ID: "0027807636908986368-0000000000", Network: "testnet", ContractID: "CCYM4EB2MUU6UWSS737K47EOAXCUF334UPWDBKEKKNR35PAV7GSLTCQH",
		Ledger: 10, Type: "contract", TxHash: "aa", CreatedAt: time.Now().UTC(),
		Topics: json.RawMessage(`[{"symbol":"mint"}]`), Value: json.RawMessage(`{"i128":"1"}`),
	}
	if _, err := s.UpsertEvents(ctx, []Event{ev}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertAddressRefs(ctx, []AddressRef{{Address: addr, EventID: ev.ID, Role: "topic[1]"}}); err != nil {
		t.Fatal(err)
	}

	sum, err := s.GetAddressSummary(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	if sum.EventCount != 1 || sum.FirstSeenLedger != 10 || !reflect.DeepEqual(sum.DistinctContracts, []string{ev.ContractID}) {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	got, _, err := s.QueryAddressEvents(ctx, addr, EventFilter{Types: []string{"contract"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("type filter: want 1 event, got %d", len(got))
	}
}

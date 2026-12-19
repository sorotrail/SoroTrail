package api_test

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/sorotrail/sorotrail/internal/api"
	"github.com/sorotrail/sorotrail/internal/store"
)

func ExamplePrincipalFrom() {
	_, ok := api.PrincipalFrom(context.Background())
	fmt.Println("present:", ok)
	// Output:
	// present: false
}

func ExampleResolveAuth() {
	req, _ := http.NewRequest(http.MethodGet, "https://example.com/v1/events", nil)
	_, err := api.ResolveAuth(req, nil)
	fmt.Println("has error:", err != nil)
	// Output:
	// has error: true
}

func ExampleNewAuthCache() {
	cache := api.NewAuthCache(5 * time.Minute)
	_, _, _, _, ok := cache.GetTenantAuth("st_live_prefix", time.Now())
	fmt.Println("hit:", ok)
	// Output:
	// hit: false
}

func ExampleNewBroker() {
	broker := api.NewBroker()

	ch, cancel := broker.Subscribe(store.EventFilter{})
	defer cancel()

	broker.Publish([]store.Event{{ID: "evt-1"}})
	ev := <-ch
	fmt.Println("event id:", ev.ID)
	// Output:
	// event id: evt-1
}

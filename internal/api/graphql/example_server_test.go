package graphql

import (
	"fmt"
	"io"
	"log/slog"

	"github.com/sorotrail/sorotrail/internal/api"
)

func ExampleWithAPIKey() {
	h := &Handler{}
	WithAPIKey("demo-key")(h)
	fmt.Println(h.getAPIKey())
	// Output: demo-key
}

func ExampleWithPersistedOperationsFile() {
	h := &Handler{}
	WithPersistedOperationsFile("/tmp/persisted-operations.json")(h)
	fmt.Println(h.manifestFile)
	// Output: /tmp/persisted-operations.json
}

func ExampleNew() {
	h, err := New(api.ServerDeps{Store: &stubStore{}}, slog.New(slog.NewTextHandler(io.Discard, nil)), false)
	fmt.Println(err == nil && h != nil)
	// Output: true
}

func ExampleNewSubscriptionManager() {
	sm := NewSubscriptionManager(10, 2, nil)
	err := sm.Acquire("tenant-a")
	fmt.Println(err)
	sm.Release("tenant-a")
	// Output: <nil>
}

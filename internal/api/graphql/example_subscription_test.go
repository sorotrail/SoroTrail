package graphql

import (
	"context"
	"fmt"
	"sync"

	"github.com/sorotrail/sorotrail/internal/broadcast"
)

func ExampleAssertSubscriptionTenant() {
	event := map[string]any{"tenantId": "tenant-a", "type": "transfer"}
	fmt.Println(AssertSubscriptionTenant(event, "tenant-a"))
	fmt.Println(AssertSubscriptionTenant(event, "tenant-b"))
	// Output:
	// true
	// false
}

func ExampleCheckSubscriptionQueryCost() {
	err := CheckSubscriptionQueryCost(`{ events { edges { node { id } } } }`, nil, 1000)
	fmt.Println(err)
	// Output: <nil>
}

func ExampleRunSubscriptionStream() {
	ctx, cancel := context.WithCancel(context.Background())
	sm := NewSubscriptionManager(10, 10, nil)
	broker := broadcast.NewBroker(4)
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		_ = RunSubscriptionStream(ctx, sm, "tenant-a", nil, broker, func(msg any) error {
			once.Do(func() {
				fmt.Println(msg)
				cancel()
			})
			return nil
		})
	}()
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				broker.Publish(context.Background(), broadcast.Message{TenantID: "tenant-a", Payload: "event"})
			}
		}
	}()
	<-done
	fmt.Println("stream closed")
	// Output:
	// event
	// stream closed
}

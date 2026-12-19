package graphql

import (
	"context"
	"encoding/json"
	"fmt"
)

// RegisterRoute adds a top-level Query field. A query that selects the field
// calls the function with the active Resolver and the field's arguments.
func ExampleRegisterRoute() {
	prev := currentResolver()
	UseResolver(&Resolver{})
	defer UseResolver(prev)

	RegisterRoute("Query", "exampleGreeting", func(_ *Resolver, _ context.Context, _ json.RawMessage, _ map[string]any) (any, error) {
		return "hello from a registered route", nil
	})
	// Keep the example's field out of the dispatch table used by the other tests.
	defer func() {
		dispatcher.Lock()
		delete(dispatcher.routes, "Query:exampleGreeting")
		dispatcher.Unlock()
	}()

	resp, err := executeOperation(context.Background(), &GraphQLRequest{Query: "{ exampleGreeting }"})
	fmt.Println(resp.Data["exampleGreeting"], err)
	// Output: hello from a registered route <nil>
}

// UseResolver sets the Resolver that every registered route receives, for
// example to swap in a test double at runtime.
func ExampleUseResolver() {
	prev := currentResolver()
	defer UseResolver(prev)

	r := &Resolver{}
	UseResolver(r)
	fmt.Println(currentResolver() == r)
	// Output: true
}

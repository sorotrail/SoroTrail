package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/sorotrail/sorotrail/internal/store"
)

func ExampleGenerateAPIKey() {
	plaintext, prefix, digest, err := GenerateAPIKey()
	fmt.Println(err == nil, strings.HasPrefix(plaintext, "st_"+prefix+"_"), len(digest))
	// Output: true true 32
}

func ExampleParseAPIKeyForBootstrap() {
	plaintext, expectedPrefix, _, _ := GenerateAPIKey()
	prefix, digest, ok := ParseAPIKeyForBootstrap(plaintext)
	fmt.Println(ok, prefix == expectedPrefix, len(digest))
	// Output: true true 32
}

func ExampleWithPrincipal() {
	ctx := WithPrincipal(context.Background(), Principal{
		Tenant: store.Tenant{ID: 42, Name: "acme"},
	})
	p, ok := PrincipalFrom(ctx)
	fmt.Println(ok, p.Tenant.ID, p.Tenant.Name)
	// Output: true 42 acme
}

func ExampleTenantLimitResolver() {
	resolver := TenantLimitResolver(100, 200)
	ctx := WithPrincipal(context.Background(), Principal{
		Tenant: store.Tenant{ID: 7},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/events", nil)
	key, rps, burst, ok := resolver.Resolve(req)
	fmt.Println(key, rps, burst, ok)
	// Output: tenant:7 100 200 true
}

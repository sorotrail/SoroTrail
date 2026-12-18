package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
)

func ExampleSetMaxSparseFilterLedgerSpan() {
	SetMaxSparseFilterLedgerSpan(1000)
	defer SetMaxSparseFilterLedgerSpan(0)
	fmt.Println(MaxSparseFilterLedgerSpan())
	// Output: 1000
}

func ExampleMaxSparseFilterLedgerSpan() {
	SetMaxSparseFilterLedgerSpan(500)
	defer SetMaxSparseFilterLedgerSpan(0)
	fmt.Println(MaxSparseFilterLedgerSpan())
	// Output: 500
}

func ExampleSetTenantScopedCaching() {
	SetTenantScopedCaching(true)
	defer SetTenantScopedCaching(false)
	fmt.Println(tenantScoped.Load())
	// Output: true
}

func ExampleFilterFromQuery() {
	req := httptest.NewRequest(http.MethodGet, "/events?from_ledger=100&to_ledger=200&type=contract", nil)
	filter, err := FilterFromQuery(req)
	fmt.Println(err)
	fmt.Println(filter.FromLedger, filter.ToLedger, filter.Types)
	// Output:
	// <nil>
	// 100 200 [contract]
}

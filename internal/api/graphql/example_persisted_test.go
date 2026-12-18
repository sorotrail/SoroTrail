package graphql

import "fmt"

func ExampleComputePersistedID() {
	id := ComputePersistedID(`{ contracts { totalCount } }`)
	fmt.Println(len(id))
	// Output: 64
}

func ExampleValidatePersistedDocument() {
	op, err := ValidatePersistedDocument("", `query Contract($id: ID!) { contract(id: $id) { contractId } }`)
	fmt.Println(err, op.OperationName)
	// Output: <nil> Contract
}

func ExampleNewPersistedRegistry() {
	reg := NewPersistedRegistry()
	query := `{ contracts { totalCount } }`
	op, err := reg.Register("", query)
	fmt.Println(err, reg.Count(), op.ID == ComputePersistedID(query))
	// Output: <nil> 1 true
}

func ExampleWithAllowlistOnly() {
	h := &Handler{}
	WithAllowlistOnly(true)(h)
	fmt.Println(h.AllowlistOnly())
	// Output: true
}

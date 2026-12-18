package graphql

import (
	"fmt"

	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"
)

func ExampleCheckDepth() {
	doc, err := parser.ParseQuery(&ast.Source{Name: "example", Input: `{ events { edges { node { id } } } }`})
	if err != nil {
		fmt.Println("parse error:", err)
		return
	}
	if err := CheckDepth(doc.Operations[0]); err != nil {
		fmt.Println("rejected:", err)
		return
	}
	fmt.Println("within depth limit")
	// Output: within depth limit
}

func ExampleCheckComplexity() {
	doc, err := parser.ParseQuery(&ast.Source{Name: "example", Input: `{ events { edges { node { id } } pageInfo { hasNextPage } } }`})
	if err != nil {
		fmt.Println("parse error:", err)
		return
	}
	if err := CheckComplexity(doc.Operations[0]); err != nil {
		fmt.Println("rejected:", err)
		return
	}
	fmt.Println("within complexity limit")
	// Output: within complexity limit
}

func ExampleCheckComplexityWithVariables() {
	doc, err := parser.ParseQuery(&ast.Source{Name: "example", Input: `query Events($first: Int) { events(first: $first) { edges { node { id } } } }`})
	if err != nil {
		fmt.Println("parse error:", err)
		return
	}
	if err := CheckComplexityWithVariables(doc.Operations[0], map[string]any{"first": 100}); err != nil {
		fmt.Println("rejected:", err)
		return
	}
	fmt.Println("within complexity limit")
	// Output: within complexity limit
}

func ExampleEstimateQueryCost() {
	cost := EstimateQueryCost(`{ events { edges { node { id } } } }`, nil)
	fmt.Println(cost > 0)
	// Output: true
}

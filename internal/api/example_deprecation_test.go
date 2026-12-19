package api

import (
	"fmt"
	"net/http"
)

func ExampleDefaultDeprecationPolicy() {
	policy, err := DefaultDeprecationPolicy()
	fmt.Println("loaded:", err == nil, "policy ready:", policy != nil)
	// Output: loaded: true policy ready: true
}

func ExampleParseOpenAPIDeprecations() {
	const spec = `{
  "paths": {
    "/events": {
      "get": {
        "deprecated": true,
        "x-sunset-date": "2026-09-01",
        "x-deprecation-replacement": "/events/aggregate",
        "x-deprecation-notice": "Use /events/aggregate instead."
      }
    }
  }
}`

	policy, err := ParseOpenAPIDeprecations([]byte(spec))
	if err != nil {
		fmt.Println("parse error:", err)
		return
	}

	dep, ok := policy.Lookup(http.MethodGet, "/events")
	fmt.Println(ok)
	fmt.Println(dep.Notice)
	fmt.Println(dep.SunsetHeader)
	fmt.Println(dep.SuccessorLink)
	// Output:
	// true
	// Use /events/aggregate instead.
	// Tue, 01 Sep 2026 00:00:00 GMT
	// </events/aggregate>; rel="successor-version"
}

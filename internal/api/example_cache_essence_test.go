package api

import "fmt"

func ExampleSetCachePrivate() {
	SetCachePrivate(true)
	defer SetCachePrivate(false)
	fmt.Println(cachePrivate.Load())
	// Output: true
}

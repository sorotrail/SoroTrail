package api

import (
	"context"
	"fmt"
)

func ExampleRecordQueryDuration() {
	RecordQueryDuration(context.Background(), 42)
	fmt.Println("recorded")
	// Output: recorded
}

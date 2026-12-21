package main

import (
	"bytes"
	"fmt"
	"strings"
	"time"
)

func ExampleWithProgressWriter() {
	var buf bytes.Buffer

	p := NewProgress("backfill", time.Hour, WithProgressWriter(&buf))
	p.SetTotal(100)
	p.Tick(100)
	p.Report(true)

	// Drop the timing tail so the example output stays stable.
	summary := strings.TrimSpace(buf.String())
	summary = summary[:strings.Index(summary, "  rate")]
	fmt.Println(summary)
	// Output: backfill completed: 100 processed
}

package docs

import "fmt"

func ExampleStorageGBForEvents() {
	gb := StorageGBForEvents(1_000_000)
	fmt.Printf("%.2f GB\n", gb)
	// Output:
	// 0.45 GB
}

func ExamplePartitionCount() {
	count := PartitionCount(1, 250_000, DefaultPartitionSpan)
	fmt.Println(count)
	// Output:
	// 3
}

func ExamplePartitionWallClockDuration() {
	d := PartitionWallClockDuration(DefaultPartitionSpan)
	fmt.Println(d)
	// Output:
	// 168h0m0s
}

func ExampleSizingModel() {
	res := SizingModel(1000, 30, 50)
	fmt.Printf("CPU=%d RAM=%.1fGB Storage=%.2fGB Batch=%d\n",
		res.RequiredCPU, res.RequiredRAMGB, res.RequiredStorageGB, res.RecommendedBatchSize)
	// Output:
	// CPU=2 RAM=4.0GB Storage=15.16GB Batch=1000
}

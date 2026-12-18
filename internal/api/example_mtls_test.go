package api

import (
	"context"
	"fmt"
)

func ExampleWithClientCertIdentity() {
	ctx := WithClientCertIdentity(context.Background(), ClientCertIdentity{SubjectCN: "client-a"})
	id, ok := ClientCertIdentityFrom(ctx)
	fmt.Println(ok, id.SubjectCN)
	// Output: true client-a
}

func ExampleClientCertIdentityFrom() {
	ctx := WithClientCertIdentity(context.Background(), ClientCertIdentity{SubjectCN: "client-a"})
	id, ok := ClientCertIdentityFrom(ctx)
	fmt.Println(ok, id.SubjectCN)
	// Output: true client-a
}

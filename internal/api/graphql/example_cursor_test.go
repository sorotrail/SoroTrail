package graphql

import "fmt"

// EncodeCursor turns the last row's id and the ordering of a page into the
// opaque token a client passes back as `after:`.
func ExampleEncodeCursor() {
	cursor := EncodeCursor("evt_0042", "ledger", "desc")
	fmt.Println(cursor)
	// An empty id means there is no next page, so there is no cursor.
	fmt.Printf("%q\n", EncodeCursor("", "ledger", "desc"))
	// Output:
	// eyJpZCI6ImV2dF8wMDQyIiwib3JkZXJfYnkiOiJsZWRnZXIiLCJvcmRlciI6ImRlc2MifQ==
	// ""
}

// DecodeCursor reads a token from EncodeCursor back into the keyset state,
// and reports a token that was not made by EncodeCursor.
func ExampleDecodeCursor() {
	p, err := DecodeCursor(EncodeCursor("evt_0042", "ledger", "desc"))
	fmt.Println(p.LastID, p.OrderBy, p.Order, err)

	_, err = DecodeCursor("not a cursor!")
	fmt.Println(err)
	// Output:
	// evt_0042 ledger desc <nil>
	// invalid cursor: not base64
}

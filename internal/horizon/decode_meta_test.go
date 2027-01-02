package horizon

import (
	"encoding/base64"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeMeta(t *testing.T) {
	t.Run("happy path round-trips encoded transaction meta", func(t *testing.T) {
		event := buildContractEvent(t, "meta", scVec(scSymbol("transfer"), scU64(9)))
		cases := []struct {
			name      string
			meta      xdr.TransactionMeta
			wantV3    bool
			wantV4    bool
			wantEvent int
		}{
			{
				name: "V3 with soroban event",
				meta: xdr.TransactionMeta{
					V: 3,
					V3: &xdr.TransactionMetaV3{
						SorobanMeta: &xdr.SorobanTransactionMeta{
							Events:      []xdr.ContractEvent{event},
							ReturnValue: xdr.ScVal{Type: xdr.ScValTypeScvVoid},
						},
					},
				},
				wantV3:    true,
				wantEvent: 1,
			},
			{
				name: "V4 container",
				meta: xdr.TransactionMeta{
					V:  4,
					V4: &xdr.TransactionMetaV4{},
				},
				wantV4: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				encoded := marshalMeta(t, tc.meta)

				got, err := DecodeMeta(encoded)
				require.NoError(t, err)
				assert.Equal(t, tc.meta.V, got.V)

				if tc.wantV3 {
					require.NotNil(t, got.V3)
					require.NotNil(t, got.V3.SorobanMeta)
					assert.Len(t, got.V3.SorobanMeta.Events, tc.wantEvent)
					if tc.wantEvent > 0 {
						assert.Equal(t, *event.ContractId, *got.V3.SorobanMeta.Events[0].ContractId)
					}
				} else {
					assert.Nil(t, got.V3)
				}

				if tc.wantV4 {
					require.NotNil(t, got.V4)
				} else {
					assert.Nil(t, got.V4)
				}
			})
		}
	})

	t.Run("error paths", func(t *testing.T) {
		cases := []struct {
			name         string
			input        string
			wantErr      string
			wantEmptyOut bool
		}{
			{
				name:         "empty string",
				input:        "",
				wantErr:      "empty meta",
				wantEmptyOut: true,
			},
			{
				name:         "invalid base64",
				input:        "not-base64!!!",
				wantErr:      "unmarshaling transaction meta",
				wantEmptyOut: true,
			},
			{
				name:    "valid base64 but not transaction meta XDR",
				input:   base64.StdEncoding.EncodeToString([]byte("hello")),
				wantErr: "unmarshaling transaction meta",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := DecodeMeta(tc.input)
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				if tc.wantEmptyOut {
					assert.Zero(t, got.V, "short-circuit paths return the zero meta")
				}
			})
		}
	})
}

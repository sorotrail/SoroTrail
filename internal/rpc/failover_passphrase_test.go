package rpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWithFailoverExpectedNetworkPassphrase(t *testing.T) {
	tests := []struct {
		name         string
		passphrase   string
		provider     string
		wantExpected string
		wantErr      error
		wantState    ProviderState
	}{
		{
			name:         "a matching provider is verified",
			passphrase:   TestnetNetworkPassphrase,
			provider:     TestnetNetworkPassphrase,
			wantExpected: TestnetNetworkPassphrase,
			wantState:    StateActive,
		},
		{
			name:         "surrounding whitespace is trimmed",
			passphrase:   "  " + TestnetNetworkPassphrase + "\n",
			provider:     TestnetNetworkPassphrase,
			wantExpected: TestnetNetworkPassphrase,
			wantState:    StateActive,
		},
		{
			name:         "a provider on another network is rejected",
			passphrase:   TestnetNetworkPassphrase,
			provider:     MainnetNetworkPassphrase,
			wantExpected: TestnetNetworkPassphrase,
			wantErr:      ErrNetworkPassphraseMismatch,
			wantState:    StateDown,
		},
		{
			name:         "a blank passphrase turns verification off",
			passphrase:   "   ",
			provider:     MainnetNetworkPassphrase,
			wantExpected: "",
			wantState:    StateActive,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fc, mocks := newFailoverTestClient(
				[]string{"https://provider.test"},
				WithFailoverExpectedNetworkPassphrase(tc.passphrase),
			)
			mocks[0].passphrase = tc.provider
			assert.Equal(t, tc.wantExpected, fc.expectedPassphrase)

			err := fc.verifyProviderNetwork(context.Background(), 0)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantState, ProviderState(fc.providers[0].state.Load()))
		})
	}
}

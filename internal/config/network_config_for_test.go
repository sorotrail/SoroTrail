package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNetworkConfigFor(t *testing.T) {
	tests := []struct {
		name   string
		input  string
		want   NetworkConfig
		wantOK bool
	}{
		{
			name:  "testnet",
			input: "testnet",
			want: NetworkConfig{
				Name:       "testnet",
				RPCURL:     "https://soroban-testnet.stellar.org",
				Passphrase: "Test SDF Network ; September 2015",
			},
			wantOK: true,
		},
		{
			name:  "mainnet",
			input: "mainnet",
			want: NetworkConfig{
				Name:       "mainnet",
				RPCURL:     "https://mainnet.sorobanrpc.com",
				Passphrase: "Public Global Stellar Network ; September 2015",
			},
			wantOK: true,
		},
		{
			name:  "futurenet",
			input: "futurenet",
			want: NetworkConfig{
				Name:       "futurenet",
				RPCURL:     "https://rpc-futurenet.stellar.org",
				Passphrase: "Test SDF Future Network ; October 2022",
			},
			wantOK: true,
		},
		{
			name:   "matching is case-insensitive and trims whitespace",
			input:  "  MainNet\t",
			want:   NetworkConfig{Name: "mainnet", RPCURL: "https://mainnet.sorobanrpc.com", Passphrase: "Public Global Stellar Network ; September 2015"},
			wantOK: true,
		},
		{
			name:   "unknown network",
			input:  "devnet",
			want:   NetworkConfig{},
			wantOK: false,
		},
		{
			name:   "empty name",
			input:  "",
			want:   NetworkConfig{},
			wantOK: false,
		},
		{
			name:   "whitespace-only name",
			input:  "   ",
			want:   NetworkConfig{},
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := NetworkConfigFor(tc.input)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

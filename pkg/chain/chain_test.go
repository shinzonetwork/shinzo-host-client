package chain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEVM(t *testing.T) {
	cases := []struct {
		prefix         string
		want           Collections
		wantSubscribed []string
	}{
		{
			// Generators write these exact names.
			prefix: EthereumMainnet,
			want: Collections{
				Prefix:            "Ethereum__Mainnet",
				Block:             Collection{Name: "Ethereum__Mainnet__Block", HeightField: "number"},
				Transaction:       Collection{Name: "Ethereum__Mainnet__Transaction", HeightField: "blockNumber"},
				Log:               Collection{Name: "Ethereum__Mainnet__Log", HeightField: "blockNumber"},
				AccessListEntry:   Collection{Name: "Ethereum__Mainnet__AccessListEntry", HeightField: "blockNumber"},
				BlockSignature:    Collection{Name: "Ethereum__Mainnet__BlockSignature", HeightField: "blockNumber"},
				SnapshotSignature: Collection{Name: "Ethereum__Mainnet__SnapshotSignature", HeightField: "endBlock"},
				AttestationRecord: Collection{Name: "Ethereum__Mainnet__AttestationRecord", HeightField: "blockNumber"},
			},
			wantSubscribed: []string{
				"Ethereum__Mainnet__Block",
				"Ethereum__Mainnet__Transaction",
				"Ethereum__Mainnet__AccessListEntry",
				"Ethereum__Mainnet__Log",
				"Ethereum__Mainnet__BlockSignature",
			},
		},
		{
			prefix: "Testchain__Devnet",
			want: Collections{
				Prefix:            "Testchain__Devnet",
				Block:             Collection{Name: "Testchain__Devnet__Block", HeightField: "number"},
				Transaction:       Collection{Name: "Testchain__Devnet__Transaction", HeightField: "blockNumber"},
				Log:               Collection{Name: "Testchain__Devnet__Log", HeightField: "blockNumber"},
				AccessListEntry:   Collection{Name: "Testchain__Devnet__AccessListEntry", HeightField: "blockNumber"},
				BlockSignature:    Collection{Name: "Testchain__Devnet__BlockSignature", HeightField: "blockNumber"},
				SnapshotSignature: Collection{Name: "Testchain__Devnet__SnapshotSignature", HeightField: "endBlock"},
				AttestationRecord: Collection{Name: "Testchain__Devnet__AttestationRecord", HeightField: "blockNumber"},
			},
			wantSubscribed: []string{
				"Testchain__Devnet__Block",
				"Testchain__Devnet__Transaction",
				"Testchain__Devnet__AccessListEntry",
				"Testchain__Devnet__Log",
				"Testchain__Devnet__BlockSignature",
			},
		},
	}

	for _, c := range cases {
		t.Run(c.prefix, func(t *testing.T) {
			got := EVM(c.prefix)
			require.Equal(t, c.want, got)
			require.Equal(t, c.wantSubscribed, got.Subscribed())
		})
	}
}

// A tokens-mode chain has the four tables generators write, named as they name them, and the host's
// VerifiedBlock, which is neither generated nor subscribed; it has none of the full-mode tables. A
// chain without a mode gets the full-mode tables.
func TestTokens(t *testing.T) {
	header := Collection{Name: "Bsc__Mainnet__Header", HeightField: "number"}
	evidence := Collection{Name: "Bsc__Mainnet__Evidence", HeightField: "blockNumber"}
	capture := Collection{Name: "Bsc__Mainnet__StateCapture", HeightField: "blockNumber"}
	attestation := Collection{Name: "Bsc__Mainnet__BlockAttestation", HeightField: "blockNumber"}

	got := Config{Prefix: "Bsc__Mainnet", Mode: ModeTokens}.Collections()
	require.Equal(t, Collections{
		Prefix:           "Bsc__Mainnet",
		Header:           header,
		Evidence:         evidence,
		StateCapture:     capture,
		BlockAttestation: attestation,
		VerifiedBlock:    Collection{Name: "Bsc__Mainnet__VerifiedBlock", HeightField: "blockNumber"},
	}, got)
	require.Equal(t, []Collection{header, evidence, capture, attestation}, got.Generated())
	require.Equal(t, []string{header.Name, evidence.Name, capture.Name, attestation.Name}, got.Subscribed())

	require.Equal(t, EVM("Bsc__Mainnet"), Config{Prefix: "Bsc__Mainnet"}.Collections())
}

// A full-mode chain with a tron caip2 has the tables Tron generators write, named as they name them,
// with InternalTransfer in place of AccessListEntry. A full-mode chain with an eip155 caip2 has the
// EVM tables.
func TestTron(t *testing.T) {
	block := Collection{Name: "Tron__Mainnet__Block", HeightField: "number"}
	transaction := Collection{Name: "Tron__Mainnet__Transaction", HeightField: "blockNumber"}
	log := Collection{Name: "Tron__Mainnet__Log", HeightField: "blockNumber"}
	transfer := Collection{Name: "Tron__Mainnet__InternalTransfer", HeightField: "blockNumber"}
	signature := Collection{Name: "Tron__Mainnet__BlockSignature", HeightField: "blockNumber"}
	snapshot := Collection{Name: "Tron__Mainnet__SnapshotSignature", HeightField: "endBlock"}

	got := Config{Prefix: "Tron__Mainnet", CAIP2: "tron:728126428"}.Collections()
	require.Equal(t, Collections{
		Prefix:            "Tron__Mainnet",
		Block:             block,
		Transaction:       transaction,
		Log:               log,
		InternalTransfer:  transfer,
		BlockSignature:    signature,
		SnapshotSignature: snapshot,
		AttestationRecord: Collection{Name: "Tron__Mainnet__AttestationRecord", HeightField: "blockNumber"},
	}, got)
	require.Equal(t, []Collection{block, transaction, log, transfer, signature, snapshot}, got.Generated())
	require.Equal(t, []string{block.Name, transaction.Name, transfer.Name, log.Name, signature.Name}, got.Subscribed())

	require.Equal(t, EVM("Bsc__Mainnet"), Config{Prefix: "Bsc__Mainnet", CAIP2: "eip155:56"}.Collections())
}

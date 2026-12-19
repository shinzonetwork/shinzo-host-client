package chain

import (
	"strings"
	"testing"

	"github.com/cosmos/btcutil/base58"
	"github.com/shinzonetwork/shinzo-evidence-codec/rule"
	"github.com/stretchr/testify/require"
)

func TestValidate(t *testing.T) {
	tokens := func(prefix, caip2 string) Config {
		return Config{
			Prefix: prefix, Mode: ModeTokens, CAIP2: caip2, Signers: []string{"02aa"}, Required: 1,
			Assets: []Asset{{ID: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d", SupplySlot: "0x35"}},
			Start:  Start{Block: 100, Hash: "0x" + strings.Repeat("ab", 32)},
		}
	}
	noAssets := tokens(EthereumMainnet, "eip155:1")
	noAssets.Assets = nil
	noStartHash := tokens(EthereumMainnet, "eip155:1")
	noStartHash.Start.Hash = ""
	negativeStart := tokens(EthereumMainnet, "eip155:1")
	negativeStart.Start.Block = -1
	upperStartHash := tokens(EthereumMainnet, "eip155:1")
	upperStartHash.Start.Hash = "0x" + strings.Repeat("AB", 32)
	unprefixedStartHash := tokens(EthereumMainnet, "eip155:1")
	unprefixedStartHash.Start.Hash = strings.Repeat("ab", 32)
	shortStartHash := tokens(EthereumMainnet, "eip155:1")
	shortStartHash.Start.Hash = "0x01"
	// A Solana chain's start.hash is base58.
	hexSolanaStartHash := tokens("Solana__Mainnet", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp")
	shortSolanaStartHash := tokens("Solana__Mainnet", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp")
	shortSolanaStartHash.Start.Hash = base58.Encode(make([]byte, 31))
	cases := []struct {
		desc    string
		chains  []Config
		wantErr error
	}{
		{"no chains", nil, nil},
		{"one chain", []Config{{Prefix: EthereumMainnet}}, nil},
		{"two chains", []Config{{Prefix: EthereumMainnet}, {Prefix: "Testchain__Devnet"}}, nil},
		{"digits after the first letter", []Config{{Prefix: "Base2__Sepolia1"}}, nil},
		{"empty prefix", []Config{{Prefix: ""}}, ErrInvalidPrefix},
		{"no network", []Config{{Prefix: "Ethereum"}}, ErrInvalidPrefix},
		{"single underscore", []Config{{Prefix: "Ethereum_Mainnet"}}, ErrInvalidPrefix},
		{"three parts", []Config{{Prefix: "Ethereum__Mainnet__Block"}}, ErrInvalidPrefix},
		{"part starts with a digit", []Config{{Prefix: "Ethereum__1Mainnet"}}, ErrInvalidPrefix},
		{"part starts with a lower-case letter", []Config{{Prefix: "Ethereum__mainnet"}}, ErrInvalidPrefix},
		{"underscore inside a part", []Config{{Prefix: "Arbitrum_One__Mainnet"}}, ErrInvalidPrefix},
		{"same prefix twice", []Config{{Prefix: EthereumMainnet}, {Prefix: EthereumMainnet}}, ErrDuplicatePrefix},
		{"prefixes differ only in case", []Config{{Prefix: EthereumMainnet}, {Prefix: "ETHEREUM__Mainnet"}}, ErrDuplicatePrefix},
		{
			"http and https generators",
			[]Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "http://10.0.0.5:8080"}, {URL: "https://gen.example.com"}}}},
			nil,
		},
		{"generator without scheme", []Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "10.0.0.5:8080"}}}}, ErrInvalidGeneratorURL},
		{"generator without host", []Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "http://"}}}}, ErrInvalidGeneratorURL},
		{"negative max_blocks", []Config{{Prefix: EthereumMainnet, MaxBlocks: -1}}, ErrInvalidMaxBlocks},
		{"generator with another scheme", []Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "ws://10.0.0.5:8080"}}}}, ErrInvalidGeneratorURL},
		{
			"generator peers in each accepted form",
			[]Config{{Prefix: EthereumMainnet, Generators: []Generator{
				{URL: "http://10.0.0.5:8080", Peer: "/ip4/10.0.0.5/tcp/9171"},
				{URL: "http://10.0.0.6:8080", Peer: "10.0.0.6:9171"},
				{URL: "http://10.0.0.7:8080", Peer: "10.0.0.7"},
				{URL: "http://10.0.0.8:8080", Peer: "  "},
			}}},
			nil,
		},
		{"generator peer with a host name", []Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "http://10.0.0.5:8080", Peer: "gen.example.com:9171"}}}}, ErrInvalidGeneratorPeer},
		{"generator peer with a bad multiaddr", []Config{{Prefix: EthereumMainnet, Generators: []Generator{{URL: "http://10.0.0.5:8080", Peer: "/ip4/10.0.0.5/tcpp/9171"}}}}, ErrInvalidGeneratorPeer},
		{"full mode named", []Config{{Prefix: EthereumMainnet, Mode: ModeFull}}, nil},
		{"tokens mode on two chains", []Config{tokens(EthereumMainnet, "eip155:1"), tokens("Bsc__Mainnet", "eip155:56")}, nil},
		{"unknown mode", []Config{{Prefix: EthereumMainnet, Mode: "logs"}}, ErrInvalidMode},
		{"eip155 caip2 in full mode", []Config{{Prefix: EthereumMainnet, CAIP2: "eip155:1"}}, nil},
		{"tron caip2 in full mode", []Config{{Prefix: "Tron__Mainnet", CAIP2: "tron:728126428"}}, nil},
		{"full mode with a caip2 of another family", []Config{{Prefix: "Solana__Mainnet", CAIP2: "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"}}, ErrInvalidFullModeCAIP2},
		{"full mode with a caip2 without a chain ID", []Config{{Prefix: "Tron__Mainnet", CAIP2: "tron"}}, ErrInvalidFullModeCAIP2},
		{"signers in full mode", []Config{{Prefix: EthereumMainnet, Signers: []string{"02aa"}}}, ErrTokenKeyInFullMode},
		{"required in full mode", []Config{{Prefix: EthereumMainnet, Required: 1}}, ErrTokenKeyInFullMode},
		{"assets in full mode", []Config{{Prefix: EthereumMainnet, Assets: []Asset{{ID: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d"}}}}, ErrTokenKeyInFullMode},
		{"start in full mode", []Config{{Prefix: EthereumMainnet, Start: Start{Block: 100}}}, ErrTokenKeyInFullMode},
		{"tokens mode without assets", []Config{noAssets}, ErrMissingTokenKey},
		{"tokens mode without a start hash", []Config{noStartHash}, ErrMissingTokenKey},
		{"tokens mode with a negative start block", []Config{negativeStart}, ErrInvalidStartBlock},
		{"tokens mode with an upper-case start hash", []Config{upperStartHash}, ErrInvalidStartHash},
		{"tokens mode with a start hash without 0x", []Config{unprefixedStartHash}, ErrInvalidStartHash},
		{"tokens mode with a short start hash", []Config{shortStartHash}, ErrInvalidStartHash},
		{"tokens mode on Solana with a hex start hash", []Config{hexSolanaStartHash}, ErrInvalidStartHash},
		{"tokens mode on Solana with a start hash one byte short", []Config{shortSolanaStartHash}, ErrInvalidStartHash},
		{"two chains with one caip2", []Config{tokens(EthereumMainnet, "eip155:1"), tokens("Bsc__Mainnet", "eip155:1")}, ErrDuplicateCAIP2},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			require.ErrorIs(t, Validate(c.chains), c.wantErr)
		})
	}
}

// A chain of each family the evidence codec checks is a valid config and a valid rule, so the host
// can serve them together.
func TestRuleConfigFamilies(t *testing.T) {
	config := func(prefix, caip2 string, asset Asset) Config {
		return Config{
			Prefix: prefix, Mode: ModeTokens, CAIP2: caip2, Required: 1,
			Signers: []string{"0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"},
			Assets:  []Asset{asset},
			Start:   Start{Block: 100, Hash: "0x" + strings.Repeat("ab", 32)},
		}
	}
	solana := config("Solana__Mainnet", "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", Asset{ID: "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"})
	solana.Start.Hash = "4jzCJuyrm2gzvW8J794boQqb612wuREgoZU2zfuGWtvk"
	chains := []Config{
		config(EthereumMainnet, "eip155:1", Asset{ID: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d", SupplySlot: "0x35"}),
		config("Tron__Mainnet", "tron:728126428", Asset{ID: "a614f803b6fd780986a42c78ec9c7f77e6ded13c"}),
		solana,
	}
	require.NoError(t, Validate(chains))
	for _, c := range chains {
		_, err := rule.New(c.RuleConfig())
		require.NoError(t, err, c.Prefix)
	}
}

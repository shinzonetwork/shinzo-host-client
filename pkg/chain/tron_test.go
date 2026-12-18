package chain

import (
	"bytes"
	"testing"

	"github.com/cosmos/btcutil/base58"
	"github.com/stretchr/testify/require"
)

func TestTronAccount(t *testing.T) {
	usdt := "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	cases := []struct {
		desc    string
		address string
		want    string
	}{
		{"USDT", usdt, "a614f803b6fd780986a42c78ec9c7f77e6ded13c"},
		{"wrong checksum", usdt[:len(usdt)-1] + "u", ""},
		{"another prefix", base58.CheckEncode(bytes.Repeat([]byte{0xab}, 20), 0x00), ""},
		{"short account", base58.CheckEncode(bytes.Repeat([]byte{0xab}, 19), tronAddressPrefix), ""},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			account, err := TronAccount(c.address)
			if c.want == "" {
				require.ErrorIs(t, err, ErrInvalidTronAddress)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.want, account)
		})
	}
}

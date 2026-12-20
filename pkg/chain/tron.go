package chain

import (
	"encoding/hex"
	"fmt"

	"github.com/cosmos/btcutil/base58"
)

// tronAddressPrefix is the byte every Tron address starts with, 41 in hex.
const tronAddressPrefix = 0x41

// TronAccount returns the account a base58 Tron address names, as 40 lower-case hex digits. The
// address is Base58Check: the prefix byte and the 20-byte account, followed by the first 4 bytes of
// their double SHA-256.
func TronAccount(address string) (string, error) {
	account, prefix, err := base58.CheckDecode(address)
	if err != nil || prefix != tronAddressPrefix || len(account) != 20 {
		return "", fmt.Errorf("%q: %w", address, ErrInvalidTronAddress)
	}
	return hex.EncodeToString(account), nil
}

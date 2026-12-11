// Package chain describes the chains a host serves: their configuration and the DefraDB collections
// their data is stored in.
package chain

import "strings"

// EthereumMainnet is the collection prefix of Ethereum mainnet.
const EthereumMainnet = "Ethereum__Mainnet"

// Height fields of the EVM collections.
const (
	blockHeightField     = "number"
	dependentHeightField = "blockNumber"
	// A snapshot covers a range of blocks, so its height is the newest block in it.
	snapshotHeightField = "endBlock"
)

// Collection is a DefraDB collection and the field holding the block height each of its
// documents belongs to.
type Collection struct {
	Name        string
	HeightField string
}

// Collections are the DefraDB collections of one chain.
type Collections struct {
	// Prefix is the chain's prefix, which every collection name starts with.
	Prefix            string
	Block             Collection
	Transaction       Collection
	Log               Collection
	AccessListEntry   Collection
	InternalTransfer  Collection // A Tron chain has it in place of AccessListEntry
	BlockSignature    Collection
	SnapshotSignature Collection
	AttestationRecord Collection
	// Header, Evidence, StateCapture and BlockAttestation are a tokens-mode chain's tables, and
	// VerifiedBlock is the host's record of its verified blocks. A full-mode chain has none of them,
	// and a tokens-mode chain has none of the tables above.
	Header           Collection
	Evidence         Collection
	StateCapture     Collection
	BlockAttestation Collection
	VerifiedBlock    Collection
}

// EVM returns the collections of an EVM chain whose generators write under prefix. Each is
// named "<prefix>__<table>".
func EVM(prefix string) Collections {
	name := func(table string) string { return prefix + "__" + table }
	return Collections{
		Prefix:            prefix,
		Block:             Collection{Name: name("Block"), HeightField: blockHeightField},
		Transaction:       Collection{Name: name("Transaction"), HeightField: dependentHeightField},
		Log:               Collection{Name: name("Log"), HeightField: dependentHeightField},
		AccessListEntry:   Collection{Name: name("AccessListEntry"), HeightField: dependentHeightField},
		BlockSignature:    Collection{Name: name("BlockSignature"), HeightField: dependentHeightField},
		SnapshotSignature: Collection{Name: name("SnapshotSignature"), HeightField: snapshotHeightField},
		AttestationRecord: Collection{Name: name("AttestationRecord"), HeightField: dependentHeightField},
	}
}

// Tron returns the collections of a full-mode Tron chain whose generators write under prefix: the
// EVM tables with InternalTransfer in place of AccessListEntry, each named "<prefix>__<table>".
func Tron(prefix string) Collections {
	name := func(table string) string { return prefix + "__" + table }
	return Collections{
		Prefix:            prefix,
		Block:             Collection{Name: name("Block"), HeightField: blockHeightField},
		Transaction:       Collection{Name: name("Transaction"), HeightField: dependentHeightField},
		Log:               Collection{Name: name("Log"), HeightField: dependentHeightField},
		InternalTransfer:  Collection{Name: name("InternalTransfer"), HeightField: dependentHeightField},
		BlockSignature:    Collection{Name: name("BlockSignature"), HeightField: dependentHeightField},
		SnapshotSignature: Collection{Name: name("SnapshotSignature"), HeightField: snapshotHeightField},
		AttestationRecord: Collection{Name: name("AttestationRecord"), HeightField: dependentHeightField},
	}
}

// Tokens returns the collections of a tokens-mode chain whose generators write under prefix:
// Header, Evidence, StateCapture and BlockAttestation, and the host's VerifiedBlock, each named
// "<prefix>__<table>".
func Tokens(prefix string) Collections {
	name := func(table string) string { return prefix + "__" + table }
	return Collections{
		Prefix:           prefix,
		Header:           Collection{Name: name("Header"), HeightField: blockHeightField},
		Evidence:         Collection{Name: name("Evidence"), HeightField: dependentHeightField},
		StateCapture:     Collection{Name: name("StateCapture"), HeightField: dependentHeightField},
		BlockAttestation: Collection{Name: name("BlockAttestation"), HeightField: dependentHeightField},
		VerifiedBlock:    Collection{Name: name("VerifiedBlock"), HeightField: dependentHeightField},
	}
}

// Collections returns the collections of the chain c configures. A full-mode chain with a tron caip2
// has the Tron tables, and any other full-mode chain the EVM ones.
func (c Config) Collections() Collections {
	if c.Mode == ModeTokens {
		return Tokens(c.Prefix)
	}
	if strings.HasPrefix(c.CAIP2, "tron:") {
		return Tron(c.Prefix)
	}
	return EVM(c.Prefix)
}

// TokensMode reports whether these are a tokens-mode chain's collections.
func (c Collections) TokensMode() bool {
	return c.Header.Name != ""
}

// Tron reports whether these are a full-mode Tron chain's collections.
func (c Collections) Tron() bool {
	return c.InternalTransfer.Name != ""
}

// Generated returns the collections a chain's generators write: all but AttestationRecord in full
// mode and VerifiedBlock in tokens mode, which the host writes.
func (c Collections) Generated() []Collection {
	if c.TokensMode() {
		return []Collection{c.Header, c.Evidence, c.StateCapture, c.BlockAttestation}
	}
	if c.Tron() {
		return []Collection{c.Block, c.Transaction, c.Log, c.InternalTransfer, c.BlockSignature, c.SnapshotSignature}
	}
	return []Collection{c.Block, c.Transaction, c.Log, c.AccessListEntry, c.BlockSignature, c.SnapshotSignature}
}

// Subscribed returns the names of the collections the host subscribes to over P2P. AttestationRecord
// and VerifiedBlock are not among them: each host keeps its own. Neither is SnapshotSignature: the
// host verifies snapshots against the signatures in the snapshot list.
func (c Collections) Subscribed() []string {
	if c.TokensMode() {
		return []string{c.Header.Name, c.Evidence.Name, c.StateCapture.Name, c.BlockAttestation.Name}
	}
	if c.Tron() {
		return []string{c.Block.Name, c.Transaction.Name, c.InternalTransfer.Name, c.Log.Name, c.BlockSignature.Name}
	}
	return []string{c.Block.Name, c.Transaction.Name, c.AccessListEntry.Name, c.Log.Name, c.BlockSignature.Name}
}

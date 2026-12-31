package verifier

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cosmos/btcutil/base58"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/sourcenetwork/defradb/node"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/shinzonetwork/shinzo-evidence-codec/merkle"
	"github.com/shinzonetwork/shinzo-evidence-codec/rule"
	"github.com/shinzonetwork/shinzo-evidence-codec/sig"
	"github.com/shinzonetwork/shinzo-evidence-codec/solana"
	"github.com/shinzonetwork/shinzo-evidence-codec/statement"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
)

const usd1 = "8d0d000ee44948fc98c9b98a4fa4921476f08b0d"

var tokens = chain.Tokens("Bsc__Mainnet")

// keys are the test signers: the first two are listed in tokensConfig.
var keys = func() []*secp256k1.PrivateKey {
	var ks []*secp256k1.PrivateKey
	for i := range 3 {
		seed := sha256.Sum256([]byte{byte(i)})
		ks = append(ks, secp256k1.PrivKeyFromBytes(seed[:]))
	}
	return ks
}()

func signer(i int) string {
	return hex.EncodeToString(keys[i].PubKey().SerializeCompressed())
}

// listedSigners are the listed signers in the order a verdict reports them.
func listedSigners() []string {
	return slices.Sorted(slices.Values([]string{signer(0), signer(1)}))
}

// tokensConfig returns a tokens-mode chain on Ethereum with two of two listed signers and USD1,
// whose verification starts at start.
func tokensConfig(start chain.Start) chain.Config {
	return chain.Config{
		Prefix: tokens.Prefix, Mode: chain.ModeTokens, CAIP2: "eip155:1",
		Signers: []string{signer(0), signer(1)}, Required: 2,
		Assets: []chain.Asset{{ID: usd1, SupplySlot: "0x35"}},
		Start:  start,
	}
}

// newVerifierNode starts a DefraDB node holding a tokens-mode chain's tables as a host stores them:
// the tables a generator serves and the host's VerifiedBlock.
func newVerifierNode(t *testing.T) *node.Node {
	t.Helper()
	n := newServedNode(t, false)
	addVerifiedBlockTable(t, n)
	return n
}

// addVerifiedBlockTable adds the host's VerifiedBlock table, which no generator serves.
func addVerifiedBlockTable(t *testing.T, n *node.Node) {
	t.Helper()
	sdl, err := os.ReadFile(filepath.Join("..", "schema", "verifiedBlock.graphql"))
	require.NoError(t, err)
	_, err = n.DB.AddCollection(context.Background(), strings.Replace(string(sdl), "type VerifiedBlock ", "type "+tokens.VerifiedBlock.Name+" ", 1))
	require.NoError(t, err)
}

// newServedNode starts a DefraDB node holding the tables a tokens-mode generator serves, from the
// served schema fixture, with P2P on a local port when p2p is set.
func newServedNode(t *testing.T, p2p bool) *node.Node {
	t.Helper()
	logger.Init(true, "")
	ctx := context.Background()
	nb := options.Node().SetDisableAPI(true).SetDisableP2P(!p2p)
	if p2p {
		nb.P2P().SetListenAddresses("/ip4/127.0.0.1/tcp/0").SetEnablePubSub(true)
	}
	nb.Store().SetPath(t.TempDir())
	n, err := node.New(ctx, nb)
	require.NoError(t, err)
	require.NoError(t, n.Start(ctx))
	t.Cleanup(func() { _ = n.Close(ctx) })

	served, err := os.ReadFile(filepath.Join("..", "schema", "testdata", "generator_tokens_schema.graphql"))
	require.NoError(t, err)
	_, err = n.DB.AddCollection(ctx, string(served))
	require.NoError(t, err)
	return n
}

func newVerifier(t *testing.T, n *node.Node, start chain.Start) *Verifier {
	t.Helper()
	v, err := New(n, tokensConfig(start), tokens, Hooks{})
	require.NoError(t, err)
	return v
}

// add writes a document and returns its ID.
func add(t *testing.T, n *node.Node, collection string, fields map[string]any) client.DocID {
	t.Helper()
	ctx := context.Background()
	col, err := n.DB.GetCollectionByName(ctx, collection)
	require.NoError(t, err)
	doc, err := client.NewDocFromMap(ctx, fields, col.Version())
	require.NoError(t, err)
	require.NoError(t, col.AddDocument(ctx, doc))
	return doc.ID()
}

// block is a synthetic Ethereum block: its raw header and the statement an honest generator signs
// over it, which claims no USD1 records, so no Evidence document is needed.
type block struct {
	raw       []byte
	statement statement.Statement
}

// newBlock returns a block at number whose parent has hash parent. time sets the header's time, so
// two blocks at one height can differ.
func newBlock(t *testing.T, number uint64, parent string, time uint64) block {
	t.Helper()
	h := types.Header{
		ParentHash:  common.HexToHash(parent),
		UncleHash:   types.EmptyUncleHash,
		TxHash:      types.EmptyTxsHash,
		ReceiptHash: types.EmptyReceiptsHash,
		Difficulty:  big.NewInt(0),
		Number:      new(big.Int).SetUint64(number),
		Time:        time,
	}
	raw, err := rlp.EncodeToBytes(&h)
	require.NoError(t, err)
	return block{raw: raw, statement: statement.Statement{
		Chain: "eip155:1", Number: number, Hash: crypto.Keccak256Hash(raw).Hex(), ParentHash: h.ParentHash.Hex(),
		ParentNumber: number - 1, Timestamp: time * 1000, Status: statement.StatusFinalized, Extractor: "test",
		Filter: statement.FilterContractLog, HeaderHash: sha256.Sum256(raw),
		Claims: []statement.Claim{{Asset: usd1, Root: merkle.Root(nil)}},
	}}
}

// addHeader writes b's Header document.
func addHeader(t *testing.T, n *node.Node, b block) {
	t.Helper()
	s := b.statement
	add(t, n, tokens.Header.Name, map[string]any{
		"number": int64(s.Number), "hash": s.Hash, "parentHash": s.ParentHash, "timestamp": int64(s.Timestamp),
		"raw": hex.EncodeToString(b.raw),
	})
}

// attest writes key i's BlockAttestation over s, signed as defradb signs: DER over the SHA-256 of
// the statement.
func attest(t *testing.T, n *node.Node, i int, s statement.Statement) client.DocID {
	t.Helper()
	encoded, err := s.Encode()
	require.NoError(t, err)
	hash := sha256.Sum256(encoded)
	return add(t, n, tokens.BlockAttestation.Name, map[string]any{
		"blockNumber": int64(s.Number), "blockHash": s.Hash, "statement": hex.EncodeToString(encoded),
		"signatureType": sig.TypeES256K, "signer": signer(i), "signature": hex.EncodeToString(ecdsa.Sign(keys[i], hash[:]).Serialize()),
	})
}

// addAttestedBlock writes b's Header and both listed signers' attestations over it.
func addAttestedBlock(t *testing.T, n *node.Node, b block) {
	t.Helper()
	addHeader(t, n, b)
	attest(t, n, 0, b.statement)
	attest(t, n, 1, b.statement)
}

// verifiedBlock is a VerifiedBlock document.
type verifiedBlock struct {
	Height  int64    `json:"blockNumber"`
	Hash    string   `json:"blockHash"`
	Signers []string `json:"signers"`
	Assets  []string `json:"assets"`
}

// verified returns the VerifiedBlock documents, in height order.
func verified(t *testing.T, n *node.Node) []verifiedBlock {
	t.Helper()
	res := n.DB.ExecRequest(context.Background(),
		fmt.Sprintf(`query { %s(order: {blockNumber: ASC}) { blockNumber blockHash signers assets } }`, tokens.VerifiedBlock.Name))
	require.Empty(t, res.GQL.Errors)
	data, err := json.Marshal(res.GQL.Data.(map[string]any)[tokens.VerifiedBlock.Name])
	require.NoError(t, err)
	blocks := []verifiedBlock{}
	require.NoError(t, json.Unmarshal(data, &blocks))
	return blocks
}

// run starts v and returns a function that stops it and waits for it to return.
func run(v *Verifier) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		v.Run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// vector is the codec's Ethereum vector for block 26378186: the documents a host holds for it, as
// hex, and the statement both signers sign.
type vector struct {
	RawHeader  hexutil.Bytes `json:"rawHeader"`
	Records    hexutil.Bytes `json:"records"`
	Proof      hexutil.Bytes `json:"proof"`
	StateProof hexutil.Bytes `json:"stateProof"`
	Supply     string        `json:"supply"`
	Statement  hexutil.Bytes `json:"statement"`
}

// The height verifies: the codec's Ethereum vector, with a USD1 Evidence document and a
// supply StateCapture, is verified at its start height and recorded with its signers.
func TestRunVerifiesTheStartHeight(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "ethereum-26378186.json"))
	require.NoError(t, err)
	var vec vector
	require.NoError(t, json.Unmarshal(b, &vec))
	s, err := statement.Decode(vec.Statement)
	require.NoError(t, err)

	n := newVerifierNode(t)
	add(t, n, tokens.Header.Name, map[string]any{
		"number": int64(s.Number), "hash": s.Hash, "parentHash": s.ParentHash, "timestamp": int64(s.Timestamp),
		"raw": hex.EncodeToString(vec.RawHeader),
	})
	add(t, n, tokens.Evidence.Name, map[string]any{
		"blockNumber": int64(s.Number), "blockHash": s.Hash, "asset": usd1,
		"records": hex.EncodeToString(vec.Records), "proof": hex.EncodeToString(vec.Proof),
	})
	add(t, n, tokens.StateCapture.Name, map[string]any{
		"blockNumber": int64(s.Number), "blockHash": s.Hash, "asset": usd1, "value": vec.Supply,
		"proof": hex.EncodeToString(vec.StateProof),
	})
	attest(t, n, 0, s)
	attest(t, n, 1, s)

	stop := run(newVerifier(t, n, chain.Start{Block: int64(s.Number), Hash: s.Hash}))
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 1 }, 5*retryInterval, 50*time.Millisecond)
	require.Equal(t, []verifiedBlock{{Height: int64(s.Number), Hash: s.Hash, Signers: listedSigners(), Assets: []string{usd1}}}, verified(t, n))
}

func TestVerify(t *testing.T) {
	const height = 100
	b := newBlock(t, height, "0x99", 1_700_000_000)
	start := chain.Start{Block: height, Hash: b.statement.Hash}
	cases := []struct {
		name    string
		setup   func(t *testing.T, n *node.Node)
		start   chain.Start
		parent  *rule.Block
		wantErr error
		// wantReason is the rule's reason when wantErr is errNotAccepted.
		wantReason string
	}{
		{
			// Two Header documents at one height: the agreed one is picked.
			name: "another Header at the height beside the agreed one",
			setup: func(t *testing.T, n *node.Node) {
				addHeader(t, n, newBlock(t, height, "0x99", 1_700_000_001))
				addAttestedBlock(t, n, b)
			},
			start: start,
		},
		{
			// The start.hash anchor.
			name:    "the agreed block at the start height is not start.hash",
			setup:   func(t *testing.T, n *node.Node) { addAttestedBlock(t, n, b) },
			start:   chain.Start{Block: height, Hash: "0x" + strings.Repeat("0", 64)},
			wantErr: errStartHash,
		},
		{
			// A parent hash mismatch holds the height.
			name:       "the agreed parent is not the previous verified block",
			setup:      func(t *testing.T, n *node.Node) { addAttestedBlock(t, n, b) },
			start:      start,
			parent:     &rule.Block{Number: height - 1, Hash: "0x" + strings.Repeat("1", 64)},
			wantErr:    errNotAccepted,
			wantReason: rule.ReasonParent,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			tc.setup(t, n)

			got, signers, err := newVerifier(t, n, tc.start).verify(t.Context(), height, tc.parent)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.ErrorContains(t, err, tc.wantReason)
				return
			}
			require.NoError(t, err)
			require.Equal(t, b.statement.Hash, got.Hash)
			require.Equal(t, listedSigners(), signers)
		})
	}
}

// A restart resumes above the newest stored VerifiedBlock, which the next height's parent must be,
// rather than at start.block, and each block it verifies is the parent of the height after it.
func TestRunResumesAboveTheStoredVerifiedBlock(t *testing.T) {
	n := newVerifierNode(t)
	b100 := newBlock(t, 100, "0x99", 1_700_000_000)
	b101 := newBlock(t, 101, b100.statement.Hash, 1_700_000_012)
	addAttestedBlock(t, n, b100)
	addAttestedBlock(t, n, b101)
	add(t, n, tokens.VerifiedBlock.Name, map[string]any{"blockNumber": int64(98), "blockHash": "0x98"})
	add(t, n, tokens.VerifiedBlock.Name, map[string]any{"blockNumber": int64(99), "blockHash": b100.statement.ParentHash})

	// start.block and height 99 hold no documents, so only resuming from the newest stored block
	// reaches 100.
	// The hooks run on the verifier's goroutine; stop waits for them before the test reads these.
	var verifiedHeights, unverified []uint64
	v, err := New(n, tokensConfig(chain.Start{Block: 50, Hash: "0x50"}), tokens, Hooks{
		Verified:   func(height uint64) { verifiedHeights = append(verifiedHeights, height) },
		Unverified: func(height uint64) { unverified = append(unverified, height) },
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 4 }, 5*retryInterval, 50*time.Millisecond)
	stop()
	got := verified(t, n)
	require.Equal(t, []string{b100.statement.Hash, b101.statement.Hash}, []string{got[2].Hash, got[3].Hash})
	// The Verified hook gets each block the verifier records.
	require.Equal(t, []uint64{100, 101}, verifiedHeights)
	// The Unverified hook gets the lowest unverified height when Run starts and after each block.
	require.Equal(t, []uint64{100, 101, 102}, unverified)
}

// New refuses a chain whose rule configuration the evidence codec refuses.
func TestNewRefusesTheRuleConfig(t *testing.T) {
	c := tokensConfig(chain.Start{})
	c.Required = 3

	_, err := New(nil, c, tokens, Hooks{})
	require.ErrorIs(t, err, rule.ErrRequired)
}

// A second write at the same height does nothing.
func TestRecordTwice(t *testing.T) {
	ctx := context.Background()
	n := newVerifierNode(t)
	v := newVerifier(t, n, chain.Start{})
	b := rule.Block{Number: 100, Hash: "0x" + strings.Repeat("a", 64)}

	require.NoError(t, v.record(ctx, b, []string{signer(0), signer(1)}))
	require.NoError(t, v.record(ctx, b, []string{signer(0), signer(1)}))
	require.Len(t, verified(t, n), 1)
}

// A failed write is retried without re-running the checks: the first write fails after
// removing the attestations, so checking the height again would hold it.
func TestRunRetriesAFailedWriteAlone(t *testing.T) {
	ctx := context.Background()
	n := newVerifierNode(t)
	b := newBlock(t, 100, "0x99", 1_700_000_000)
	addHeader(t, n, b)
	attestations := []client.DocID{attest(t, n, 0, b.statement), attest(t, n, 1, b.statement)}

	v := newVerifier(t, n, chain.Start{Block: 100, Hash: b.statement.Hash})
	write := v.write
	var calls int
	v.write = func(ctx context.Context, b rule.Block, signers []string) error {
		calls++
		if calls > 1 {
			return write(ctx, b, signers)
		}
		col, err := n.DB.GetCollectionByName(ctx, tokens.BlockAttestation.Name)
		if err != nil {
			return err
		}
		for _, id := range attestations {
			if _, err := col.DeleteDocument(ctx, id); err != nil {
				return err
			}
		}
		return errors.New("write failed")
	}
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 1 }, 5*retryInterval, 50*time.Millisecond)
	stop()
	require.Equal(t, 2, calls)
	docs, err := v.documents(ctx, 100)
	require.NoError(t, err)
	require.Empty(t, docs.Attestations)
}

// A Blob written and read back through ExecRequest comes back as the stored hex, and a
// Blob that does not decode leaves its document out, in each table. An Evidence proof that is not
// set is read as empty.
func TestDocumentsDecodeBlobs(t *testing.T) {
	const height = 7
	ctx := context.Background()
	n := newVerifierNode(t)
	// A query returns each stored value as it is. "abc" is hex of odd length, "xyz" is not hex, and
	// the empty value decodes to no bytes; none of them is held.
	for _, raw := range []string{"abcd", "abc", "xyz", ""} {
		add(t, n, tokens.Header.Name, map[string]any{"number": height, "hash": "0x" + raw, "raw": raw})
	}
	for _, blobs := range [][2]string{{"abcd", "ef01"}, {"abc", "ef01"}, {"abcd", "ef0"}} {
		add(t, n, tokens.Evidence.Name, map[string]any{"blockNumber": height, "asset": usd1, "records": blobs[0], "proof": blobs[1]})
	}
	// Solana Evidence has no proof.
	add(t, n, tokens.Evidence.Name, map[string]any{"blockNumber": height, "asset": usd1, "records": "0102"})
	for _, proof := range []string{"ef01", "ef0"} {
		add(t, n, tokens.StateCapture.Name, map[string]any{"blockNumber": height, "asset": usd1, "value": proof, "proof": proof})
	}
	for _, s := range []string{"0102", "010"} {
		add(t, n, tokens.BlockAttestation.Name, map[string]any{"blockNumber": height, "signer": s, "statement": s})
	}

	docs, err := newVerifier(t, n, chain.Start{}).documents(ctx, height)

	require.NoError(t, err)
	slices.SortFunc(docs.Evidence, func(a, b rule.Evidence) int { return bytes.Compare(a.Records, b.Records) })
	require.Equal(t, rule.Documents{
		Headers: []rule.Header{{Hash: "0xabcd", Raw: []byte{0xab, 0xcd}}},
		Evidence: []rule.Evidence{
			{Asset: usd1, Records: []byte{0x01, 0x02}, Proof: []byte{}},
			{Asset: usd1, Records: []byte{0xab, 0xcd}, Proof: []byte{0xef, 0x01}},
		},
		Captures:     []rule.Capture{{Asset: usd1, Value: "ef01", Proof: []byte{0xef, 0x01}}},
		Attestations: []rule.Attestation{{Signer: "0102", Statement: []byte{0x01, 0x02}}},
	}, docs)
}

// A height is repaired only after it has waited repairAfter for documents while the host holds a
// later Header, and the repair covers repairHeights heights from it up. A height held for another
// reason is not repaired.
func TestRunRepairsOnlyStuckHeights(t *testing.T) {
	cases := []struct {
		name        string
		laterBlock  bool
		repairAfter time.Duration
		noLister    bool
		wrongStart  bool
		wantRepair  bool
	}{
		{name: "stuck behind a later block", laterBlock: true, repairAfter: 200 * time.Millisecond, wantRepair: true},
		{name: "no later block held", repairAfter: 200 * time.Millisecond},
		{name: "not stuck for long enough", laterBlock: true, repairAfter: time.Hour},
		{name: "no documents lister", laterBlock: true, repairAfter: 200 * time.Millisecond, noLister: true},
		{name: "held on a start.hash mismatch", laterBlock: true, repairAfter: 200 * time.Millisecond, wrongStart: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			b10 := newBlock(t, 10, "0x09", 1_700_000_000)
			addHeader(t, n, b10)
			attest(t, n, 0, b10.statement)
			start := chain.Start{Block: 10, Hash: b10.statement.Hash}
			if tc.wrongStart {
				attest(t, n, 1, b10.statement)
				start.Hash = "0x" + strings.Repeat("0", 64)
			}
			if tc.laterBlock {
				addHeader(t, n, newBlock(t, 11, b10.statement.Hash, 1_700_000_012))
			}
			var mu sync.Mutex
			var repaired [][2]uint64
			var attempts int
			hooks := Hooks{
				Repairing: func() {
					mu.Lock()
					defer mu.Unlock()
					attempts++
				},
				Documents: func(_ context.Context, from, to uint64) (map[string][]string, error) {
					mu.Lock()
					defer mu.Unlock()
					repaired = append(repaired, [2]uint64{from, to})
					return map[string][]string{}, nil
				},
			}
			if tc.noLister {
				hooks = Hooks{}
			}
			v, err := New(n, tokensConfig(start), tokens, hooks)
			require.NoError(t, err)
			v.repairAfter = tc.repairAfter
			stop := run(v)
			defer stop()

			repairs := func() [][2]uint64 {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(repaired)
			}
			if !tc.wantRepair {
				require.Never(t, func() bool { return len(repairs()) > 0 }, 2*retryInterval, 50*time.Millisecond)
				return
			}
			require.Eventually(t, func() bool { return len(repairs()) > 0 }, 2*retryInterval, 50*time.Millisecond)
			require.Equal(t, [2]uint64{10, 10 + repairHeights - 1}, repairs()[0])
			// A height still stuck after a repair waits at least repairAfter before the next one.
			time.Sleep(retryInterval)
			require.LessOrEqual(t, len(repairs()), int(retryInterval/tc.repairAfter)+2)
			// Each repair is reported once.
			stop()
			require.Equal(t, len(repaired), attempts)
		})
	}
}

// A height the rule did not accept waits for documents only while every listed signer's attestation
// is short of a document or in a group below k, with those groups naming one block and holding
// fewer than required signers, or while its agreed block's parent is above the previous verified
// block.
func TestAwaitsDocuments(t *testing.T) {
	a, b, c := signer(0), signer(1), signer(2)
	parent := &rule.Block{Number: 100, Hash: "0x" + strings.Repeat("a", 64)}
	cases := []struct {
		name    string
		verdict rule.Verdict
		want    bool
	}{
		{"no document held", rule.Verdict{Reason: rule.ReasonNoAgreement}, true},
		{"one listed signer so far", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK},
		}}, true},
		{"attestations before their header", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonHeader}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonHeader},
		}}, true},
		{"attestations before their evidence", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonEvidence}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonEvidence},
		}}, true},
		{"one signer's state capture not held yet", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonCapture},
		}}, true},
		{"a held header that does not match the statements", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBadHeader}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonBadHeader},
		}}, false},
		{"a held state capture that does not prove one signer's value", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonBadCapture},
		}}, false},
		{"an unlisted signer only", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: c, Reason: rule.ReasonUnlisted},
		}}, true},
		{"one listed signer on two blocks", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK}, {Signer: a, Hash: "0xbb", Reason: rule.ReasonBelowK},
		}}, false},
		{"listed signers on one block with different claims", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK}, {Signer: b, Hash: "0xaa", Reason: rule.ReasonBelowK},
		}}, false},
		{"a listed signer's signature fails", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: rule.ReasonBelowK}, {Signer: b, Reason: rule.ReasonSignature},
		}}, false},
		{"a reason from a newer codec", rule.Verdict{Reason: rule.ReasonNoAgreement, Results: []rule.Result{
			{Signer: a, Hash: "0xaa", Reason: "a reason from a newer codec"},
		}}, false},
		{"two groups have the required signers", rule.Verdict{Reason: rule.ReasonSplit}, false},
		{"the agreed parent is not the previous verified block", rule.Verdict{Reason: rule.ReasonParent, Block: rule.Block{
			Number: 101, ParentNumber: 100, ParentHash: "0x" + strings.Repeat("b", 64),
		}}, false},
		{"the agreed parent is above the previous verified block", rule.Verdict{Reason: rule.ReasonParent, Block: rule.Block{
			Number: 105, ParentNumber: 103,
		}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, awaitsDocuments(tc.verdict, parent, 2))
		})
	}
}

// A repair runs in the background, one at a time: a held height verifies when its missing
// attestation arrives while a repair is still waiting on the generators.
func TestRunRepairsInBackground(t *testing.T) {
	n := newVerifierNode(t)
	b10 := newBlock(t, 10, "0x09", 1_700_000_000)
	addHeader(t, n, b10)
	addHeader(t, n, newBlock(t, 11, b10.statement.Hash, 1_700_000_012))
	attest(t, n, 0, b10.statement)
	var calls atomic.Int32
	release := make(chan struct{})
	v, err := New(n, tokensConfig(chain.Start{Block: 10, Hash: b10.statement.Hash}), tokens, Hooks{
		Documents: func(ctx context.Context, _, _ uint64) (map[string][]string, error) {
			calls.Add(1)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return map[string][]string{}, nil
		},
	})
	require.NoError(t, err)
	v.repairAfter = 200 * time.Millisecond
	stop := run(v)
	defer stop()
	defer close(release)

	require.Eventually(t, func() bool { return calls.Load() == 1 }, 3*retryInterval, 50*time.Millisecond)
	require.Never(t, func() bool { return calls.Load() > 1 }, 2*retryInterval, 50*time.Millisecond)
	attest(t, n, 1, b10.statement)
	require.Eventually(t, func() bool { return len(verified(t, n)) == 1 }, 3*retryInterval, 50*time.Millisecond)
}

// A height no generator stores any longer is not repaired again; one whose listing failed for
// another reason is.
func TestRunStopsRepairingWhatNoGeneratorStores(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantAgain bool
	}{
		{name: "no generator stores it", err: fmt.Errorf("every generator: %w", ErrNotStored)},
		{name: "the generators do not answer", err: errors.New("connection refused"), wantAgain: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			b10 := newBlock(t, 10, "0x09", 1_700_000_000)
			addHeader(t, n, b10)
			addHeader(t, n, newBlock(t, 11, b10.statement.Hash, 1_700_000_012))
			attest(t, n, 0, b10.statement)
			var calls atomic.Int32
			v, err := New(n, tokensConfig(chain.Start{Block: 10, Hash: b10.statement.Hash}), tokens, Hooks{
				Documents: func(context.Context, uint64, uint64) (map[string][]string, error) {
					calls.Add(1)
					return nil, tc.err
				},
			})
			require.NoError(t, err)
			v.repairAfter = 200 * time.Millisecond
			stop := run(v)
			defer stop()

			require.Eventually(t, func() bool { return calls.Load() == 1 }, 3*retryInterval, 50*time.Millisecond)
			if tc.wantAgain {
				require.Eventually(t, func() bool { return calls.Load() > 1 }, 4*retryInterval, 50*time.Millisecond)
				return
			}
			require.Never(t, func() bool { return calls.Load() > 1 }, 4*retryInterval, 50*time.Millisecond)
		})
	}
}

// After a repair that requested nothing the wait before the next one doubles, up to
// maxRepairWait; after one that requested documents it is repairAfter again.
func TestRepairWaitAfter(t *testing.T) {
	v := &Verifier{repairAfter: repairAfter}
	cases := []struct {
		name      string
		wait      time.Duration
		requested int64
		want      time.Duration
	}{
		{name: "nothing requested", wait: repairAfter, want: 2 * repairAfter},
		{name: "nothing requested at the cap", wait: maxRepairWait, want: maxRepairWait},
		{name: "nothing requested near the cap", wait: maxRepairWait - time.Second, want: maxRepairWait},
		{name: "documents requested", wait: maxRepairWait, requested: 3, want: repairAfter},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, v.repairWaitAfter(tc.wait, tc.requested))
		})
	}
}

// An attestation the host never received is fetched from the generator that holds it, and the
// height verifies.
func TestRunRepairsMissingAttestation(t *testing.T) {
	ctx := context.Background()
	generator := newServedNode(t, true)
	host := newServedNode(t, true)
	addVerifiedBlockTable(t, host)
	b10 := newBlock(t, 10, "0x09", 1_700_000_000)
	b11 := newBlock(t, 11, b10.statement.Hash, 1_700_000_012)
	for _, n := range []*node.Node{generator, host} {
		addHeader(t, n, b10)
		addHeader(t, n, b11)
		attest(t, n, 0, b10.statement)
	}
	attest(t, generator, 1, b10.statement)
	connect(ctx, t, host, generator)

	v, err := New(host, tokensConfig(chain.Start{Block: 10, Hash: b10.statement.Hash}), tokens, Hooks{
		Documents: func(ctx context.Context, from, to uint64) (map[string][]string, error) {
			listed := make(map[string][]string)
			for _, col := range tokens.Generated() {
				for h := from; h <= min(to, 11); h++ {
					listed[col.Name] = append(listed[col.Name], documentIDs(ctx, t, generator, col, h)...)
				}
			}
			return listed, nil
		},
	})
	require.NoError(t, err)
	v.repairAfter = 200 * time.Millisecond
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, host)) > 0 }, 10*retryInterval, 50*time.Millisecond)
	require.Equal(t, b10.statement.Hash, verified(t, host)[0].Hash)
}

// A repair fetches every missing document, including those past the first batch.
func TestRepairFetchesEveryBatch(t *testing.T) {
	ctx := context.Background()
	generator := newServedNode(t, true)
	host := newServedNode(t, true)
	addVerifiedBlockTable(t, host)
	addHeader(t, generator, newBlock(t, 10, "0x09", 1_700_000_000))
	for i := range 2*syncBatch + 1 {
		add(t, generator, tokens.Evidence.Name, map[string]any{"blockNumber": 10, "asset": usd1, "records": fmt.Sprintf("%04x", i), "proof": "01"})
	}
	connect(ctx, t, host, generator)

	v, err := New(host, tokensConfig(chain.Start{}), tokens, Hooks{
		Documents: func(ctx context.Context, _, _ uint64) (map[string][]string, error) {
			return map[string][]string{tokens.Evidence.Name: documentIDs(ctx, t, generator, tokens.Evidence, 10)}, nil
		},
	})
	require.NoError(t, err)
	requested, err := v.repair(ctx, 10)
	require.NoError(t, err)

	want := documentIDs(ctx, t, generator, tokens.Evidence, 10)
	require.Len(t, want, 2*syncBatch+1)
	require.Equal(t, int64(len(want)), requested)
	require.ElementsMatch(t, want, documentIDs(ctx, t, host, tokens.Evidence, 10))
}

// connect connects host to generator and waits until generator answers a document sync for its
// Header at height 10.
func connect(ctx context.Context, t *testing.T, host, generator *node.Node) {
	t.Helper()
	addresses, err := generator.DB.PeerInfo(ctx)
	require.NoError(t, err)
	require.NoError(t, host.DB.Connect(ctx, addresses))
	headerID := documentIDs(ctx, t, generator, tokens.Header, 10)[0]
	require.Eventually(t, func() bool {
		syncCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		return host.DB.SyncDocuments(syncCtx, tokens.Header.Name, []string{headerID}) == nil
	}, 20*time.Second, 100*time.Millisecond, "the generator never answered a document sync")
}

// documentIDs returns the IDs of the documents n holds in col at height.
func documentIDs(ctx context.Context, t *testing.T, n *node.Node, col chain.Collection, height uint64) []string {
	t.Helper()
	res := n.DB.ExecRequest(ctx,
		fmt.Sprintf(`query { %s(filter: {%s: {_eq: %d}}) { _docID } }`, col.Name, col.HeightField, height))
	require.Empty(t, res.GQL.Errors)
	var ids []string
	for _, doc := range res.GQL.Data.(map[string]any)[col.Name].([]map[string]any) {
		ids = append(ids, doc["_docID"].(string))
	}
	return ids
}

// A height holds when the rule refuses it, or while it waits for documents once it has waited
// repairAfter with a later Header held, or stallAfter.
func TestRunCountsAHold(t *testing.T) {
	cases := []struct {
		name       string
		laterBlock bool
		refused    bool
		stallAfter time.Duration
		wantHeld   bool
	}{
		{name: "waiting for documents behind a later Header", laterBlock: true, stallAfter: time.Hour, wantHeld: true},
		{name: "waiting for documents, nothing later held", stallAfter: time.Hour},
		{name: "waiting for documents past stallAfter", stallAfter: retryInterval, wantHeld: true},
		{name: "refused by the rule", refused: true, stallAfter: time.Hour, wantHeld: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			b10 := newBlock(t, 10, "0x09", 1_700_000_000)
			addHeader(t, n, b10)
			attest(t, n, 0, b10.statement)
			start := chain.Start{Block: 10, Hash: b10.statement.Hash}
			if tc.refused {
				attest(t, n, 1, b10.statement)
				start.Hash = "0x" + strings.Repeat("0", 64)
			}
			if tc.laterBlock {
				addHeader(t, n, newBlock(t, 11, b10.statement.Hash, 1_700_000_012))
			}
			var held atomic.Int32
			v, err := New(n, tokensConfig(start), tokens, Hooks{Held: func(uint64) { held.Add(1) }})
			require.NoError(t, err)
			v.repairAfter = 200 * time.Millisecond
			v.stallAfter = tc.stallAfter
			stop := run(v)
			defer stop()

			if !tc.wantHeld {
				require.Never(t, func() bool { return held.Load() > 0 }, 3*retryInterval, 50*time.Millisecond)
				return
			}
			require.Eventually(t, func() bool { return held.Load() == 1 }, 3*retryInterval, 50*time.Millisecond)
		})
	}
}

// A held height is logged at error level when it starts to hold and when its reason changes, and
// at info level once it verifies.
func TestRunLogsAHoldOncePerReason(t *testing.T) {
	n := newVerifierNode(t)
	core, logs := observer.New(zap.InfoLevel)
	original := logger.Sugar
	logger.Sugar = zap.New(core).Sugar()
	t.Cleanup(func() { logger.Sugar = original })
	messages := func() []string {
		var m []string
		for _, entry := range logs.All() {
			m = append(m, entry.Message)
		}
		return m
	}
	level := func(i int) zapcore.Level { return logs.All()[i].Level }

	b100 := newBlock(t, 100, "0x99", 1_700_000_000)
	v := newVerifier(t, n, chain.Start{Block: 100, Hash: b100.statement.Hash})
	v.stallAfter = 2 * retryInterval
	stop := run(v)
	defer stop()
	// No document is held, so no group agrees, and 100 holds once it has waited stallAfter.
	require.Eventually(t, func() bool { return logs.Len() == 1 }, 4*retryInterval, 50*time.Millisecond)
	require.Never(t, func() bool { return logs.Len() > 1 }, 2*retryInterval, 50*time.Millisecond)
	require.Contains(t, messages()[0], "Block 100 is held")
	require.Contains(t, messages()[0], rule.ReasonNoAgreement)
	require.Equal(t, zapcore.ErrorLevel, level(0))

	// 100 verifies, and 101's signers agree on a block whose parent is not 100, which holds at once.
	addAttestedBlock(t, n, b100)
	addAttestedBlock(t, n, newBlock(t, 101, "0x77", 1_700_000_012))
	require.Eventually(t, func() bool { return logs.Len() == 3 }, 3*retryInterval, 50*time.Millisecond)
	require.Contains(t, messages()[1], "Block 100 verified after being held")
	require.Equal(t, zapcore.InfoLevel, level(1))
	require.Contains(t, messages()[2], "Block 101 is held")
	require.Contains(t, messages()[2], rule.ReasonParent)
	require.Equal(t, zapcore.ErrorLevel, level(2))
	require.Len(t, verified(t, n), 1)
}

// A held height checked again reports its hold and unlisted signer 2 once. When listed signer 1
// adds a valid signature the height verifies with both listed signers, so neither is dropped, and
// signer 2 is reported again at the next height.
func TestRunReportsEachResultOncePerHeight(t *testing.T) {
	n := newVerifierNode(t)
	b := newBlock(t, 100, "0x99", 1_700_000_000)
	addHeader(t, n, b)
	attest(t, n, 0, b.statement)
	attest(t, n, 2, b.statement)
	encoded, err := b.statement.Encode()
	require.NoError(t, err)
	// A DER signature with r = s = 1, which does not verify.
	add(t, n, tokens.BlockAttestation.Name, map[string]any{
		"blockNumber": int64(100), "blockHash": b.statement.Hash, "statement": hex.EncodeToString(encoded),
		"signatureType": sig.TypeES256K, "signer": signer(1), "signature": "3006020101020101",
	})

	var mu sync.Mutex
	dropped := make(map[string]int)
	var unlisted int
	var held []uint64
	v, err := New(n, tokensConfig(chain.Start{Block: 100, Hash: b.statement.Hash}), tokens, Hooks{
		Dropped: func(reason string) {
			mu.Lock()
			defer mu.Unlock()
			dropped[reason]++
		},
		Unlisted: func() {
			mu.Lock()
			defer mu.Unlock()
			unlisted++
		},
		Held: func(height uint64) {
			mu.Lock()
			defer mu.Unlock()
			held = append(held, height)
		},
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	// Three checks of the held height.
	time.Sleep(2*retryInterval + retryInterval/2)
	attest(t, n, 1, b.statement)
	require.Eventually(t, func() bool { return len(verified(t, n)) == 1 }, 3*retryInterval, 50*time.Millisecond)
	attest(t, n, 2, newBlock(t, 101, b.statement.Hash, 1_700_000_012).statement)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return unlisted == 2
	}, 3*retryInterval, 50*time.Millisecond)
	stop()

	require.Empty(t, dropped)
	// 101 may hold before stop returns; 100 held once.
	require.Equal(t, uint64(100), held[0])
	require.Equal(t, 1, len(slices.DeleteFunc(held, func(h uint64) bool { return h != 100 })))
}

// With two of three listed signers required, a listed signer that attested another block at a
// verified height is dropped once, when the height verifies, and not while it holds.
func TestRunDropsOnlyLeftOutSigners(t *testing.T) {
	n := newVerifierNode(t)
	b := newBlock(t, 100, "0x99", 1_700_000_000)
	other := newBlock(t, 100, "0x99", 1_700_000_001)
	addHeader(t, n, b)
	addHeader(t, n, other)
	attest(t, n, 0, b.statement)
	attest(t, n, 2, other.statement)

	var mu sync.Mutex
	dropped := make(map[string]int)
	config := tokensConfig(chain.Start{Block: 100, Hash: b.statement.Hash})
	config.Signers, config.Required = []string{signer(0), signer(1), signer(2)}, 2
	v, err := New(n, config, tokens, Hooks{Dropped: func(reason string) {
		mu.Lock()
		defer mu.Unlock()
		dropped[reason]++
	}})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	// Signers 0 and 2 are each below k on their own blocks while the height holds.
	time.Sleep(2*retryInterval + retryInterval/2)
	mu.Lock()
	require.Empty(t, dropped)
	mu.Unlock()
	attest(t, n, 1, b.statement)
	require.Eventually(t, func() bool { return len(verified(t, n)) == 1 }, 3*retryInterval, 50*time.Millisecond)
	stop()
	require.Equal(t, map[string]int{DroppedBelowK: 1}, dropped)
}

func TestDroppedReason(t *testing.T) {
	for reason, want := range map[string]string{
		rule.ReasonSignature:          DroppedSignature,
		rule.ReasonStatement:          DroppedStatement,
		rule.ReasonWrongBlock:         DroppedWrongBlock,
		rule.ReasonHeader:             DroppedHeader,
		rule.ReasonBadHeader:          DroppedBadHeader,
		rule.ReasonMissingClaim:       DroppedMissingClaim,
		rule.ReasonEmptyClaim:         DroppedEmptyClaim,
		rule.ReasonBelowK:             DroppedBelowK,
		rule.ReasonEvidence:           DroppedEvidence,
		rule.ReasonCapture:            DroppedCapture,
		rule.ReasonBadCapture:         DroppedBadCapture,
		"a reason from a newer codec": DroppedOther,
	} {
		require.Equal(t, want, droppedReason(reason), reason)
	}
}

// usdt is USDT's mint address on Solana.
const usdt = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"

// solanaConfig returns a tokens-mode chain on Solana mainnet with two of two listed signers and
// USDT, whose verification starts at start. Its tables are the test tables, named for Bsc__Mainnet.
func solanaConfig(start chain.Start) chain.Config {
	c := tokensConfig(start)
	c.CAIP2, c.Assets = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", []chain.Asset{{ID: usdt}}
	return c
}

// newSolanaBlock returns a synthetic Solana block at slot whose parent is the block at parentSlot.
// A block's hash is made from its slot, so it names its parent's hash. Its statement claims no USDT
// records, so no Evidence document is needed.
func newSolanaBlock(t *testing.T, slot, parentSlot uint64) block {
	t.Helper()
	hash := func(s uint64) common.Hash { return sha256.Sum256(binary.BigEndian.AppendUint64(nil, s)) }
	h := solana.Header{Slot: slot, ParentSlot: parentSlot, Hash: hash(slot), ParentHash: hash(parentSlot), Time: 1_797_623_559}
	raw, err := solana.EncodeHeader(h)
	require.NoError(t, err)
	return block{raw: raw, statement: statement.Statement{
		Chain: "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp", Number: slot, Hash: base58.Encode(h.Hash[:]),
		ParentHash: base58.Encode(h.ParentHash[:]), ParentNumber: parentSlot, Timestamp: h.Time * 1000,
		Status: statement.StatusFinalized, Extractor: "test", Filter: statement.FilterSolanaToken, HeaderHash: sha256.Sum256(raw),
		Claims: []statement.Claim{{Asset: usdt, Root: merkle.Root(nil)}},
	}}
}

// On Solana the verifier checks the attested slots above the last verified block, so the skipped
// slots 101 and 102 are passed over.
func TestRunPassesSkippedSlots(t *testing.T) {
	n := newVerifierNode(t)
	b100, b103, b104 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 103, 100), newSolanaBlock(t, 104, 103)
	for _, b := range []block{b100, b103, b104} {
		addAttestedBlock(t, n, b)
	}

	// The hooks run on the verifier's goroutine; stop waits for them before the test reads these.
	var verifiedHeights, unverified []uint64
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{
		Verified:   func(height uint64) { verifiedHeights = append(verifiedHeights, height) },
		Unverified: func(height uint64) { unverified = append(unverified, height) },
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 3 }, 5*retryInterval, 50*time.Millisecond)
	stop()
	got := verified(t, n)
	require.Equal(t, []string{b100.statement.Hash, b103.statement.Hash, b104.statement.Hash}, []string{got[0].Hash, got[1].Hash, got[2].Hash})
	require.Equal(t, []uint64{100, 103, 104}, verifiedHeights)
	// The lowest unverified height is the slot after the last verified block.
	require.Equal(t, []uint64{100, 101, 104, 105}, unverified)
}

// On Solana a block whose agreed parent is above the last verified block holds the chain while the
// host lacks that parent: the verifier repairs from the slot after the last verified block, and once
// the parent arrives it verifies the parent and then the block.
func TestRunRepairsAMissingParent(t *testing.T) {
	n := newVerifierNode(t)
	b100, b103, b105 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 103, 100), newSolanaBlock(t, 105, 103)
	addAttestedBlock(t, n, b100)
	addAttestedBlock(t, n, b105)

	var mu sync.Mutex
	var repaired [][2]uint64
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{
		Documents: func(_ context.Context, from, to uint64) (map[string][]string, error) {
			mu.Lock()
			defer mu.Unlock()
			repaired = append(repaired, [2]uint64{from, to})
			return map[string][]string{}, nil
		},
	})
	require.NoError(t, err)
	v.repairAfter = 200 * time.Millisecond
	stop := run(v)
	defer stop()

	repairs := func() [][2]uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(repaired)
	}
	require.Eventually(t, func() bool { return len(repairs()) > 0 }, 3*retryInterval, 50*time.Millisecond)
	require.Equal(t, [2]uint64{101, 101 + repairHeights - 1}, repairs()[0])
	require.Len(t, verified(t, n), 1)

	addAttestedBlock(t, n, b103)
	require.Eventually(t, func() bool { return len(verified(t, n)) == 3 }, 3*retryInterval, 50*time.Millisecond)
	got := verified(t, n)
	require.Equal(t, []string{b103.statement.Hash, b105.statement.Hash}, []string{got[1].Hash, got[2].Hash})
}

// On Solana the verifier waits for documents while no attestation is held above the last verified
// block, and checks the first block at start.block alone.
func TestVerifySolana(t *testing.T) {
	b100, b103 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 103, 100)
	verifiedB100 := &rule.Block{Number: 100, Hash: b100.statement.Hash}
	cases := []struct {
		name   string
		height uint64
		parent *rule.Block
		held   []block
	}{
		{name: "no attestation above the last verified block", height: 101, parent: verifiedB100, held: []block{b100}},
		{name: "no attestation at start.block, one above it", height: 100, held: []block{b103}},
		{name: "an attestation at the largest height a query can name", height: 101, parent: verifiedB100, held: []block{newSolanaBlock(t, math.MaxInt32, 100)}},
		{name: "an attestation above the heights a query can name", height: 101, parent: verifiedB100, held: []block{newSolanaBlock(t, math.MaxInt32+1, 100)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			for _, b := range tc.held {
				addAttestedBlock(t, n, b)
			}
			v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
			require.NoError(t, err)

			_, _, err = v.verify(t.Context(), tc.height, tc.parent)
			require.ErrorIs(t, err, errAwaitingDocuments)
		})
	}
}

// writer is one named way to write documents to a test node.
type writer struct {
	name  string
	write func(t *testing.T, n *node.Node)
}

// unsignedAt101 returns ways another node can write a BlockAttestation at slot 101 that no listed
// signer signed for that slot.
func unsignedAt101(t *testing.T) []writer {
	t.Helper()
	b101 := newSolanaBlock(t, 101, 100)
	encoded, err := b101.statement.Encode()
	require.NoError(t, err)
	other, err := newSolanaBlock(t, 103, 100).statement.Encode()
	require.NoError(t, err)
	sign := func(b []byte) string {
		hash := sha256.Sum256(b)
		return hex.EncodeToString(ecdsa.Sign(keys[0], hash[:]).Serialize())
	}
	// at101 writes a BlockAttestation at slot 101 over b in listed signer 0's name.
	at101 := func(t *testing.T, n *node.Node, b []byte, signature string) {
		t.Helper()
		add(t, n, tokens.BlockAttestation.Name, map[string]any{
			"blockNumber": int64(101), "blockHash": b101.statement.Hash, "statement": hex.EncodeToString(b),
			"signatureType": sig.TypeES256K, "signer": signer(0), "signature": signature,
		})
	}
	return []writer{
		{"an unlisted signer's block", func(t *testing.T, n *node.Node) { attest(t, n, 2, b101.statement) }},
		{"a signature that does not verify", func(t *testing.T, n *node.Node) { at101(t, n, encoded, "3006020101020101") }},
		{"a signed statement that does not decode", func(t *testing.T, n *node.Node) { at101(t, n, []byte{1}, sign([]byte{1})) }},
		{"a signed statement for slot 103", func(t *testing.T, n *node.Node) { at101(t, n, other, sign(other)) }},
	}
}

// On Solana the verifier passes over an attested slot where no group of listed signers agrees,
// whoever wrote its attestations, and verifies the next block whose parent is the last verified
// block.
func TestVerifySolanaPassesSlotsWithoutAgreement(t *testing.T) {
	b100, b101, b103 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 101, 100), newSolanaBlock(t, 103, 100)
	cases := append(unsignedAt101(t), writer{"a block one of two listed signers signed", func(t *testing.T, n *node.Node) {
		addHeader(t, n, b101)
		attest(t, n, 0, b101.statement)
	}})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			tc.write(t, n)
			addAttestedBlock(t, n, b103)
			v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
			require.NoError(t, err)

			got, _, err := v.verify(t.Context(), 101, &rule.Block{Number: 100, Hash: b100.statement.Hash})
			require.NoError(t, err)
			require.Equal(t, b103.statement.Hash, got.Hash)
		})
	}
}

// On Solana the verifier does not pass over a slot where a group of listed signers agrees, and when
// it verifies no block it reports why at the lowest slot a listed signer signed.
func TestVerifySolanaReportsTheSlotItWaitsAt(t *testing.T) {
	b100, b102 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 102, 100)
	b103, b104 := newSolanaBlock(t, 103, 102), newSolanaBlock(t, 104, 100)
	type waits struct {
		name  string
		write func(t *testing.T, n *node.Node)
		want  []string
	}
	cases := []waits{{
		name: "a block agreed with a parent the host lacks, below one agreed on the last verified block",
		write: func(t *testing.T, n *node.Node) {
			addAttestedBlock(t, n, b103)
			addAttestedBlock(t, n, b104)
		},
		want: []string{"block 103: ", rule.ReasonParent},
	}}
	for _, w := range unsignedAt101(t) {
		cases = append(cases, waits{
			name: w.name + " below a block one of two listed signers signed",
			write: func(t *testing.T, n *node.Node) {
				w.write(t, n)
				addHeader(t, n, b102)
				attest(t, n, 0, b102.statement)
				addAttestedBlock(t, n, b103)
			},
			want: []string{"block 102: ", rule.ReasonNoAgreement},
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			tc.write(t, n)
			v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
			require.NoError(t, err)

			_, _, err = v.verify(t.Context(), 101, &rule.Block{Number: 100, Hash: b100.statement.Hash})
			require.ErrorIs(t, err, errAwaitingDocuments)
			for _, want := range tc.want {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

// On Solana one try checks at most 2*scanHeights attested slots, so a block above that many slots
// without agreement is not reached in that try.
func TestVerifySolanaBoundsATry(t *testing.T) {
	b100 := newSolanaBlock(t, 100, 99)
	for _, passed := range []uint64{2*scanHeights - 1, 2 * scanHeights} {
		t.Run(fmt.Sprint(passed), func(t *testing.T) {
			n := newVerifierNode(t)
			for slot := uint64(101); slot <= 100+passed; slot++ {
				attest(t, n, 2, newSolanaBlock(t, slot, 100).statement)
			}
			next := newSolanaBlock(t, 101+passed, 100)
			addAttestedBlock(t, n, next)
			v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
			require.NoError(t, err)

			got, _, err := v.verify(t.Context(), 101, &rule.Block{Number: 100, Hash: b100.statement.Hash})
			if passed < 2*scanHeights {
				require.NoError(t, err)
				require.Equal(t, next.statement.Hash, got.Hash)
				return
			}
			require.ErrorIs(t, err, errAwaitingDocuments)
		})
	}
}

// On Solana a block above more slots without agreement than one try checks is verified by a later
// try, and each slot passed over on the way is reported once.
func TestRunPassesMoreSlotsThanOneTryChecks(t *testing.T) {
	n := newVerifierNode(t)
	b100 := newSolanaBlock(t, 100, 99)
	addAttestedBlock(t, n, b100)
	for slot := uint64(101); slot <= 100+2*scanHeights; slot++ {
		attest(t, n, 0, newSolanaBlock(t, slot, 100).statement)
	}
	next := newSolanaBlock(t, 101+2*scanHeights, 100)
	addAttestedBlock(t, n, next)

	// The hook runs on the verifier's goroutine; stop waits for it before the test reads dropped.
	var dropped []string
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{
		Dropped: func(reason string) { dropped = append(dropped, reason) },
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 2 }, 5*retryInterval, 50*time.Millisecond)
	stop()

	require.Equal(t, next.statement.Hash, verified(t, n)[1].Hash)
	require.Equal(t, slices.Repeat([]string{DroppedPassedOver}, 2*scanHeights), dropped)
}

// On Solana a slot passed over before its last document arrived is checked again: by the next try when
// it is among the lowest slots or an agreed block above it names it as its parent, and otherwise after
// the tries reach the highest attested slot.
func TestVerifySolanaReturnsToPassedSlots(t *testing.T) {
	b100 := newSolanaBlock(t, 100, 99)
	cases := []struct {
		name  string
		slot  uint64 // the block's slot
		child bool   // an agreed block one slot above names it as its parent
		tries int    // the most tries it takes once the document is held
	}{
		{name: "among the lowest slots", slot: 101, tries: 1},
		{name: "above the lowest slots", slot: 101 + scanHeights, tries: 4},
		{name: "above the lowest slots, below its agreed child", slot: 101 + scanHeights, child: true, tries: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newVerifierNode(t)
			late := newSolanaBlock(t, tc.slot, 100)
			addHeader(t, n, late)
			attest(t, n, 0, late.statement)
			if tc.child {
				addAttestedBlock(t, n, newSolanaBlock(t, tc.slot+1, tc.slot))
			}
			for slot := uint64(101); slot <= 100+3*scanHeights; slot++ {
				if slot != tc.slot {
					attest(t, n, 2, newSolanaBlock(t, slot, 100).statement)
				}
			}
			v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
			require.NoError(t, err)
			parent := &rule.Block{Number: 100, Hash: b100.statement.Hash}
			_, _, err = v.verify(t.Context(), 101, parent)
			require.ErrorIs(t, err, errAwaitingDocuments)

			attest(t, n, 1, late.statement)
			var got rule.Block
			for range tc.tries {
				if got, _, err = v.verify(t.Context(), 101, parent); err == nil {
					break
				}
			}
			require.NoError(t, err)
			require.Equal(t, late.statement.Hash, got.Hash)
		})
	}
}

// On Solana the reason for waiting stays the same while tries go on to higher slots, so the log does
// not repeat it in turns with another.
func TestVerifySolanaKeepsItsReason(t *testing.T) {
	n := newVerifierNode(t)
	b100 := newSolanaBlock(t, 100, 99)
	for slot := uint64(101); slot <= 100+3*scanHeights; slot++ {
		key := 2
		if slot == 101+scanHeights {
			key = 0
		}
		attest(t, n, key, newSolanaBlock(t, slot, 100).statement)
	}
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{})
	require.NoError(t, err)

	parent := &rule.Block{Number: 100, Hash: b100.statement.Hash}
	_, _, first := v.verify(t.Context(), 101, parent)
	_, _, second := v.verify(t.Context(), 101, parent)
	require.ErrorIs(t, first, errAwaitingDocuments)
	require.EqualError(t, second, first.Error())
}

// An unlisted attestation is reported once per slot: at a slot passed over, checked by every try, and at a slot above
// the next block, checked by tries before and after that block verifies.
func TestRunReportsAPassedSlotOnce(t *testing.T) {
	n := newVerifierNode(t)
	b100, b101, b102, b103 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 101, 100), newSolanaBlock(t, 102, 100), newSolanaBlock(t, 103, 102)
	addAttestedBlock(t, n, b100)
	attest(t, n, 2, b101.statement)
	addHeader(t, n, b102)
	attest(t, n, 0, b102.statement)
	attest(t, n, 2, b103.statement)

	var unlisted atomic.Int32
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{
		Unlisted: func() { unlisted.Add(1) },
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	// Two tries check slots 101 to 103 while slot 102 waits for its second signer.
	time.Sleep(retryInterval + retryInterval/2)
	attest(t, n, 1, b102.statement)
	require.Eventually(t, func() bool { return len(verified(t, n)) == 2 }, 5*retryInterval, 50*time.Millisecond)
	// Tries above slot 102 check slot 103 again.
	time.Sleep(retryInterval + retryInterval/2)
	stop()

	require.Equal(t, int32(2), unlisted.Load())
}

// A listed signer's block at a slot the verified block passes over is reported as passed over.
func TestRunReportsAPassedOverBlock(t *testing.T) {
	n := newVerifierNode(t)
	b100, b101, b102 := newSolanaBlock(t, 100, 99), newSolanaBlock(t, 101, 100), newSolanaBlock(t, 102, 100)
	addAttestedBlock(t, n, b100)
	addHeader(t, n, b101)
	attest(t, n, 0, b101.statement)
	addAttestedBlock(t, n, b102)

	// The hook runs on the verifier's goroutine; stop waits for it before the test reads dropped.
	var dropped []string
	v, err := New(n, solanaConfig(chain.Start{Block: 100, Hash: b100.statement.Hash}), tokens, Hooks{
		Dropped: func(reason string) { dropped = append(dropped, reason) },
	})
	require.NoError(t, err)
	stop := run(v)
	defer stop()
	require.Eventually(t, func() bool { return len(verified(t, n)) == 2 }, 5*retryInterval, 50*time.Millisecond)
	stop()

	require.Equal(t, []string{DroppedPassedOver}, dropped)
}

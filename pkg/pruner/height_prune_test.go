package pruner

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shinzonetwork/shinzo-host-client/pkg/attestation"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/sourcenetwork/defradb/node"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// The height fields come from the Ethereum chain table; heightTestSchema declares the same fields.
var evm = chain.EVM(chain.EthereumMainnet)

var (
	blockHeightField     = evm.Block.HeightField
	dependentHeightField = evm.Log.HeightField
	snapshotHeightField  = evm.SnapshotSignature.HeightField
)

const (
	blockCollection    = "Ethereum__Mainnet__Block"
	logCollection      = "Ethereum__Mainnet__Log"
	txCollection       = "Ethereum__Mainnet__Transaction"
	aleCollection      = "Ethereum__Mainnet__AccessListEntry"
	attRecCollection   = "Ethereum__Mainnet__AttestationRecord"
	snapshotCollection = "Ethereum__Mainnet__SnapshotSignature"
)

// heightTestSchema covers the cases the sweep tells apart: a block collection with its own height
// field, dependents on blockNumber, one on a differently named field, and one unindexed.
const heightTestSchema = `
type Ethereum__Mainnet__Block {
	number: Int @index
	hash: String
}
type Ethereum__Mainnet__Log {
	blockNumber: Int @index
	address: String
}
type Ethereum__Mainnet__Transaction {
	blockNumber: Int @index
	hash: String
}
type Ethereum__Mainnet__SnapshotSignature {
	endBlock: Int @index
	merkleRoot: String
}
type Ethereum__Mainnet__AccessListEntry {
	blockNumber: Int
	address: String
}
type Ethereum__Mainnet__AttestationRecord {
	attested_doc: String @index
	source_doc: [String]
	CIDs: [String]
	doc_type: String @index
	vote_count: Int @crdt(type: pcounter)
	blockNumber: Int @index
}
`

func heightTestCollections() CollectionConfig {
	return CollectionConfig{
		Block: chain.Collection{Name: blockCollection, HeightField: blockHeightField},
		Dependents: []chain.Collection{
			{Name: aleCollection, HeightField: dependentHeightField},
			{Name: logCollection, HeightField: dependentHeightField},
			{Name: txCollection, HeightField: dependentHeightField},
			{Name: attRecCollection, HeightField: dependentHeightField},
			{Name: snapshotCollection, HeightField: snapshotHeightField},
		},
	}
}

// newHeightTestPruner starts a DefraDB node on a temp store and returns a pruner wired to it.
func newHeightTestPruner(t *testing.T, cfg *Config) (*Pruner, *node.Node) {
	t.Helper()
	ctx := context.Background()

	nb := options.Node().SetDisableAPI(true).SetDisableP2P(true)
	nb.Store().SetPath(t.TempDir())

	n, err := node.New(ctx, nb)
	require.NoError(t, err)
	require.NoError(t, n.Start(ctx))
	t.Cleanup(func() { _ = n.Close(ctx) })

	_, err = n.DB.AddCollection(ctx, heightTestSchema)
	require.NoError(t, err)

	cfg.SetDefaults()
	p := NewPruner(cfg, n, &Cutoff{}, heightTestCollections())
	p.heightPrunable = p.resolveHeightPrunable(ctx)
	return p, n
}

func addHeightDoc(t *testing.T, n *node.Node, collection string, fields map[string]any) {
	t.Helper()
	ctx := context.Background()
	col, err := n.DB.GetCollectionByName(ctx, collection)
	require.NoError(t, err)
	doc, err := client.NewDocFromMap(ctx, fields, col.Version())
	require.NoError(t, err)
	require.NoError(t, col.AddDocument(ctx, doc))
}

// blockNumbers returns fieldName across a collection, so a test can assert which documents
// survived rather than only how many.
func blockNumbers(t *testing.T, n *node.Node, collection, fieldName string) []int64 {
	t.Helper()
	res := n.DB.ExecRequest(context.Background(),
		fmt.Sprintf("query { %s(order: {%s: ASC}) { %s } }", collection, fieldName, fieldName))
	require.Empty(t, res.GQL.Errors)

	data, ok := res.GQL.Data.(map[string]any)
	require.True(t, ok)

	var out []int64
	switch docs := data[collection].(type) {
	case []map[string]any:
		for _, d := range docs {
			n, parsed := parseBlockNumber(d[fieldName])
			require.True(t, parsed)
			out = append(out, n)
		}
	case []any:
		for _, raw := range docs {
			d, ok := raw.(map[string]any)
			require.True(t, ok)
			n, parsed := parseBlockNumber(d[fieldName])
			require.True(t, parsed)
			out = append(out, n)
		}
	}
	return out
}

func countHeightDocs(t *testing.T, n *node.Node, collection string) int {
	t.Helper()
	res := n.DB.ExecRequest(context.Background(), fmt.Sprintf("query { %s { _docID } }", collection))
	require.Empty(t, res.GQL.Errors)
	data, ok := res.GQL.Data.(map[string]any)
	require.True(t, ok)
	switch docs := data[collection].(type) {
	case []map[string]any:
		return len(docs)
	case []any:
		return len(docs)
	}
	return 0
}

// seedHeightBlocks writes one Block and one Log per block number in [from, to].
func seedHeightBlocks(t *testing.T, n *node.Node, from, to int) {
	t.Helper()
	for i := from; i <= to; i++ {
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: i, "hash": fmt.Sprintf("h%d", i)})
		addHeightDoc(t, n, logCollection, map[string]any{dependentHeightField: i, "address": fmt.Sprintf("a%d", i)})
	}
}

// seedLogs writes perHeight Logs at every block number in [from, to].
func seedLogs(t *testing.T, n *node.Node, from, to, perHeight int) {
	t.Helper()
	for i := from; i <= to; i++ {
		for j := range perHeight {
			addHeightDoc(t, n, logCollection, map[string]any{dependentHeightField: i, "address": fmt.Sprintf("a%d-%d", i, j)})
		}
	}
}

// heights returns the integers in [from, to].
func heights(from, to int64) []int64 {
	out := make([]int64, 0, to-from+1)
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

// With blocks 1-20 and a window of 5, the cutoff is 15.
func TestPruneTrimsBlocksAndDependentsToTheCutoff(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, int64(15), p.cutoff.Load())
	require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// A dependent collection can hold blocks the block collection has already dropped.
func TestPruneRemovesDependentTailBelowTheCutoff(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	for i := 16; i <= 20; i++ {
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: i, "hash": fmt.Sprintf("h%d", i)})
	}
	seedLogs(t, n, 1, 20, 1)

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// Block zero is a valid height, so each collection's sweep starts at 0.
func TestPruneHandlesBlockZero(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 0, 20)

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// A cycle deletes the lowest heights first across the collections and stops at its budget, so blocks
// go every cycle however many dependents sit below the cutoff. The next cycle carries on from the
// height the last one stopped in.
func TestPruneDeletesBlocksWithinTheBudgetWhenDependentsExceedIt(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5, MaxDocsPerCycle: 25})
	for i := 1; i <= 20; i++ {
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: i, "hash": fmt.Sprintf("h%d", i)})
	}
	seedLogs(t, n, 1, 20, 10)

	// 25 documents: heights 1 and 2 (10 Logs and a block each), then 3 Logs at height 3.
	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, heights(3, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, 200-23, countHeightDocs(t, n, logCollection))
	require.Equal(t, int64(25), p.GetMetrics().TotalDocsSubmitted)
	require.Equal(t, int64(2), p.GetMetrics().TotalBlocksPruned)

	// The other 7 Logs at 3 and block 3, height 4 in full, then 6 Logs at 5.
	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, heights(5, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, 200-23-23, countHeightDocs(t, n, logCollection))
}

// A block is deleted only once the dependents at its height are gone: 12 documents take height 1
// (10 Logs and its block) and one Log at height 2, so block 2 stays.
func TestPruneKeepsABlockUntilTheDependentsAtItsHeightAreGone(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5, MaxDocsPerCycle: 12})
	for i := 1; i <= 20; i++ {
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: i, "hash": fmt.Sprintf("h%d", i)})
	}
	seedLogs(t, n, 1, 20, 10)

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, heights(2, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, 200-11, countHeightDocs(t, n, logCollection))
}

// Documents with no height are never selected, and more of them than a page holds cannot fill a page
// and hold the sweep back.
func TestPruneIsNotHeldBackByDocumentsWithNoHeight(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5, MaxDocsPerCycle: 3})
	seedHeightBlocks(t, n, 1, 20)
	for i := range purgeBatchSize + 1 {
		addHeightDoc(t, n, logCollection, map[string]any{"address": fmt.Sprintf("no-height-%d", i)})
	}

	for range 15 {
		require.NoError(t, p.runPrune(context.Background()))
	}

	require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, 5+purgeBatchSize+1, countHeightDocs(t, n, logCollection))
}

// A collection with more documents due than one page is read again within the same cycle.
func TestPruneReadsMoreThanOnePagePerCycle(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)
	seedLogs(t, n, 1, 11, 100)

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// Without any block held there is no cutoff, and nothing goes.
func TestPruneHasNoCutoffWithoutBlocks(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedLogs(t, n, 50, 50, 1)

	require.NoError(t, p.runPrune(context.Background()))

	require.Zero(t, p.cutoff.Load())
	require.Equal(t, []int64{50}, blockNumbers(t, n, logCollection, dependentHeightField))
}

// Once blocks up to 120 arrive, the next cycle raises the cutoff in one step to 115: the highest
// block less 5.
func TestPruneCutoffFollowsTheChain(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)
	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, int64(15), p.cutoff.Load())

	seedHeightBlocks(t, n, 21, 120)
	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, int64(115), p.cutoff.Load())
	require.Equal(t, heights(116, 120), blockNumbers(t, n, blockCollection, blockHeightField))
}

// The cutoff is published before the first delete, so the rule refuses what the sweep removes.
func TestPrunePublishesTheCutoffBeforeDeleting(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)
	var seen []int64
	p.purgeDocs = func(context.Context, []client.DocID) error {
		seen = append(seen, p.cutoff.Load())
		return nil
	}

	require.NoError(t, p.runPrune(context.Background()))

	require.NotEmpty(t, seen)
	for _, cutoff := range seen {
		require.Equal(t, int64(15), cutoff)
	}
}

// The first cycle runs when the pruner starts, so the cutoff is published without waiting an interval.
func TestPrunePublishesTheCutoffWhenItStarts(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5, IntervalSeconds: 3600})
	seedHeightBlocks(t, n, 1, 20)

	require.NoError(t, p.Start(context.Background()))
	t.Cleanup(func() { p.Stop(context.Background()) })

	require.Eventually(t, func() bool { return p.cutoff.Load() == 15 }, 5*time.Second, 10*time.Millisecond)
}

// A dependent that cannot be read or deleted does not hold the blocks back: they still go up to the
// cutoff, and the dependent is left for a later cycle.
func TestPruneGoesPastADependentThatFails(t *testing.T) {
	t.Run("read fails", func(t *testing.T) {
		p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
		seedHeightBlocks(t, n, 1, 20)
		p.heightPrunable = []chain.Collection{{Name: logCollection, HeightField: "noSuchField"}}

		require.NoError(t, p.runPrune(context.Background()))

		require.Equal(t, heights(16, 20), blockNumbers(t, n, blockCollection, blockHeightField))
		require.Len(t, blockNumbers(t, n, logCollection, dependentHeightField), 20)
	})

	t.Run("delete fails", func(t *testing.T) {
		p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
		seedHeightBlocks(t, n, 1, 20)
		var sizes []int
		p.purgeDocs = func(_ context.Context, ids []client.DocID) error {
			sizes = append(sizes, len(ids))
			if len(sizes) == 1 {
				return errors.New("purge failed")
			}
			return nil
		}

		require.NoError(t, p.runPrune(context.Background()))

		// The Log at height 1 fails, then the 15 blocks up to the cutoff go in one batch.
		require.Equal(t, []int{1, 15}, sizes)
	})
}

// A batch whose delete fails is read again from the same position the next cycle.
func TestPruneRetriesAFailedBatchNextCycle(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	for i := 16; i <= 20; i++ {
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: i, "hash": fmt.Sprintf("h%d", i)})
	}
	seedLogs(t, n, 1, 20, 1)
	var failedDocs int
	p.purgeDocs = func(_ context.Context, ids []client.DocID) error {
		failedDocs = len(ids)
		// Only the first delete fails: with the hook cleared, later deletes go to DefraDB.
		p.purgeDocs = nil
		return errors.New("purge failed")
	}

	require.NoError(t, p.runPrune(context.Background()))
	// The failed batch held the Logs at 1 to 15.
	require.Equal(t, 15, failedDocs)
	require.Equal(t, heights(1, 20), blockNumbers(t, n, logCollection, dependentHeightField))

	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// The sweep resumes each collection where it got to, so a document that arrives below that point
// waits for the hourly pass from each collection's lowest height.
func TestPruneReachesDocumentsBelowTheSweepOnTheBottomPass(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	clock := time.Unix(1_700_000_000, 0)
	p.now = func() time.Time { return clock }
	seedHeightBlocks(t, n, 1, 20)
	require.NoError(t, p.runPrune(context.Background()))

	seedLogs(t, n, 3, 3, 1)
	clock = clock.Add(time.Minute)
	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, append([]int64{3}, heights(16, 20)...), blockNumbers(t, n, logCollection, dependentHeightField))

	clock = clock.Add(bottomPassInterval)
	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
}

// A dependent whose height field carries no index is skipped, so its documents survive the sweep.
func TestPruneSkipsUnindexedHeightField(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})

	require.Equal(t, []chain.Collection{
		{Name: logCollection, HeightField: dependentHeightField},
		{Name: txCollection, HeightField: dependentHeightField},
		{Name: attRecCollection, HeightField: dependentHeightField},
		{Name: snapshotCollection, HeightField: snapshotHeightField},
	}, p.heightPrunable)

	seedHeightBlocks(t, n, 1, 20)
	for i := 1; i <= 20; i++ {
		addHeightDoc(t, n, aleCollection, map[string]any{dependentHeightField: i, "address": fmt.Sprintf("a%d", i)})
	}

	require.NoError(t, p.runPrune(context.Background()))

	require.Len(t, blockNumbers(t, n, aleCollection, dependentHeightField), 20)
}

// A snapshot is retained on the newest block it covers, not on a blockNumber field. The sweep
// orders on whichever field the collection declares.
func TestPruneUsesTheCollectionsOwnHeightField(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)
	// The cutoff is 15, so the first two snapshots are at or below it and the last two are not.
	for _, end := range []int{5, 10, 16, 20} {
		addHeightDoc(t, n, snapshotCollection,
			map[string]any{snapshotHeightField: end, "merkleRoot": fmt.Sprintf("r%d", end)})
	}

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, []int64{16, 20}, blockNumbers(t, n, snapshotCollection, snapshotHeightField))
}

// Attestation records go at the same cutoff as the blocks they attest.
func TestPruneSweepsAttestationRecordsAtTheCutoff(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	seedHeightBlocks(t, n, 1, 20)
	for _, height := range []int{5, 15, 16} {
		addHeightDoc(t, n, attRecCollection,
			map[string]any{dependentHeightField: height, "attested_doc": fmt.Sprintf("d%d", height)})
	}

	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, []int64{16}, blockNumbers(t, n, attRecCollection, dependentHeightField))
}

// A node bootstrapped with historical blocks keeps them, and publishes no cutoff.
func TestRetainHistorySuppressesHeightPrune(t *testing.T) {
	p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
	p.SetRetainHistory(true)
	seedHeightBlocks(t, n, 1, 20)

	require.NoError(t, p.runPrune(context.Background()))

	require.Zero(t, p.cutoff.Load())
	require.Len(t, blockNumbers(t, n, blockCollection, blockHeightField), 20)
	require.Len(t, blockNumbers(t, n, logCollection, dependentHeightField), 20)
}

// On a tokens-mode chain the cutoff stays below the last verified block, at floor-1, and a pruner
// whose verifier has not set the floor deletes nothing. Blocks 1-20 with a window of 5 give a
// cutoff of 15 without a floor.
func TestPruneKeepsTheLastVerifiedBlock(t *testing.T) {
	cases := []struct {
		name       string
		floor      int64
		wantCutoff int64
	}{
		{"floor not set", 0, 0},
		{"floor above the window", 100, 15},
		{"floor inside the window", 10, 8},
		{"floor at the second block", 2, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
			seedHeightBlocks(t, n, 1, 20)
			floor := &Floor{}
			floor.Raise(tc.floor)
			p.SetFloor(floor)

			require.NoError(t, p.runPrune(context.Background()))

			require.Equal(t, tc.wantCutoff, p.cutoff.Load())
			require.Equal(t, heights(tc.wantCutoff+1, 20), blockNumbers(t, n, blockCollection, blockHeightField))
		})
	}
}

// observeLogs captures zap logs emitted during a test and restores logger.Sugar on cleanup.
func observeLogs(t *testing.T, level zapcore.Level) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(level)
	prev := logger.Sugar
	logger.Sugar = zap.New(core).Sugar()
	t.Cleanup(func() { logger.Sugar = prev })
	return logs
}

// newAttestedTestPruner starts a test pruner configured with AttestationRecord as its Layer 1
// attested-height source, matching full-mode production configuration.
func newAttestedTestPruner(t *testing.T, cfg *Config, minAttestations int) (*Pruner, *node.Node) {
	t.Helper()
	p, n := newHeightTestPruner(t, cfg)
	p.collections.Prefix = chain.EthereumMainnet
	p.collections.Attestation = chain.Collection{Name: attRecCollection, HeightField: dependentHeightField}
	p.SetMinAttestations(minAttestations)
	return p, n
}

// postAttestation writes votes distinct indexer attestations for blockNum through
// attestation.PostAttestationRecord so the pcounter CRDT vote_count is exercised end-to-end.
func postAttestation(t *testing.T, n *node.Node, blockNum int64, votes int) {
	t.Helper()
	ctx := context.Background()
	for v := range votes {
		bn := blockNum
		_, err := attestation.PostAttestationRecord(ctx, n, attRecCollection, &attestation.Record{
			AttestedDocID: fmt.Sprintf("block:%d:root", blockNum),
			SourceDocIDs:  []string{fmt.Sprintf("indexer-%d", v+1)},
			CIDs:          []string{fmt.Sprintf("cid-%d", blockNum)},
			DocType:       "Block",
			VoteCount:     1,
			BlockNumber:   &bn,
		})
		require.NoError(t, err)
	}
}

// Layer 1: unattested forged Block documents — even more than max_blocks of them — are ignored
// when Attestation is configured, so the cutoff follows only attested heights.
func TestPruneIgnoresUnattestedForgedBlocks(t *testing.T) {
	const forgedBase = 888_777_666
	p, n := newAttestedTestPruner(t, &Config{Enabled: true, MaxBlocks: 5}, 1)
	seedHeightBlocks(t, n, 1, 20)
	for i := int64(1); i <= 20; i++ {
		postAttestation(t, n, i, 1)
	}
	var forged []int64
	for i := range 10 {
		h := int64(forgedBase + i)
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: int(h), "hash": "0xtesthash"})
		forged = append(forged, h)
	}

	logs := observeLogs(t, zapcore.InfoLevel)
	require.NoError(t, p.runPrune(context.Background()))

	require.Equal(t, int64(15), p.cutoff.Load())
	require.Equal(t, append(heights(16, 20), forged...), blockNumbers(t, n, blockCollection, blockHeightField))
	require.Equal(t, heights(16, 20), blockNumbers(t, n, logCollection, dependentHeightField))
	require.Empty(t, logs.FilterLevelExact(zapcore.WarnLevel).All())
}

// Layer 1: attestation records whose pcounter vote_count is below minAttestations are ignored, and
// raising vote_count to minAttestations advances the cutoff on the next cycle.
func TestPruneRequiresMinAttestationsVoteCount(t *testing.T) {
	const forgedHeight = 888_777_666
	p, n := newAttestedTestPruner(t, &Config{Enabled: true, MaxBlocks: 5}, 2)
	seedHeightBlocks(t, n, 1, 20)
	addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: forgedHeight, "hash": "0xtesthash"})

	for i := int64(1); i <= 18; i++ {
		postAttestation(t, n, i, 2)
	}
	// Blocks 19, 20 and the forged block only have 1 vote (< 2), so they must not advance cutoff.
	postAttestation(t, n, 19, 1)
	postAttestation(t, n, 20, 1)
	postAttestation(t, n, forgedHeight, 1)

	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, int64(13), p.cutoff.Load())
	require.Equal(t, append(heights(14, 20), forgedHeight), blockNumbers(t, n, blockCollection, blockHeightField))

	// A second vote on block 20 increments the pcounter CRDT from 1 to 2 and advances the cutoff.
	bn := int64(20)
	created, err := attestation.PostAttestationRecord(context.Background(), n, attRecCollection, &attestation.Record{
		AttestedDocID: "block:20:root",
		SourceDocIDs:  []string{"indexer-2"},
		CIDs:          []string{"cid-20"},
		DocType:       "Block",
		VoteCount:     1,
		BlockNumber:   &bn,
	})
	require.NoError(t, err)
	require.False(t, created)

	require.NoError(t, p.runPrune(context.Background()))
	require.Equal(t, int64(15), p.cutoff.Load())
	require.Equal(t, append(heights(16, 20), forgedHeight), blockNumbers(t, n, blockCollection, blockHeightField))
}

// Layer 1: without any qualifying AttestationRecord, the cycle skips cleanly without setting a
// cutoff or deleting anything, even when blocks (or forged blocks) are stored.
func TestPruneSkipsCycleWithoutQualifyingAttestations(t *testing.T) {
	for _, minAttest := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("minAttestations=%d", minAttest), func(t *testing.T) {
			p, n := newAttestedTestPruner(t, &Config{Enabled: true, MaxBlocks: 5}, minAttest)
			seedHeightBlocks(t, n, 1, 20)
			addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: 888_777_666, "hash": "0xtesthash"})
			if minAttest > 1 {
				postAttestation(t, n, 20, 1)
			}

			require.NoError(t, p.runPrune(context.Background()))

			require.Zero(t, p.cutoff.Load())
			require.Len(t, blockNumbers(t, n, blockCollection, blockHeightField), 21)
			require.Len(t, blockNumbers(t, n, logCollection, dependentHeightField), 20)
		})
	}
}

// Layer 1 + Layer 2 combined: even when a forged high Block is accompanied by forged
// AttestationRecord(s) meeting minAttestations, nthBlockHeight clamps the cutoff to the real local
// block window, preserves real blocks, emits a warning, and avoids reporting the forged range.
func TestPruneClampsForgedAttestedBlocksWithNthBlockHeight(t *testing.T) {
	t.Run("single forged attested block", func(t *testing.T) {
		const forgedHeight = 888_777_666
		p, n := newAttestedTestPruner(t, &Config{Enabled: true, MaxBlocks: 5}, 1)
		seedHeightBlocks(t, n, 1, 20)
		for i := int64(1); i <= 20; i++ {
			postAttestation(t, n, i, 1)
		}
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: forgedHeight, "hash": "0xtesthash"})
		postAttestation(t, n, forgedHeight, 3)

		logs := observeLogs(t, zapcore.InfoLevel)
		require.NoError(t, p.runPrune(context.Background()))

		// 5th newest block among [888777666, 20, 19, 18, 17, ...] is 17 -> cutoff clamped to 16.
		require.Equal(t, int64(16), p.cutoff.Load())
		require.Equal(t, append(heights(17, 20), forgedHeight), blockNumbers(t, n, blockCollection, blockHeightField))
		require.Equal(t, heights(17, 20), blockNumbers(t, n, logCollection, dependentHeightField))

		warns := logs.FilterLevelExact(zapcore.WarnLevel).All()
		require.Len(t, warns, 1)
		require.Contains(t, warns[0].Message, "clamping cutoff")
		require.Contains(t, warns[0].Message, fmt.Sprintf("%d", forgedHeight))

		// recordCycle must not report the forged height as the kept upper bound.
		for _, entry := range logs.FilterLevelExact(zapcore.InfoLevel).All() {
			require.NotContains(t, entry.Message, fmt.Sprintf("%d", forgedHeight))
		}
	})

	t.Run("multiple forged attested blocks below max_blocks", func(t *testing.T) {
		const forgedBase = 888_777_666
		p, n := newAttestedTestPruner(t, &Config{Enabled: true, MaxBlocks: 5}, 1)
		seedHeightBlocks(t, n, 1, 20)
		for i := int64(1); i <= 20; i++ {
			postAttestation(t, n, i, 1)
		}
		var forged []int64
		for i := range 3 {
			h := int64(forgedBase + i)
			addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: int(h), "hash": "0xtesthash"})
			postAttestation(t, n, h, 2)
			forged = append(forged, h)
		}

		require.NoError(t, p.runPrune(context.Background()))

		// 5th newest block among [f+2, f+1, f, 20, 19, ...] is 19 -> cutoff clamped to 18.
		require.Equal(t, int64(18), p.cutoff.Load())
		require.Equal(t, append(heights(19, 20), forged...), blockNumbers(t, n, blockCollection, blockHeightField))
		require.Equal(t, heights(19, 20), blockNumbers(t, n, logCollection, dependentHeightField))
	})
}

// Layer 2 standalone (no Attestation configured, e.g. tokens-mode chains): nthBlockHeight clamps a
// forged future height and skips pruning whenever fewer than max_blocks blocks exist.
func TestPruneLayer2StandaloneClampsForgedHeightAndSmallStores(t *testing.T) {
	t.Run("clamps forged future block without attestation collection", func(t *testing.T) {
		const forgedHeight = 888_777_666
		p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
		seedHeightBlocks(t, n, 1, 20)
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: forgedHeight, "hash": "0xtesthash"})

		logs := observeLogs(t, zapcore.InfoLevel)
		require.NoError(t, p.runPrune(context.Background()))

		require.Equal(t, int64(16), p.cutoff.Load())
		require.Equal(t, append(heights(17, 20), forgedHeight), blockNumbers(t, n, blockCollection, blockHeightField))
		require.Equal(t, heights(17, 20), blockNumbers(t, n, logCollection, dependentHeightField))
		require.Len(t, logs.FilterLevelExact(zapcore.WarnLevel).All(), 1)
		for _, entry := range logs.FilterLevelExact(zapcore.InfoLevel).All() {
			require.NotContains(t, entry.Message, fmt.Sprintf("%d", forgedHeight))
		}
	})

	t.Run("fewer than max_blocks blocks stored deletes nothing", func(t *testing.T) {
		const forgedHeight = 888_777_666
		p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
		seedHeightBlocks(t, n, 1, 3)
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: forgedHeight, "hash": "0xtesthash"})

		require.NoError(t, p.runPrune(context.Background()))

		require.Zero(t, p.cutoff.Load())
		require.Equal(t, []int64{1, 2, 3, forgedHeight}, blockNumbers(t, n, blockCollection, blockHeightField))
		require.Equal(t, heights(1, 3), blockNumbers(t, n, logCollection, dependentHeightField))
	})

	t.Run("nth newest block at height zero yields no positive cutoff", func(t *testing.T) {
		const forgedHeight = 888_777_666
		p, n := newHeightTestPruner(t, &Config{Enabled: true, MaxBlocks: 5})
		seedHeightBlocks(t, n, 0, 3)
		addHeightDoc(t, n, blockCollection, map[string]any{blockHeightField: forgedHeight, "hash": "0xtesthash"})

		require.NoError(t, p.runPrune(context.Background()))

		require.Zero(t, p.cutoff.Load())
		require.Equal(t, []int64{0, 1, 2, 3, forgedHeight}, blockNumbers(t, n, blockCollection, blockHeightField))
		require.Equal(t, heights(0, 3), blockNumbers(t, n, logCollection, dependentHeightField))
	})
}

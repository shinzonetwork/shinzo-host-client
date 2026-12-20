//go:build integration

package integration

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	node "github.com/shinzonetwork/shinzo-host-client/pkg/defrasdk"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/sourcenetwork/defradb/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shinzonetwork/shinzo-host-client/pkg/attestation"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	"github.com/shinzonetwork/shinzo-host-client/pkg/host"
	localschema "github.com/shinzonetwork/shinzo-host-client/pkg/schema"
)

const prefix = "Testchain__Devnet"

// A generator's block reaches the host over P2P, and the host records an attestation for it.
func TestHostAttestsGeneratorBlock(t *testing.T) {
	ctx := context.Background()
	gen := startStandIn(t, prefix)
	h := startHost(t, []chain.Config{gen.config})
	gen.waitForHost(t, h)
	cols := gen.cols

	// The stand-in writes a block's documents, then a BlockSignature over their head CIDs signed with
	// a secp256k1 key, the way the generator's block handler signs a block.
	const blockNumber = 1000
	blockCols := []chain.Collection{cols.Block, cols.Transaction, cols.Log, cols.AccessListEntry}
	for _, col := range blockCols {
		addDocument(ctx, t, gen.node, col.Name, map[string]any{col.HeightField: blockNumber})
	}
	cids := headCIDs(ctx, t, gen.node, blockCols, blockNumber)
	require.Len(t, cids, len(blockCols))

	key, err := crypto.GenerateKey(crypto.KeyTypeSecp256k1)
	require.NoError(t, err)
	root := node.ComputeMerkleRoot(cids)
	signature, err := key.Sign(root)
	require.NoError(t, err)
	signed := make([]string, len(cids))
	for i, id := range cids {
		signed[i] = id.String()
	}
	sort.Strings(signed)
	addDocument(ctx, t, gen.node, cols.BlockSignature.Name, map[string]any{
		"blockNumber":       blockNumber,
		"merkleRoot":        hex.EncodeToString(root),
		"cidCount":          len(signed),
		"cids":              signed,
		"signatureType":     "ES256K",
		"signatureIdentity": key.GetPublic().String(),
		"signatureValue":    hex.EncodeToString(signature),
	})

	// The host does not compare a record's CIDs with the documents it holds, so the test checks
	// both: the host holds the signed documents, and it records the block as attested by the key.
	height := int64(blockNumber)
	want := attestation.Record{
		AttestedDocID: fmt.Sprintf("block:%d:%s", blockNumber, hex.EncodeToString(root)),
		SourceDocIDs:  []string{key.GetPublic().String()},
		CIDs:          signed,
		DocType:       "Block",
		VoteCount:     1,
		BlockNumber:   &height,
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var held []string
		for _, col := range blockCols {
			query := fmt.Sprintf("%s(filter: {%s: {_eq: %d}}) { _version { cid } }", col.Name, col.HeightField, blockNumber)
			docs, err := defradb.QueryArray[versioned](ctx, h.DefraNode, query)
			if !assert.NoError(c, err) {
				return
			}
			for _, doc := range docs {
				for _, v := range doc.Version {
					held = append(held, v.CID)
				}
			}
		}
		assert.ElementsMatch(c, signed, held)

		query := cols.AttestationRecord.Name + " { attested_doc source_doc CIDs doc_type vote_count blockNumber }"
		records, err := defradb.QueryArray[attestation.Record](ctx, h.DefraNode, query)
		if assert.NoError(c, err) {
			assert.Equal(c, []attestation.Record{want}, records)
		}
	}, 10*time.Second, 50*time.Millisecond)
}

// Each configured chain's blocks reach the host.
func TestHostReceivesEveryChain(t *testing.T) {
	ctx := context.Background()
	gens := []standIn{startStandIn(t, prefix), startStandIn(t, "Otherchain__Devnet")}
	h := startHost(t, []chain.Config{gens[0].config, gens[1].config})
	for _, gen := range gens {
		gen.waitForHost(t, h)
		addDocument(ctx, t, gen.node, gen.cols.Block.Name, map[string]any{gen.cols.Block.HeightField: 1000})
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, gen := range gens {
			blocks, err := defradb.QueryArray[map[string]any](ctx, h.DefraNode, gen.cols.Block.Name+" { _docID }")
			if assert.NoError(c, err) {
				assert.Len(c, blocks, 1, gen.cols.Block.Name)
			}
		}
	}, 10*time.Second, 50*time.Millisecond)
}

// standIn stands in for one chain's generator: a DefraDB node that publishes the chain's tables,
// and a server for their schema.
type standIn struct {
	cols   chain.Collections
	node   *node.Node
	config chain.Config // the host's chains entry for this stand-in
}

// startStandIn starts a stand-in generator for the chain with chainPrefix.
func startStandIn(t *testing.T, chainPrefix string) standIn {
	t.Helper()
	ctx := context.Background()
	cols := chain.EVM(chainPrefix)
	fixture, err := os.ReadFile("../pkg/schema/testdata/generator_schema.graphql")
	require.NoError(t, err)
	sdl := strings.ReplaceAll(string(fixture), chain.EthereumMainnet, chainPrefix)

	_, p2pKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	opts := options.Node().SetDisableAPI(true)
	opts.P2P().SetEnablePubSub(true).SetListenAddresses("/ip4/127.0.0.1/tcp/0").SetPrivateKey(p2pKey)
	opts.Store().SetPath(t.TempDir())
	n, err := node.New(ctx, opts)
	require.NoError(t, err)
	require.NoError(t, n.Start(ctx))
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	_, err = n.DB.AddCollection(ctx, sdl)
	require.NoError(t, err)
	var generated []string
	for _, col := range cols.Generated() {
		generated = append(generated, col.Name)
	}
	require.NoError(t, n.DB.AddP2PCollections(ctx, generated))
	addrs, err := n.DB.PeerInfo(ctx)
	require.NoError(t, err)

	schemaServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(localschema.Response{Network: chainPrefix, Schema: sdl}))
	}))
	t.Cleanup(schemaServer.Close)

	return standIn{
		cols:   cols,
		node:   n,
		config: chain.Config{Prefix: chainPrefix, Generators: []chain.Generator{{URL: schemaServer.URL, Peer: n.PeerID() + "@" + addrs[0]}}},
	}
}

// waitForHost requires h's tables for g's chain to have g's collection IDs, then waits until g has
// h as an active pinc peer. The SDK relays no topic join events under pinc, so connection is the
// readiness signal.
func (g standIn) waitForHost(t *testing.T, h *host.Host) {
	t.Helper()
	ctx := context.Background()
	for _, name := range g.cols.Subscribed() {
		genCol, err := g.node.DB.GetCollectionByName(ctx, name)
		require.NoError(t, err)
		hostCol, err := h.DefraNode.DB.GetCollectionByName(ctx, name)
		require.NoError(t, err)
		require.Equal(t, genCol.CollectionID(), hostCol.CollectionID(), name)
	}
	// A pinc peer id is the hex of the node's Ed25519 public key.
	hostID := h.DefraNode.PeerID()
	require.NotEmpty(t, hostID)
	require.Eventually(t, func() bool {
		active, err := g.node.DB.ActivePeers(ctx)
		return err == nil && slices.ContainsFunc(active, func(p string) bool { return strings.HasPrefix(p, hostID+"@") })
	}, 10*time.Second, 50*time.Millisecond, "the host did not connect")
}

// startHost starts a host serving chains.
func startHost(t *testing.T, chains []chain.Config) *host.Host {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	healthAddr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())

	// StartHosting binds the host to the machine's LAN address, so the test needs a default route.
	cfg := *host.DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = "127.0.0.1:0"
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = healthAddr.Port
	cfg.HostConfig.LensRegistryPath = t.TempDir()
	cfg.Chains = chains
	h, err := host.StartHosting(&cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(ctx))
	})
	return h
}

// addDocument writes fields as a new document in the collection named collection on n.
func addDocument(ctx context.Context, t *testing.T, n *node.Node, collection string, fields map[string]any) {
	t.Helper()
	col, err := n.DB.GetCollectionByName(ctx, collection)
	require.NoError(t, err)
	doc, err := client.NewDocFromMap(ctx, fields, col.Version())
	require.NoError(t, err)
	require.NoError(t, col.AddDocument(ctx, doc))
}

// versioned is a document's commit CIDs.
type versioned struct {
	Version []struct {
		CID string `json:"cid"`
	} `json:"_version"`
}

// headCIDs returns the commit CIDs of the documents at height blockNumber in cols on n, the CIDs a
// generator signs for the block.
func headCIDs(ctx context.Context, t *testing.T, n *node.Node, cols []chain.Collection, blockNumber int) []cid.Cid {
	t.Helper()
	var cids []cid.Cid
	for _, col := range cols {
		query := fmt.Sprintf("%s(filter: {%s: {_eq: %d}}) { _version { cid } }", col.Name, col.HeightField, blockNumber)
		docs, err := defradb.QueryArray[versioned](ctx, n, query)
		require.NoError(t, err)
		for _, doc := range docs {
			for _, v := range doc.Version {
				id, err := cid.Decode(v.CID)
				require.NoError(t, err)
				cids = append(cids, id)
			}
		}
	}
	return cids
}

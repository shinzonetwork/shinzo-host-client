// Package defrasdk keeps the host's call shapes (Go DefraDB's client types
// and options) on top of defradb-go-sdk, whose methods take and return JSON.
package defrasdk

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"strings"

	sdk "github.com/sourcenetwork/defradb-go-sdk"
	"github.com/sourcenetwork/defradb/acp/identity"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/sourcenetwork/defradb/crypto"
	"github.com/sourcenetwork/defradb/node"
)

// Node is a defradb.rs node configured with Go DefraDB's node options.
// Set the exported fields before Start.
type Node struct {
	// DB is the started node's database, nil until Start.
	DB *DB
	// APIURL is the address the host's API server bound, set by the host.
	APIURL string
	// ReplicationFilter decides which documents the node replicates.
	ReplicationFilter ReplicationFilter
	// PincHubs are the pinc hubs (`<id>@<ip:port>`) the node joins.
	PincHubs []string
	// StoreFileSize is the store's value log file size in bytes, 0 for the default.
	StoreFileSize int64

	opts   *options.NodeOptions
	peerID string
}

// New is a node with Go DefraDB's default options and opts applied.
func New(_ context.Context, opts ...options.Enumerable[options.NodeOptions]) (*Node, error) {
	resolved := node.DefaultNodeOptions()
	applyOptions(&resolved, opts...)
	return &Node{opts: &resolved}, nil
}

// Options are the node's resolved options.
func (n *Node) Options() *options.NodeOptions {
	return n.opts
}

// PeerID is the node's pinc peer id, empty before Start or without P2P.
func (n *Node) PeerID() string {
	return n.peerID
}

// Start opens the node. The options' HTTP settings are ignored: the host
// serves its own API.
func (n *Node) Start(_ context.Context) error {
	o := n.opts
	if o.NodeACP.IsEnabled && !o.DB.Identity.HasValue() {
		return client.ErrCanNotStartNACWithoutIdentity
	}
	if o.DocumentACP.DocumentACPType == options.NodeRemoteDocumentACPType {
		return errNotSupported("remote document ACP")
	}
	ids := &identities{}
	init := sdk.NodeInitOptions{
		DBPath:                  n.storePath(),
		StoreFileSize:           n.StoreFileSize,
		StoreEncryptionKey:      o.Store.BadgerEncryptionKey,
		SearchableEncryptionKey: o.DB.SearchableEncryptionKey,
		EnableNodeACP:           o.NodeACP.IsEnabled,
		EnableDevelopment:       o.EnableDevelopment,
		DisableSigning:          !o.DB.EnableSigning || !o.DB.Identity.HasValue(),
	}
	init.InMemory = init.DBPath == ""
	if o.DB.MaxTxnRetries.HasValue() {
		init.MaxTransactionRetries = o.DB.MaxTxnRetries.Value()
	}
	if o.DB.ChunkSize.HasValue() {
		init.ChunkSize = o.DB.ChunkSize.Value()
	}
	if o.DB.Identity.HasValue() {
		self, err := ids.get(o.DB.Identity.Value())
		if err != nil {
			return err
		}
		init.Identity = self
	}
	if o.DisableP2P || len(o.P2P.ListenAddresses) == 0 {
		init.DisableP2P = true
	} else {
		init.ListeningAddresses = listenAddress(o.P2P.ListenAddresses[0])
		init.Peers = strings.Join(o.P2P.BootstrapPeers, ",")
		init.PincHubs = strings.Join(n.PincHubs, ",")
		init.P2PPrivateKey = o.P2P.PrivateKey
		init.EnablePubSub = o.P2P.EnablePubSub
		init.EnableRelay = o.P2P.EnableRelay
	}
	if n.ReplicationFilter != nil {
		init.ReplicationFilter = replicationFilter(n.ReplicationFilter)
	}

	native, err := sdk.NewNode(&init)
	if err != nil {
		ids.free()
		return wrapErr("start", err)
	}
	db, err := openDB(native, ids)
	if err != nil {
		_ = native.Close()
		ids.free()
		return err
	}
	n.DB = db
	if addrs, err := db.peerAddresses(); err == nil && len(addrs) > 0 {
		if id, _, ok := strings.Cut(addrs[0], "@"); ok {
			n.peerID = id
		}
	}
	return nil
}

func (n *Node) storePath() string {
	o := n.opts.Store
	if o.Path == "" || o.BadgerInMemory || o.Store == options.NodeMemoryStore {
		return ""
	}
	return o.Path
}

// Close closes the node.
func (n *Node) Close(_ context.Context) error {
	if n.DB == nil {
		return nil
	}
	return n.DB.Close()
}

// listenAddress is the `ip:port` the pinc endpoint binds for a multiaddr
// like /ip4/0.0.0.0/tcp/9171; any other address is kept.
func listenAddress(addr string) string {
	parts := strings.Split(addr, "/")
	if len(parts) < 5 || parts[0] != "" || (parts[3] != "tcp" && parts[3] != "udp") {
		return addr
	}
	switch parts[1] {
	case "ip4", "ip6", "dns", "dns4", "dns6":
		return net.JoinHostPort(parts[2], parts[4])
	default:
		return addr
	}
}

// identities caches one SDK identity per DID, so each key is imported once
// per node.
type identities struct {
	byDID map[string]*sdk.Identity
}

// get is id as an SDK identity. Only secp256k1 keys import: the SDK's
// private key import takes no key type, and Shinzo's identities are secp256k1.
func (ids *identities) get(id identity.Identity) (*sdk.Identity, error) {
	if h, ok := ids.byDID[id.DID()]; ok {
		return h, nil
	}
	full, ok := id.(identity.FullIdentity)
	if !ok || full.PrivateKey() == nil {
		return nil, fmt.Errorf("defra: identity %s: %w", id.DID(), identity.ErrPrivateKeyNotAvailable)
	}
	key := full.PrivateKey()
	if key.Type() != crypto.KeyTypeSecp256k1 {
		return nil, errNotSupported("identity of key type " + string(key.Type()))
	}
	// IdentityFromPrivateKey never reads its receiver, so it runs before a node exists.
	h, err := (*sdk.Node)(nil).IdentityFromPrivateKey(hex.EncodeToString(key.Raw()))
	if err != nil {
		return nil, wrapErr("identity", err)
	}
	if ids.byDID == nil {
		ids.byDID = map[string]*sdk.Identity{}
	}
	ids.byDID[id.DID()] = h
	return h, nil
}

func (ids *identities) free() {
	for did, h := range ids.byDID {
		h.Free()
		delete(ids.byDID, did)
	}
}

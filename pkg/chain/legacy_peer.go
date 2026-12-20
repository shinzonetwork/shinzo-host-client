package chain

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

// ErrLegacyPeerNoID is returned for a libp2p multiaddr without /p2p/<id>, which pinc cannot dial.
var ErrLegacyPeerNoID = errors.New("libp2p multiaddr has no /p2p/<peerID>, so it cannot be converted to <hexid>@<ip:port>")

// IsLegacyPeer reports whether addr is a libp2p multiaddr from a pre-pinc config.
func IsLegacyPeer(addr string) bool {
	return strings.HasPrefix(addr, "/")
}

// fromLegacyPeer converts `/ip4/<ip>/tcp/<port>/p2p/<id>` to pinc's `<hexid>@<ip:port>`. A libp2p
// Ed25519 peer id embeds its public key, and the node derives the same key for pinc, so the
// converted id names the same node. A /dns4, /dns6 or /dns address keeps its host name, for
// ResolvePeer to look up.
func fromLegacyPeer(addr string) (string, error) {
	m, err := ma.NewMultiaddr(addr)
	if err != nil {
		return "", fmt.Errorf("multiaddr %s: %w", addr, err)
	}
	var host string
	for _, code := range []int{ma.P_IP4, ma.P_IP6, ma.P_DNS4, ma.P_DNS6, ma.P_DNS} {
		if host, err = m.ValueForProtocol(code); err == nil {
			break
		}
	}
	if err != nil {
		return "", fmt.Errorf("multiaddr %s: %w", addr, ErrInvalidIPAddress)
	}
	port, err := m.ValueForProtocol(ma.P_TCP)
	if err != nil {
		port = DefaultP2PPort
	}
	rawID, err := m.ValueForProtocol(ma.P_P2P)
	if err != nil {
		return "", ErrLegacyPeerNoID
	}
	id, err := peer.Decode(rawID)
	if err != nil {
		return "", fmt.Errorf("peer id %s: %w", rawID, ErrInvalidPeerID)
	}
	pub, err := id.ExtractPublicKey()
	if err != nil || pub.Type() != libp2pcrypto.Ed25519 {
		return "", fmt.Errorf("peer id %s is not an Ed25519 key: %w", rawID, ErrInvalidPeerID)
	}
	raw, err := pub.Raw()
	if err != nil {
		return "", fmt.Errorf("peer id %s: %w", rawID, err)
	}
	return hex.EncodeToString(raw) + "@" + net.JoinHostPort(host, port), nil
}

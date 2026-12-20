package chain

import (
	"encoding/hex"
	"fmt"
	"net"
	"strings"
)

// DefaultP2PPort is the pinc port ParsePeer uses for an IP address given without one.
const DefaultP2PPort = "9171"

const (
	// peerIDLen is the length of a pinc peer id without its tag.
	peerIDLen = 64
	// hybridTag starts the id of a node with a hybrid Ed25519 and ML-DSA-65 key, as defradb.rs
	// nodes have. An id without a tag is an Ed25519 key.
	hybridTag = "04."
)

// ParsePeer validates a pinc peer string, `<hexid>@<ip[:port]>`, for a bootstrap peer or a
// generator's peer, and returns it normalized to `<hexid>@<ip:port>`. The id must be 64
// lower-case hex digits, with or without hybridTag; the address an IPv4 or IPv6 address with or without a port. A libp2p
// multiaddr with /p2p/<id> from a pre-pinc config is converted, and may name a host instead of an IP
// address, which ResolvePeer looks up.
func ParsePeer(addr string) (string, error) {
	if IsLegacyPeer(addr) {
		return fromLegacyPeer(addr)
	}
	id, hostPort, ok := strings.Cut(addr, "@")
	if !ok {
		return "", ErrMissingPeerID
	}
	digits := strings.TrimPrefix(id, hybridTag)
	if len(digits) != peerIDLen || strings.ToLower(digits) != digits {
		return "", fmt.Errorf("peer id %s: %w", id, ErrInvalidPeerID)
	}
	if _, err := hex.DecodeString(digits); err != nil {
		return "", fmt.Errorf("peer id %s: %w", id, ErrInvalidPeerID)
	}

	// net.SplitHostPort handles both "1.2.3.4:9171" and "[::1]:9171".
	host, port, err := net.SplitHostPort(hostPort)
	if err != nil {
		// No port: a bare IPv4 ("1.2.3.4"), bare IPv6 ("::1") or bracketed IPv6 ("[::1]").
		host = strings.TrimSuffix(strings.TrimPrefix(hostPort, "["), "]")
		port = DefaultP2PPort
	}
	if net.ParseIP(host) == nil {
		return "", fmt.Errorf("IP address %s: %w", host, ErrInvalidIPAddress)
	}
	return id + "@" + net.JoinHostPort(host, port), nil
}

// ResolvePeer returns a peer from ParsePeer with its host name, if it has one, replaced by an IP
// address, since pinc dials only IP addresses. It takes an IPv4 address over an IPv6 one.
func ResolvePeer(peer string) (string, error) {
	id, hostPort, ok := strings.Cut(peer, "@")
	if !ok {
		return "", ErrMissingPeerID
	}
	addr, err := net.ResolveUDPAddr("udp", hostPort)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", hostPort, err)
	}
	return id + "@" + addr.String(), nil
}

package chain

import (
	"encoding/hex"
	"fmt"
	"net"
	"regexp"
	"strings"
)

// DefaultP2PPort is the pinc port ParsePeer uses for an address given without one.
const DefaultP2PPort = "9171"

const (
	// peerIDTag starts every defradb.rs peer id. It names the key's kind, a hybrid of Ed25519 and
	// ML-DSA-65.
	peerIDTag = "04."
	// peerIDDigits is how many hex digits follow the tag.
	peerIDDigits = 64
)

var hostName = regexp.MustCompile(`^([a-zA-Z0-9]([a-zA-Z0-9-]*[a-zA-Z0-9])?\.)*[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$`)

// ParsePeer validates a pinc peer string, `04.<hex>@<host[:port]>`, for a bootstrap peer or a
// generator's peer, and returns it with its port. The host is an IP address, or a name that
// ResolvePeer looks up. A libp2p multiaddr is refused: the new id can't be derived from the old one.
func ParsePeer(addr string) (string, error) {
	if strings.HasPrefix(addr, "/") {
		return "", ErrLibp2pPeer
	}
	id, hostPort, ok := strings.Cut(addr, "@")
	if !ok {
		return "", ErrMissingPeerID
	}
	digits, tagged := strings.CutPrefix(id, peerIDTag)
	if !tagged || len(digits) != peerIDDigits || strings.ToLower(digits) != digits {
		return "", fmt.Errorf("peer id %s: %w", id, ErrInvalidPeerID)
	}
	if _, err := hex.DecodeString(digits); err != nil {
		return "", fmt.Errorf("peer id %s: %w", id, ErrInvalidPeerID)
	}

	// net.SplitHostPort handles both "1.2.3.4:9171" and "[::1]:9171".
	host, port, err := net.SplitHostPort(hostPort)
	if err != nil {
		// No port: a name, bare IPv4 ("1.2.3.4"), bare IPv6 ("::1") or bracketed IPv6 ("[::1]").
		host = strings.TrimSuffix(strings.TrimPrefix(hostPort, "["), "]")
		port = DefaultP2PPort
	}
	if net.ParseIP(host) == nil && !hostName.MatchString(host) {
		return "", fmt.Errorf("address %s: %w", host, ErrInvalidIPAddress)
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

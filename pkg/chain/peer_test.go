package chain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	legacyID  = "12D3KooWHKLTdcAAYyemqPmenzkJ3tco9G7K7hXjAxqLbp424C3g"
	legacyHex = "6f6db8423a0859e87e29b96efa3b328d358b0082bc40153c539584dc758d4f4f"
)

func TestParsePeer(t *testing.T) {
	t.Parallel()
	id := strings.Repeat("ab", 32)
	cases := []struct {
		desc    string
		addr    string
		want    string
		wantErr error
	}{
		{desc: "pinc peer", addr: id + "@35.239.160.177:9171", want: id + "@35.239.160.177:9171"},
		{desc: "hybrid id", addr: "04." + id + "@10.0.0.1:9171", want: "04." + id + "@10.0.0.1:9171"},
		{desc: "unknown id tag", addr: "07." + id + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "another port", addr: id + "@10.0.0.1:4001", want: id + "@10.0.0.1:4001"},
		{desc: "missing port gets the default", addr: id + "@35.239.160.177", want: id + "@35.239.160.177:9171"},
		{desc: "IPv6 with port", addr: id + "@[::1]:9171", want: id + "@[::1]:9171"},
		{desc: "IPv6 without port", addr: id + "@::1", want: id + "@[::1]:9171"},
		{desc: "bracketed IPv6 without port", addr: id + "@[2001:db8::1]", want: id + "@[2001:db8::1]:9171"},
		{desc: "missing id", addr: "35.239.160.177:9171", wantErr: ErrMissingPeerID},
		{desc: "empty id", addr: "@35.239.160.177:9171", wantErr: ErrInvalidPeerID},
		{desc: "upper-case id", addr: strings.ToUpper(id) + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "short id", addr: "abcd@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "non-hex id", addr: strings.Repeat("zz", 32) + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		// The pinc id the same node reported after the switch from libp2p.
		{desc: "libp2p multiaddr", addr: "/ip4/35.239.160.177/tcp/9171/p2p/" + legacyID, want: legacyHex + "@35.239.160.177:9171"},
		{desc: "libp2p IPv6 multiaddr", addr: "/ip6/::1/tcp/4001/p2p/" + legacyID, want: legacyHex + "@[::1]:4001"},
		{desc: "libp2p multiaddr without tcp", addr: "/ip4/10.0.0.1/p2p/" + legacyID, want: legacyHex + "@10.0.0.1:9171"},
		{desc: "libp2p multiaddr without id", addr: "/ip4/35.239.160.177/tcp/9171", wantErr: ErrLegacyPeerNoID},
		{desc: "libp2p dns4 multiaddr", addr: "/dns4/gen.example.com/tcp/9174/p2p/" + legacyID, want: legacyHex + "@gen.example.com:9174"},
		{desc: "libp2p dns6 multiaddr", addr: "/dns6/gen.example.com/p2p/" + legacyID, want: legacyHex + "@gen.example.com:9171"},
		{desc: "libp2p dns multiaddr", addr: "/dns/gen.example.com/tcp/9171/p2p/" + legacyID, want: legacyHex + "@gen.example.com:9171"},
		{desc: "libp2p multiaddr without a host", addr: "/tcp/9171/p2p/" + legacyID, wantErr: ErrInvalidIPAddress},
		{desc: "libp2p secp256k1 id", addr: "/ip4/10.0.0.1/tcp/9171/p2p/16Uiu2HAmLhLvBoYaoZfaMUKuibM6ac163GwKY74c5kiSLg5KvLpY", wantErr: ErrInvalidPeerID},
		{desc: "host name", addr: id + "@gen.example.com:9171", wantErr: ErrInvalidIPAddress},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			t.Parallel()
			got, err := ParsePeer(c.addr)
			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.want, got)
		})
	}
}

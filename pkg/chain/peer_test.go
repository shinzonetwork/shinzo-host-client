package chain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParsePeer(t *testing.T) {
	t.Parallel()
	digits := strings.Repeat("ab", 32)
	id := "04." + digits
	cases := []struct {
		desc    string
		addr    string
		want    string
		wantErr error
	}{
		{desc: "pinc peer", addr: id + "@35.239.160.177:9171", want: id + "@35.239.160.177:9171"},
		{desc: "another port", addr: id + "@10.0.0.1:4001", want: id + "@10.0.0.1:4001"},
		{desc: "missing port gets the default", addr: id + "@35.239.160.177", want: id + "@35.239.160.177:9171"},
		{desc: "IPv6 with port", addr: id + "@[::1]:9171", want: id + "@[::1]:9171"},
		{desc: "IPv6 without port", addr: id + "@::1", want: id + "@[::1]:9171"},
		{desc: "bracketed IPv6 without port", addr: id + "@[2001:db8::1]", want: id + "@[2001:db8::1]:9171"},
		{desc: "missing id", addr: "35.239.160.177:9171", wantErr: ErrMissingPeerID},
		{desc: "host name", addr: id + "@gen.example.com:9174", want: id + "@gen.example.com:9174"},
		{desc: "host name without port", addr: id + "@gen.example.com", want: id + "@gen.example.com:9171"},
		{desc: "bad host name", addr: id + "@gen_example!:9171", wantErr: ErrInvalidIPAddress},
		{desc: "bad IP address", addr: id + "@300.1.2.3:9171", wantErr: ErrInvalidIPAddress},
		{desc: "untagged Ed25519 id", addr: digits + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "other id tag", addr: "02." + digits + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "upper-case id", addr: "04." + strings.ToUpper(digits) + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "short id", addr: "04.abcd@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "non-hex id", addr: "04." + strings.Repeat("zz", 32) + "@10.0.0.1:9171", wantErr: ErrInvalidPeerID},
		{desc: "libp2p multiaddr", addr: "/dns4/gen.example.com/tcp/9174/p2p/12D3KooWHKLTdcAAYyemqPmenzkJ3tco9G7K7hXjAxqLbp424C3g", wantErr: ErrLibp2pPeer},
		{desc: "empty id", addr: "@35.239.160.177:9171", wantErr: ErrInvalidPeerID},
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

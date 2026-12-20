package host

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveBootstrapPeers(t *testing.T) {
	t.Parallel()
	other := "04." + strings.Repeat("cd", 32)
	tests := []struct {
		name  string
		peers []string
		want  []string
	}{
		{name: "nil", peers: nil, want: []string{}},
		{name: "empty and whitespace", peers: []string{"", "  ", "   "}, want: []string{}},
		{name: "pinc peer passes through", peers: []string{testPeerMultiaddr}, want: []string{testPeerMultiaddr}},
		{name: "default port added", peers: []string{other + "@10.0.0.2"}, want: []string{other + "@10.0.0.2:9171"}},
		{
			name:  "order kept",
			peers: []string{testPeerMultiaddr, other + "@10.0.0.2:9171"},
			want:  []string{testPeerMultiaddr, other + "@10.0.0.2:9171"},
		},
		{
			name:  "host name looked up, an unknown one dropped",
			peers: []string{other + "@localhost:9174", other + "@host.invalid:9174"},
			want:  []string{other + "@127.0.0.1:9174"},
		},
		{
			name:  "old and invalid entries dropped",
			peers: []string{"192.0.2.1:9171", "/ip4/10.0.0.3/tcp/9171/p2p/12D3KooWHKLTdcAAYyemqPmenzkJ3tco9G7K7hXjAxqLbp424C3g", "not-valid!", testPeerMultiaddr},
			want:  []string{testPeerMultiaddr},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, resolveBootstrapPeers(tt.peers))
		})
	}
}

package host

import (
	"strings"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
)

// resolveBootstrapPeers validates peers, looks up their host names and returns them as pinc's
// `04.<hex>@<ip:port>`, keeping config order. An entry it can't use is dropped with a warning.
//
// Supported input formats:
//   - 04.<hex>@35.239.160.177:9171
//   - 04.<hex>@35.239.160.177        (default port 9171)
//   - 04.<hex>@[::1]:9171
//   - 04.<hex>@generator.example.com:9171
func resolveBootstrapPeers(peers []string) []string {
	resolved := make([]string, 0, len(peers))
	for _, peerAddr := range peers {
		peerAddr = strings.TrimSpace(peerAddr)
		if peerAddr == "" {
			continue
		}
		p, err := chain.ParsePeer(peerAddr)
		if err == nil {
			p, err = chain.ResolvePeer(p)
		}
		if err != nil {
			logger.Sugar.Warnf("⚠️ Dropping peer '%s': %v", peerAddr, err)
			continue
		}
		logger.Sugar.Infof("📡 Bootstrap peer (configured): %s", p)
		resolved = append(resolved, p)
	}
	return resolved
}

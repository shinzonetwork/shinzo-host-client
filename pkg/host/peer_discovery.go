package host

import (
	"strings"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
)

// resolveBootstrapPeers validates and normalizes peer strings to pinc's `<hexid>@<ip:port>`, keeping
// config order. pinc cannot discover a peer's id from its address, so an entry without one is
// dropped with a warning.
//
// Supported input formats:
//   - <hexid>@35.239.160.177:9171
//   - <hexid>@35.239.160.177        (default port 9171)
//   - <hexid>@[::1]:9171
//   - /ip4/35.239.160.177/tcp/9171/p2p/<peerID>, or /dns4/<host>/..., looked up here
func resolveBootstrapPeers(peers []string) []string {
	resolved := make([]string, 0, len(peers))
	for _, peerAddr := range peers {
		peerAddr = strings.TrimSpace(peerAddr)
		if peerAddr == "" {
			continue
		}
		p, err := chain.ParsePeer(peerAddr)
		if err != nil {
			logger.Sugar.Warnf("⚠️ Dropping peer '%s', want <hexid>@<ip:port>: %v", peerAddr, err)
			continue
		}
		if chain.IsLegacyPeer(peerAddr) {
			if p, err = chain.ResolvePeer(p); err != nil {
				logger.Sugar.Warnf("⚠️ Dropping peer '%s': %v", peerAddr, err)
				continue
			}
			logger.Sugar.Warnf("⚠️ Converted libp2p peer '%s' to '%s'; put the new form in the config", peerAddr, p)
		}
		logger.Sugar.Infof("📡 Bootstrap peer (configured): %s", p)
		resolved = append(resolved, p)
	}
	return resolved
}

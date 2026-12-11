package defradb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/stretchr/testify/require"
)

// fakePeers is an activePeerLister answering with fixed peers or an error.
type fakePeers struct {
	peers []string
	err   error
}

func (f fakePeers) ActivePeers(context.Context, ...options.Enumerable[options.ActivePeersOptions]) ([]string, error) {
	return f.peers, f.err
}

var errFakePeers = errors.New("p2p not ready")

// Not parallel with other tests: logger.Init replaces the global logger the reconnect logs with.
func TestWatchNoPeers(t *testing.T) {
	logger.Init(true, "")
	tests := []struct {
		name          string
		lister        fakePeers
		wantReconnect bool
	}{
		{name: "no active peers forces a reconnect", lister: fakePeers{peers: []string{}}, wantReconnect: true},
		{name: "active peers left alone", lister: fakePeers{peers: []string{"ab@10.0.0.1:9171"}}},
		{name: "lookup error left alone", lister: fakePeers{err: errFakePeers}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			// MaxRetries 0 keeps the reconnect from dialling, so a forced reconnect leaves the peer failed.
			nh := &NetworkHandler{
				cfg:   &Config{DefraDB: DefraDBConfig{P2P: DefraP2PConfig{ReconnectIntervalMs: 5}}},
				peers: map[string]*PeerState{"p": {Address: "p", State: StateConnected}},
				ctx:   ctx,
			}
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				nh.watchNoPeers(stop, tt.lister)
			}()

			reconnected := func() bool {
				nh.peersMu.RLock()
				defer nh.peersMu.RUnlock()
				return nh.peers["p"].State != StateConnected
			}
			if tt.wantReconnect {
				require.Eventually(t, reconnected, 2*time.Second, 5*time.Millisecond)
			} else {
				require.Never(t, reconnected, 100*time.Millisecond, 5*time.Millisecond)
			}
			close(stop)
			<-done
			nh.wg.Wait()
		})
	}
}

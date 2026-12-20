package config

import (
	"errors"
	"fmt"
)

// maxPincHubs is the most hubs a pinc node takes.
const maxPincHubs = 4

var (
	// ErrNoPincHubs is returned when P2P is on without a hub: pinc replicates through hubs, so the
	// node would connect to its peers and still receive nothing.
	ErrNoPincHubs = errors.New("defradb.p2p.pinc_hubs is empty: P2P replication needs at least one pinc hub (`04.<hex>@<ip:port>`)")
	// ErrTooManyPincHubs is returned for more hubs than a pinc node takes.
	ErrTooManyPincHubs = fmt.Errorf("defradb.p2p.pinc_hubs takes at most %d hubs", maxPincHubs)
)

// checkPincHubs refuses a P2P config that cannot replicate under pinc.
func checkPincHubs(p2p DefraDBP2PConfig) error {
	if !p2p.Enabled {
		return nil
	}
	if len(p2p.PincHubs) == 0 {
		return ErrNoPincHubs
	}
	if len(p2p.PincHubs) > maxPincHubs {
		return fmt.Errorf("%d hubs: %w", len(p2p.PincHubs), ErrTooManyPincHubs)
	}
	return nil
}

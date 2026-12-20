package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckPincHubs(t *testing.T) {
	t.Parallel()
	cases := []struct {
		desc    string
		p2p     DefraDBP2PConfig
		wantErr error
	}{
		{desc: "p2p off needs no hub", p2p: DefraDBP2PConfig{}},
		{desc: "one hub", p2p: DefraDBP2PConfig{Enabled: true, PincHubs: []string{"a"}}},
		{desc: "four hubs", p2p: DefraDBP2PConfig{Enabled: true, PincHubs: []string{"a", "b", "c", "d"}}},
		{desc: "no hub", p2p: DefraDBP2PConfig{Enabled: true}, wantErr: ErrNoPincHubs},
		{desc: "five hubs", p2p: DefraDBP2PConfig{Enabled: true, PincHubs: []string{"a", "b", "c", "d", "e"}}, wantErr: ErrTooManyPincHubs},
	}
	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, checkPincHubs(c.p2p), c.wantErr)
		})
	}
}

// A pre-pinc config has P2P on and no hubs; DEFRADB_P2P_PINC_HUBS fixes it without editing the file.
func TestLoadConfig_PincHubs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("defradb:\n  p2p:\n    enabled: true\n"), 0o600))

	_, err := LoadConfig(path)
	require.ErrorIs(t, err, ErrNoPincHubs)

	t.Setenv("DEFRADB_P2P_PINC_HUBS", "hub1,hub2")
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, []string{"hub1", "hub2"}, cfg.DefraDB.P2P.PincHubs)
}

// The shipped config's generator peers are libp2p multiaddrs with host names.
func TestLoadConfig_ShippedConfig(t *testing.T) {
	t.Setenv("DEFRADB_P2P_PINC_HUBS", "hub1")
	_, err := LoadConfig("config.yaml")
	require.NoError(t, err)
}

func TestLoadConfig_PruneHistory(t *testing.T) {
	t.Parallel()
	cases := []struct {
		desc    string
		pruner  string
		wantErr error
	}{
		{desc: "history deleted", pruner: "{enabled: true, prune_history: true}"},
		{desc: "history kept", pruner: "{enabled: true, prune_history: false}", wantErr: ErrHistoryNotKept},
		{desc: "pruner off", pruner: "{enabled: false, prune_history: false}"},
	}
	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte("pruner: "+c.pruner+"\n"), 0o600))
			_, err := LoadConfig(path)
			require.ErrorIs(t, err, c.wantErr)
		})
	}
}

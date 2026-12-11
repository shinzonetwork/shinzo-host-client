package defradb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRefuseGoStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		files   map[string]string
		wantErr error
	}{
		{name: "empty dir starts"},
		{name: "keys only starts", files: map[string]string{"keys/node": "x"}},
		{name: "badger keyregistry refused", files: map[string]string{"KEYREGISTRY": "x"}, wantErr: ErrGoStore},
		{name: "badger manifest refused", files: map[string]string{"MANIFEST": "Bdgr\x00\x00\x00\x08"}, wantErr: ErrGoStore},
		{name: "other manifest starts", files: map[string]string{"MANIFEST": "rglt"}},
		{name: "short manifest starts", files: map[string]string{"MANIFEST": "Bd"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			for name, body := range tt.files {
				p := filepath.Join(dir, name)
				require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
				require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
			}
			err := refuseGoStore(dir)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Contains(t, err.Error(), "except keys/")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestRefuseGoStore_MissingDir(t *testing.T) {
	t.Parallel()
	require.NoError(t, refuseGoStore(filepath.Join(t.TempDir(), "nope")))
	require.NoError(t, refuseGoStore(""))
}

package defradb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// badgerMagic opens every Badger MANIFEST. defradb.rs checks the same two files before it opens a store.
var badgerMagic = []byte("Bdgr")

// refuseGoStore fails with ErrGoStore when dir holds a Badger store from Go DefraDB. defradb.rs
// refuses it too, but its message is about defradb CLI backups, not what a host should do.
func refuseGoStore(dir string) error {
	if dir == "" {
		return nil
	}
	isGo, err := isGoStore(dir)
	if err != nil {
		return err
	}
	if !isGo {
		return nil
	}
	return fmt.Errorf("%s: %w. Hosts don't migrate their data: stop the host, move or delete everything in %s "+
		"except keys/ (it holds the node identity), then start it again and it re-syncs", dir, ErrGoStore, dir)
}

// isGoStore reports whether dir has Badger's KEYREGISTRY or a MANIFEST with Badger's magic.
func isGoStore(dir string) (bool, error) {
	if info, err := os.Stat(filepath.Join(dir, "KEYREGISTRY")); err == nil && info.Mode().IsRegular() {
		return true, nil
	}
	manifest := filepath.Join(dir, "MANIFEST")
	f, err := os.Open(filepath.Clean(manifest))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open %s: %w", manifest, err)
	}
	defer func() { _ = f.Close() }()
	head := make([]byte, len(badgerMagic))
	if _, err := io.ReadFull(f, head); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, fmt.Errorf("read %s: %w", manifest, err)
	}
	return bytes.Equal(head, badgerMagic), nil
}

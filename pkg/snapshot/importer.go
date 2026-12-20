package snapshot

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	node "github.com/sourcenetwork/defradb-go-sdk"
	"github.com/sourcenetwork/defradb/crypto"
)

// ImportResult holds the block range of an import operation.
type ImportResult struct {
	StartBlock int64 `json:"start_block"`
	EndBlock   int64 `json:"end_block"`
}

// kvSnapshotHeader matches the header written by the indexer's KV snapshot format.
type kvSnapshotHeader struct {
	Magic               string   `json:"magic"`
	Version             int      `json:"version"`
	StartBlock          int64    `json:"start_block"`
	EndBlock            int64    `json:"end_block"`
	CreatedAt           string   `json:"created_at"`
	BlockSigMerkleRoots []string `json:"block_sig_merkle_roots,omitempty"`
}

// ImportWithVerification verifies the cryptographic signature and Merkle root,
// then imports the snapshot's documents into DefraDB. Does NOT rebuild indexes — the caller
// should call RebuildAllIndexes once after all snapshots are imported.
// ImportWithVerification verifies and imports a signed KV snapshot.
func ImportWithVerification(ctx context.Context, defraNode *node.Node, snapshotPath string, sig *SignatureData) (*ImportResult, error) {
	header, r, cleanup, err := openAndReadHeader(snapshotPath)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	if err := verifyHeaderAgainstSig(header, sig); err != nil {
		return nil, err
	}

	// The signature covers the file's hash, so it's checked at EOF, before any doc is created.
	r.atEOF = func(contentHash []byte) error {
		if err := verifySignature(sig, contentHash); err != nil {
			return fmt.Errorf("signature verification failed, a snapshot signed without its content hash needs re-signing: %w", err)
		}
		return nil
	}
	size, err := importKVs(ctx, defraNode.DB, r, header)
	if err != nil {
		return nil, err
	}

	logger.Sugar.Infof("KV snapshot imported: blocks %d-%d (%d payload bytes, signer: %s)",
		header.StartBlock, header.EndBlock, size, sig.SignatureIdentity[:16]+"...")

	return &ImportResult{
		StartBlock: header.StartBlock,
		EndBlock:   header.EndBlock,
	}, nil
}

// openAndReadHeader opens the snapshot file and reads the header, returning a cleanup func. The
// reader it returns hashes the decompressed file from its first byte.
func openAndReadHeader(snapshotPath string) (*kvSnapshotHeader, *hashCheckReader, func(), error) {
	f, err := os.Open(filepath.Clean(snapshotPath))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open snapshot: %w", err)
	}

	gr, err := gzip.NewReader(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, nil, fmt.Errorf("gzip reader: %w", err)
	}

	cleanup := func() {
		_ = gr.Close()
		_ = f.Close()
	}

	h := sha256.New()
	r := &hashCheckReader{r: io.TeeReader(gr, h), h: h}
	header, err := readSnapshotHeader(r)
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}

	return header, r, cleanup, nil
}

// hashCheckReader hashes what it reads and, at EOF, hands the hash to atEOF. An error from atEOF
// replaces io.EOF, so the reader's consumer never sees an unverified end of file.
type hashCheckReader struct {
	r     io.Reader
	h     hash.Hash
	atEOF func(contentHash []byte) error
}

func (c *hashCheckReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if errors.Is(err, io.EOF) {
		if c.atEOF == nil {
			return n, ErrUnverifiedSnapshot
		}
		if checkErr := c.atEOF(c.h.Sum(nil)); checkErr != nil {
			return n, checkErr
		}
	}
	return n, err
}

// readSnapshotHeader reads and parses the length-prefixed JSON header from the gzip stream.
func readSnapshotHeader(gr io.Reader) (*kvSnapshotHeader, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(gr, lenBuf[:]); err != nil {
		return nil, fmt.Errorf("read header length: %w", err)
	}

	headerBytes := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
	if _, err := io.ReadFull(gr, headerBytes); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	var header kvSnapshotHeader
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return nil, fmt.Errorf("parse header: %w", err)
	}
	if header.Magic != snapshotMagic {
		return nil, fmt.Errorf("magic %q: %w", header.Magic, ErrInvalidSnapshotMagic)
	}
	if len(header.BlockSigMerkleRoots) == 0 {
		return nil, ErrNoBlockSignatures
	}

	return &header, nil
}

// verifyHeaderAgainstSig verifies the header's block range, merkle root and block sig roots match the
// signature. The signature covers the header but not sig's own range, which the host attests.
func verifyHeaderAgainstSig(header *kvSnapshotHeader, sig *SignatureData) error {
	if header.StartBlock != sig.StartBlock || header.EndBlock != sig.EndBlock {
		return fmt.Errorf("signature says %d-%d, file header %d-%d: %w",
			sig.StartBlock, sig.EndBlock, header.StartBlock, header.EndBlock, ErrBlockRangeMismatch)
	}

	roots := make([][]byte, 0, len(header.BlockSigMerkleRoots))
	for _, rootHex := range header.BlockSigMerkleRoots {
		rootBytes, err := hex.DecodeString(rootHex)
		if err != nil {
			return fmt.Errorf("decode block sig root: %w", err)
		}
		roots = append(roots, rootBytes)
	}

	computedRootHex := hex.EncodeToString(computeSnapshotMerkleRoot(roots))
	if computedRootHex != sig.MerkleRoot {
		return fmt.Errorf("computed %s, expected %s: %w", computedRootHex, sig.MerkleRoot, ErrMerkleRootMismatch)
	}

	if len(sig.BlockSigMerkleRoots) == 0 {
		return nil
	}

	if len(sig.BlockSigMerkleRoots) != len(header.BlockSigMerkleRoots) {
		return fmt.Errorf("signature has %d, file header has %d: %w",
			len(sig.BlockSigMerkleRoots), len(header.BlockSigMerkleRoots), ErrBlockSigCountMismatch)
	}

	for i, sigRoot := range sig.BlockSigMerkleRoots {
		if sigRoot != header.BlockSigMerkleRoots[i] {
			return fmt.Errorf("index %d, signature %s, header %s: %w",
				i, sigRoot, header.BlockSigMerkleRoots[i], ErrBlockSigRootMismatch)
		}
	}

	return nil
}

// importKVs imports the snapshot payload in r into db and returns its size in bytes. A v2 payload is
// document backup JSON, written to a temp file for ImportDocs, so all of r is read (and checked at
// EOF) before any doc is created. A v1 payload holds Go Badger KVs, which the Rust node cannot read.
func importKVs(ctx context.Context, db importDB, r io.Reader, header *kvSnapshotHeader) (int64, error) {
	switch header.Version {
	case snapshotVersionDocs:
	case snapshotVersionKVs:
		return 0, ErrV1Snapshot
	default:
		return 0, fmt.Errorf("version %d: %w", header.Version, ErrUnsupportedSnapshotVersion)
	}

	tmp, err := os.CreateTemp("", "snapshot-*.json")
	if err != nil {
		return 0, fmt.Errorf("create payload file: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()

	size, err := io.Copy(tmp, r)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return 0, fmt.Errorf("write payload file: %w", err)
	}

	if _, err := ImportDocs(ctx, db, tmp.Name()); err != nil {
		return 0, fmt.Errorf("import documents: %w", err)
	}
	return size, nil
}

// RebuildAllIndexes rebuilds indexes for all collections after bulk KV import.
// Call this once after importing all snapshots, not after each individual import.
func RebuildAllIndexes(ctx context.Context, defraNode *node.Node, collections []string) error {
	for _, colName := range collections {
		if err := defraNode.DB.RebuildCollectionIndexes(ctx, colName); err != nil {
			return fmt.Errorf("rebuild indexes for %s: %w", colName, err)
		}
	}
	return nil
}

// verifySignature verifies the cryptographic signature on a snapshot over its merkle root and the
// sha256 of the decompressed file.
func verifySignature(sig *SignatureData, contentHash []byte) error {
	merkleRootBytes, err := hex.DecodeString(sig.MerkleRoot)
	if err != nil {
		return fmt.Errorf("decode merkle root: %w", err)
	}

	sigValueBytes, err := hex.DecodeString(sig.SignatureValue)
	if err != nil {
		return fmt.Errorf("decode signature: %w", err)
	}

	var keyType crypto.KeyType
	switch sig.SignatureType {
	case sigTypeES256K, sigTypeES256KLower:
		keyType = crypto.KeyTypeSecp256k1
	case sigTypeEd25519, sigTypeEd25519Lower:
		keyType = crypto.KeyTypeEd25519
	default:
		return fmt.Errorf("signature type %s: %w", sig.SignatureType, ErrUnsupportedSigType)
	}

	pubKey, err := crypto.PublicKeyFromString(keyType, sig.SignatureIdentity)
	if err != nil {
		return fmt.Errorf("parse public key: %w", err)
	}

	valid, err := pubKey.Verify(signingMessage(merkleRootBytes, contentHash), sigValueBytes)
	if err != nil {
		return fmt.Errorf("verify: %w", err)
	}
	if !valid {
		return ErrInvalidSignature
	}

	return nil
}

// signingMessage matches the generator's SnapshotSigningMessage: the merkle root, then the content
// hash.
func signingMessage(merkleRoot, contentHash []byte) []byte {
	msg := make([]byte, 0, len(merkleRoot)+len(contentHash))
	return append(append(msg, merkleRoot...), contentHash...)
}

// computeSnapshotMerkleRoot computes a Merkle root from per-block block sig roots.
//
//nolint:gomnd
func computeSnapshotMerkleRoot(blockSigMerkleRoots [][]byte) []byte {
	if len(blockSigMerkleRoots) == 0 {
		return nil
	}

	hashes := make([][]byte, len(blockSigMerkleRoots))
	for i, root := range blockSigMerkleRoots {
		hash := sha256.Sum256(root)
		hashes[i] = hash[:]
	}

	combined := make([]byte, sha256CombinedByteSize)
	for len(hashes) > 1 {
		newLen := (len(hashes) + 1) / merkleArity
		newHashes := make([][]byte, 0, newLen)
		for i := 0; i < len(hashes); i += 2 {
			if i+1 < len(hashes) {
				copy(combined[:32], hashes[i])
				copy(combined[32:], hashes[i+1])
				hash := sha256.Sum256(combined)
				newHashes = append(newHashes, hash[:])
			} else {
				newHashes = append(newHashes, hashes[i])
			}
		}
		hashes = newHashes
	}

	return hashes[0]
}

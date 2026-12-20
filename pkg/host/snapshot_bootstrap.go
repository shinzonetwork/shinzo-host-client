package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	attestationService "github.com/shinzonetwork/shinzo-host-client/pkg/attestation"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/constants"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	"github.com/shinzonetwork/shinzo-host-client/pkg/snapshot"
	node "github.com/sourcenetwork/defradb-go-sdk"

	hostConfig "github.com/shinzonetwork/shinzo-host-client/config"
)

// bootstrapFromSnapshots imports historical snapshots from an indexer to seed the local DB.
func bootstrapFromSnapshots(ctx context.Context, defraNode *node.Node, collections chain.Collections, snapCfg hostConfig.SnapshotConfig) {
	logger.Sugar.Infof("Bootstrapping from snapshots (indexer: %s, ranges: %d)",
		snapCfg.IndexerURL, len(snapCfg.HistoricalRanges))

	needed, client, err := resolveNeededSnapshots(ctx, defraNode, collections.AttestationRecord.Name, snapCfg)
	if err != nil || len(needed) == 0 {
		return
	}

	imported := importSnapshots(ctx, defraNode, collections.AttestationRecord.Name, client, needed)

	if imported > 0 {
		// A snapshot holds documents of the subscribed tables only, so only their indexes change.
		rebuildIndexes(ctx, defraNode, collections.Subscribed())
	}

	logger.Sugar.Infof("Snapshot bootstrap complete: %d/%d snapshots imported", imported, len(needed))
}

// resolveNeededSnapshots lists available snapshots and filters to those not yet imported.
func resolveNeededSnapshots(ctx context.Context, defraNode *node.Node, attestationCollection string, snapCfg hostConfig.SnapshotConfig) ([]snapshot.Info, *snapshot.Client, error) {
	client := snapshot.NewClient(snapCfg.IndexerURL)

	available, err := client.ListSnapshots()
	if err != nil {
		logger.Sugar.Warnf("Failed to list snapshots from indexer: %v", err)
		return nil, nil, err
	}
	if len(available) == 0 {
		logger.Sugar.Info("No snapshots available from indexer")
		return nil, nil, nil
	}

	// Importing a snapshot again is safe, so a failed lookup only costs time.
	imported, err := importedSnapshots(ctx, defraNode, attestationCollection, available)
	if err != nil {
		logger.Sugar.Warnf("Failed to look up imported snapshots: %v", err)
	}

	needed := findCoveringSnapshots(available, snapCfg.HistoricalRanges, imported)
	if len(needed) == 0 {
		logger.Sugar.Info("No new snapshots needed (all ranges already covered or no signed snapshots)")
		return nil, nil, nil
	}

	logger.Sugar.Infof("Found %d snapshots to import (skipped already-imported ranges)", len(needed))
	return needed, client, nil
}

// importSnapshots downloads and imports each snapshot, recording an attestation for each in the
// attestationCollection, and returns the count of successful imports.
func importSnapshots(ctx context.Context, defraNode *node.Node, attestationCollection string, client *snapshot.Client, needed []snapshot.Info) int {
	tmpDir := os.TempDir()
	var imported int

	for _, snap := range needed {
		if err := importSingleSnapshot(ctx, defraNode, attestationCollection, client, snap, tmpDir); err != nil {
			logger.Sugar.Warnf("Failed to import snapshot %s: %v", snap.Filename, err)
			continue
		}
		imported++
	}

	return imported
}

// importSingleSnapshot downloads, verifies, and imports one snapshot, and records its attestation
// in the attestationCollection.
func importSingleSnapshot(ctx context.Context, defraNode *node.Node, attestationCollection string, client *snapshot.Client, snap snapshot.Info, tmpDir string) error {
	if snap.Signature == nil {
		logger.Sugar.Warnf("Snapshot %s is marked signed but has no signature data", snap.Filename)
		return fmt.Errorf("missing signature") // nolint:err113
	}

	tmpPath := filepath.Join(tmpDir, snap.Filename)
	logger.Sugar.Infof("Downloading snapshot %s (%d bytes)...", snap.Filename, snap.SizeBytes)
	if err := client.DownloadSnapshot(snap.Filename, tmpPath); err != nil {
		return fmt.Errorf("download: %w", err) // nolint:err113
	}

	result, err := snapshot.ImportWithVerification(ctx, defraNode, tmpPath, snap.Signature)
	_ = os.Remove(tmpPath)
	if err != nil {
		return fmt.Errorf("import: %w", err) // nolint:err113
	}

	logger.Sugar.Infof("Imported snapshot %s: blocks %d-%d", snap.Filename, result.StartBlock, result.EndBlock)
	createSnapshotAttestation(ctx, defraNode, attestationCollection, snap.Signature)

	return nil
}

// rebuildIndexes rebuilds the indexes of the named collections after snapshot import.
func rebuildIndexes(ctx context.Context, defraNode *node.Node, names []string) {
	logger.Sugar.Infof("Rebuilding indexes for %d collections...", len(names))
	if err := snapshot.RebuildAllIndexes(ctx, defraNode, names); err != nil {
		logger.Sugar.Warnf("Failed to rebuild indexes after snapshot import: %v", err)
	}
}

// findCoveringSnapshots returns signed snapshots overlapping the requested ranges,
// skipping the ones whose attestation ID is in imported.
func findCoveringSnapshots(available []snapshot.Info, ranges []hostConfig.BlockRange, imported map[string]bool) []snapshot.Info {
	var needed []snapshot.Info
	seen := make(map[string]bool)

	for _, r := range ranges {
		for _, snap := range available {
			if snap.EndBlock < r.Start || snap.StartBlock > r.End {
				continue // no overlap with requested range
			}
			if !snap.Signed {
				continue // only import signed snapshots
			}
			if imported[snapshotAttestationID(snap.StartBlock, snap.EndBlock)] {
				continue
			}
			if !seen[snap.Filename] {
				seen[snap.Filename] = true
				needed = append(needed, snap)
			}
		}
	}

	sort.Slice(needed, func(i, j int) bool {
		return needed[i].StartBlock < needed[j].StartBlock
	})

	return needed
}

// importedSnapshots returns the attestation IDs of the available snapshots that were imported to the
// end. Their blocks alone don't show that: blocks go in first, so a crash leaves them without their
// transactions and logs.
func importedSnapshots(ctx context.Context, defraNode *node.Node, attestationCollection string, available []snapshot.Info) (map[string]bool, error) {
	ids := make([]string, len(available))
	for i, snap := range available {
		ids[i] = snapshotAttestationID(snap.StartBlock, snap.EndBlock)
	}
	list, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	result := defraNode.DB.ExecRequest(ctx, fmt.Sprintf(
		`query { %s(filter: {attested_doc: {_in: %s}}) { attested_doc } }`, attestationCollection, list))
	if err := errors.Join(result.GQL.Errors...); err != nil {
		return nil, fmt.Errorf("query snapshot attestations: %w", err)
	}
	raw, err := json.Marshal(result.GQL.Data)
	if err != nil {
		return nil, err
	}
	var records map[string][]struct {
		AttestedDoc string `json:"attested_doc"`
	}
	if err := json.Unmarshal(raw, &records); err != nil {
		return nil, fmt.Errorf("read snapshot attestations: %w", err)
	}
	imported := make(map[string]bool, len(records[attestationCollection]))
	for _, r := range records[attestationCollection] {
		imported[r.AttestedDoc] = true
	}
	return imported, nil
}

// snapshotAttestationID is the attested_doc of a snapshot's attestation record, which is written once
// the snapshot is imported.
func snapshotAttestationID(startBlock, endBlock int64) string {
	return fmt.Sprintf("snapshot:%d-%d", startBlock, endBlock)
}

// createSnapshotAttestation records an attestation for an imported snapshot.
func createSnapshotAttestation(ctx context.Context, defraNode *node.Node, collection string, sig *snapshot.SignatureData) {
	if len(sig.BlockSigMerkleRoots) == 0 {
		logger.Sugar.Warnf("Skipping attestation for snapshot %d-%d: no block sig merkle roots",
			sig.StartBlock, sig.EndBlock)
		return
	}

	record := &constants.AttestationRecord{
		AttestedDocID: snapshotAttestationID(sig.StartBlock, sig.EndBlock),
		SourceDocIDs:  []string{sig.SignatureIdentity},
		CIDs:          sig.BlockSigMerkleRoots,
		DocType:       "Snapshot",
		VoteCount:     1,
		// A snapshot covers a range; retention follows the newest block in it.
		BlockNumber: &sig.EndBlock,
	}

	created, err := attestationService.PostAttestationRecord(ctx, defraNode, collection, record)
	switch {
	case err != nil:
		logger.Sugar.Warnf("Failed to create attestation for snapshot %d-%d: %v",
			sig.StartBlock, sig.EndBlock, err)
	case created:
		logger.Sugar.Infof("Created attestation for snapshot %d-%d (signer: %s)",
			sig.StartBlock, sig.EndBlock, truncateString(sig.SignatureIdentity, identityTruncateLength))
	default:
		logger.Sugar.Infof("Updated attestation for snapshot %d-%d (signer: %s)",
			sig.StartBlock, sig.EndBlock, truncateString(sig.SignatureIdentity, identityTruncateLength))
	}
}

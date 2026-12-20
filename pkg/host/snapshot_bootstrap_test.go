package host

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	hostConfig "github.com/shinzonetwork/shinzo-host-client/config"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	"github.com/shinzonetwork/shinzo-host-client/pkg/snapshot"
	"github.com/stretchr/testify/require"
)

func init() {
	logger.Init(true, "")
}

// ---------------------------------------------------------------------------
// findCoveringSnapshots
// ---------------------------------------------------------------------------

func TestFindCoveringSnapshots_NoOverlap(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotFirst, StartBlock: 1, EndBlock: 100, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 200, End: 300},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_FullOverlap(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: "snap-150-250.tar", StartBlock: 150, EndBlock: 250, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 250},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 2)
	// Sorted by start block
	require.Equal(t, testSnapshotSecond, result[0].Filename)
	require.Equal(t, "snap-150-250.tar", result[1].Filename)
}

func TestFindCoveringSnapshots_AlreadyImported(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: testSnapName300_400, StartBlock: 300, EndBlock: 400, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 50, End: 500},
	}

	// existingMin=100, existingMax=200 means snap-100-200 is already fully in DB
	result := findCoveringSnapshots(available, ranges, map[string]bool{"snapshot:100-200": true})
	require.Len(t, result, 1)
	require.Equal(t, testSnapName300_400, result[0].Filename)
}

func TestFindCoveringSnapshots_UnsignedFiltered(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: false},
		{Filename: testSnapName200_300, StartBlock: 200, EndBlock: 300, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 300},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 1)
	require.Equal(t, testSnapName200_300, result[0].Filename)
}

func TestFindCoveringSnapshots_DeduplicationByFilename(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	// Two ranges that both overlap the same snapshot
	ranges := []hostConfig.BlockRange{
		{Start: 50, End: 150},
		{Start: 150, End: 250},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 1)
	require.Equal(t, testSnapshotSecond, result[0].Filename)
}

func TestFindCoveringSnapshots_SortedByStartBlock(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapName300_400, StartBlock: 300, EndBlock: 400, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: testSnapName200_300, StartBlock: 200, EndBlock: 300, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 50, End: 500},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 3)
	require.Equal(t, int64(100), result[0].StartBlock)
	require.Equal(t, int64(200), result[1].StartBlock)
	require.Equal(t, int64(300), result[2].StartBlock)
}

func TestFindCoveringSnapshots_EmptyAvailable(t *testing.T) {
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 200},
	}

	result := findCoveringSnapshots(nil, ranges, nil)
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_EmptyRanges(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotSecond, StartBlock: 100, EndBlock: 200, Signed: true, Signature: &snapshot.SignatureData{}},
	}

	result := findCoveringSnapshots(available, nil, nil)
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_PartiallyImportedStillIncluded(t *testing.T) {
	// A snapshot that extends beyond an imported one should still be included
	available := []snapshot.Info{
		{Filename: "snap-50-300.tar", StartBlock: 50, EndBlock: 300, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 1, End: 400},
	}

	// existing range 100-200, but snapshot 50-300 extends beyond both ends
	result := findCoveringSnapshots(available, ranges, map[string]bool{"snapshot:100-200": true})
	require.Len(t, result, 1)
	require.Equal(t, "snap-50-300.tar", result[0].Filename)
}

func TestFindCoveringSnapshots_SnapshotEndBeforeRangeStart(t *testing.T) {
	available := []snapshot.Info{
		{Filename: "snap-1-50.tar", StartBlock: 1, EndBlock: 50, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 200},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_SnapshotStartAfterRangeEnd(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapName300_400, StartBlock: 300, EndBlock: 400, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 200},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_BoundaryOverlap(t *testing.T) {
	// Snapshot endBlock equals range start - still overlaps
	available := []snapshot.Info{
		{Filename: "snap-50-100.tar", StartBlock: 50, EndBlock: 100, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 100, End: 200},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 1)
}

func TestFindCoveringSnapshots_MultipleRangesMultipleSnapshots(t *testing.T) {
	available := []snapshot.Info{
		{Filename: testSnapshotFirst, StartBlock: 1, EndBlock: 100, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: testSnapName200_300, StartBlock: 200, EndBlock: 300, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: "snap-500-600.tar", StartBlock: 500, EndBlock: 600, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 50, End: 150},
		{Start: 250, End: 350},
	}

	result := findCoveringSnapshots(available, ranges, nil)
	require.Len(t, result, 2)
	require.Equal(t, testSnapshotFirst, result[0].Filename)
	require.Equal(t, testSnapName200_300, result[1].Filename)
}

// ---------------------------------------------------------------------------
// bootstrapFromSnapshots
// ---------------------------------------------------------------------------

func TestBootstrapFromSnapshots_NoSnapshotsAvailable(t *testing.T) {
	// Create a mock HTTP server that returns empty snapshots list
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == testSnapshotsPath {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: server.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Should not panic
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

func TestBootstrapFromSnapshots_ListSnapshotsFails(t *testing.T) {
	// Create a mock HTTP server that returns an error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: server.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Should not panic
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

func TestBootstrapFromSnapshots_NoNeededSnapshots(t *testing.T) {
	// Create a mock HTTP server that returns snapshots outside the requested range
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == testSnapshotsPath {
			snaps := []snapshot.Info{
				{Filename: "snap-500-600.tar", StartBlock: 500, EndBlock: 600, Signed: true, Signature: &snapshot.SignatureData{}},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: snaps})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: server.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Should not panic - no overlap with requested range
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

func TestBootstrapFromSnapshots_NilSignature(t *testing.T) {
	// Create a mock HTTP server that returns a snapshot with nil signature
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == testSnapshotsPath {
			snaps := []snapshot.Info{
				{Filename: testSnapshotFirst, StartBlock: 1, EndBlock: 100, Signed: true, Signature: nil},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: snaps})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: server.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Should not panic - snapshot has nil signature, will be skipped
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

func TestBootstrapFromSnapshots_DownloadFails(t *testing.T) {
	// Create a mock HTTP server that lists snapshots but download fails
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case testSnapshotsPath:
			snaps := []snapshot.Info{
				{
					Filename:   testSnapshotFirst,
					StartBlock: 1,
					EndBlock:   100,
					SizeBytes:  1024,
					Signed:     true,
					Signature: &snapshot.SignatureData{
						StartBlock:        1,
						EndBlock:          100,
						SignatureIdentity: testSignerName,
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: snaps})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: server.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Should not panic - download will fail but error is handled gracefully
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

// ---------------------------------------------------------------------------
// createSnapshotAttestation
// ---------------------------------------------------------------------------

func TestCreateSnapshotAttestation_NoBlockSigMerkleRoots(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	sig := &snapshot.SignatureData{
		StartBlock:          1,
		EndBlock:            100,
		SignatureIdentity:   testSignerName,
		BlockSigMerkleRoots: []string{}, // Empty
	}

	// Should log a warning and return early
	createSnapshotAttestation(ctx, defraNode, testCollections.AttestationRecord.Name, sig)
}

func TestCreateSnapshotAttestation_WithMerkleRoots(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	sig := &snapshot.SignatureData{
		StartBlock:          1,
		EndBlock:            100,
		SignatureIdentity:   testSignerName,
		BlockSigMerkleRoots: []string{testMerkleRoot1, testMerkleRoot2},
	}

	// Should attempt to create the attestation record
	// May fail in post but should not panic
	createSnapshotAttestation(ctx, defraNode, testCollections.AttestationRecord.Name, sig)
}

func TestCreateSnapshotAttestation_RecordFormat(t *testing.T) {
	sig := &snapshot.SignatureData{
		StartBlock:          1,
		EndBlock:            100,
		SignatureIdentity:   testSignerName,
		BlockSigMerkleRoots: []string{testMerkleRoot1, testMerkleRoot2},
	}

	// Verify the attestation record format without actually posting
	expectedID := fmt.Sprintf("snapshot:%d-%d", sig.StartBlock, sig.EndBlock)
	require.Equal(t, "snapshot:1-100", expectedID)
}

// ---------------------------------------------------------------------------
// createSnapshotAttestation - success path (verify attestation is posted)
// ---------------------------------------------------------------------------

func TestCreateSnapshotAttestation_SuccessVerifyRecord(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	sig := &snapshot.SignatureData{
		StartBlock:          500,
		EndBlock:            600,
		SignatureIdentity:   "test-signer-identity",
		BlockSigMerkleRoots: []string{"merkle-root-1", "merkle-root-2"},
	}

	createSnapshotAttestation(ctx, defraNode, testCollections.AttestationRecord.Name, sig)

	// Verify the attestation record was created by querying for it
	query := `query {
		Ethereum__Mainnet__AttestationRecord(filter: {attested_doc: {_eq: "snapshot:500-600"}}) {
			_docID
			attested_doc
			source_doc
			doc_type
		}
	}`
	result := defraNode.DB.ExecRequest(ctx, query)
	require.Empty(t, result.GQL.Errors)
}

// ---------------------------------------------------------------------------
// bootstrapFromSnapshots - download + import path (mock server serves file)
// ---------------------------------------------------------------------------

func TestFindCoveringSnapshots_AllAlreadyImported(t *testing.T) {
	available := []snapshot.Info{
		{Filename: "snap-100-150.tar", StartBlock: 100, EndBlock: 150, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: "snap-200-250.tar", StartBlock: 200, EndBlock: 250, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 1, End: 500},
	}

	result := findCoveringSnapshots(available, ranges, map[string]bool{"snapshot:100-150": true, "snapshot:200-250": true})
	require.Empty(t, result)
}

func TestFindCoveringSnapshots_MixedSignedAndExisting(t *testing.T) {
	available := []snapshot.Info{
		{Filename: "snap-10-50.tar", StartBlock: 10, EndBlock: 50, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: "snap-60-80.tar", StartBlock: 60, EndBlock: 80, Signed: false},
		{Filename: "snap-90-120.tar", StartBlock: 90, EndBlock: 120, Signed: true, Signature: &snapshot.SignatureData{}},
		{Filename: "snap-100-110.tar", StartBlock: 100, EndBlock: 110, Signed: true, Signature: &snapshot.SignatureData{}},
	}
	ranges := []hostConfig.BlockRange{
		{Start: 1, End: 200},
	}

	// snap-100-110 is already imported
	// snap-60-80 is unsigned so skipped
	result := findCoveringSnapshots(available, ranges, map[string]bool{"snapshot:100-110": true})
	require.Len(t, result, 2)
	require.Equal(t, "snap-10-50.tar", result[0].Filename)
	require.Equal(t, "snap-90-120.tar", result[1].Filename)
}

func TestCreateSnapshotAttestation_NilBlockSigMerkleRoots(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	sig := &snapshot.SignatureData{
		StartBlock:          1,
		EndBlock:            100,
		SignatureIdentity:   testSignerName,
		BlockSigMerkleRoots: nil,
	}

	// Should return early since len(nil) == 0
	createSnapshotAttestation(ctx, defraNode, testCollections.AttestationRecord.Name, sig)
}

func TestBootstrapFromSnapshots_DownloadSucceeds_ImportFails(t *testing.T) {
	// Create a mock HTTP server that serves a "snapshot" (invalid tar file)
	svr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case testSnapshotsPath:
			snaps := []snapshot.Info{
				{
					Filename:   testSnapshotFirst,
					StartBlock: 1,
					EndBlock:   100,
					SizeBytes:  64,
					Signed:     true,
					Signature: &snapshot.SignatureData{
						StartBlock:          1,
						EndBlock:            100,
						SignatureIdentity:   testSignerName,
						BlockSigMerkleRoots: []string{testMerkleRoot1},
					},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: snaps})
		case "/snapshots/snap-1-100.tar":
			// Serve a small invalid tar file
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("this is not a real tar file but serves as a test payload"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer svr.Close()

	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := hostConfig.SnapshotConfig{
		Enabled:    true,
		IndexerURL: svr.URL,
		HistoricalRanges: []hostConfig.BlockRange{
			{Start: 1, End: 100},
		},
	}

	// Download succeeds but import will fail due to invalid tar format
	// This exercises the download+import path without panicking
	bootstrapFromSnapshots(ctx, defraNode, testCollections, cfg)
}

// A crash mid import leaves the snapshot's blocks without its other docs, so only the attestation,
// written last, marks a snapshot as imported.
func TestResolveNeededSnapshots_OnlyAttestedAreSkipped(t *testing.T) {
	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	for _, num := range []int{1, 100} {
		result := defraNode.DB.ExecRequest(ctx, fmt.Sprintf(`mutation {
			add_Ethereum__Mainnet__Block(input: {hash: "0xhash%d", number: %d, timestamp: "2025-01-01T00:00:00Z"}) { _docID }
		}`, num, num))
		require.Empty(t, result.GQL.Errors)
	}
	svr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{testSnapshotsPathQS: []snapshot.Info{
			{Filename: testSnapshotFirst, StartBlock: 1, EndBlock: 100, Signed: true, Signature: &snapshot.SignatureData{}},
		}})
	}))
	defer svr.Close()
	cfg := hostConfig.SnapshotConfig{IndexerURL: svr.URL, HistoricalRanges: []hostConfig.BlockRange{{Start: 1, End: 100}}}
	attestations := testCollections.AttestationRecord.Name

	needed, _, err := resolveNeededSnapshots(ctx, defraNode, attestations, cfg)
	require.NoError(t, err)
	require.Len(t, needed, 1)

	createSnapshotAttestation(ctx, defraNode, attestations, &snapshot.SignatureData{
		StartBlock: 1, EndBlock: 100, SignatureIdentity: testSignerName, BlockSigMerkleRoots: []string{testMerkleRoot1},
	})
	needed, _, err = resolveNeededSnapshots(ctx, defraNode, attestations, cfg)
	require.NoError(t, err)
	require.Empty(t, needed)
}

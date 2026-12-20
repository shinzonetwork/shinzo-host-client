package snapshot

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	node "github.com/sourcenetwork/defradb-go-sdk"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/stretchr/testify/require"
)

// linkedSDL has a child collection that sorts before its parent, like AccessListEntry and Transaction.
const linkedSDL = `
type Tx {
	hash: String
	entries: [Entry]
}
type Entry {
	address: String
	tx: Tx
}`

func newLinkedNode(t *testing.T) *node.DB {
	t.Helper()
	n, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close(context.Background()) })
	_, err = n.DB.AddCollection(context.Background(), linkedSDL)
	require.NoError(t, err)
	return n.DB
}

// newDevLinkedNode is a linkedSDL node in development mode, the only mode that serves BasicExport.
func newDevLinkedNode(t *testing.T) *node.DB {
	t.Helper()
	ctx := context.Background()
	nb := options.Node().SetDisableAPI(true).SetDisableP2P(true).SetEnableDevelopment(true)
	nb.Store().SetPath(t.TempDir())
	n, err := node.New(ctx, nb)
	require.NoError(t, err)
	require.NoError(t, n.Start(ctx))
	t.Cleanup(func() { _ = n.Close(ctx) })
	_, err = n.DB.AddCollection(ctx, linkedSDL)
	require.NoError(t, err)
	return n.DB
}

// queryDocs returns each doc of col as field to string, sorted so runs compare.
func queryDocs(t *testing.T, db *node.DB, col string, fields ...string) []map[string]string {
	t.Helper()
	res := db.ExecRequest(context.Background(), fmt.Sprintf("query { %s { %s } }", col, joinFields(fields)))
	require.Empty(t, res.GQL.Errors)
	raw, err := json.Marshal(res.GQL.Data)
	require.NoError(t, err)
	var data map[string][]map[string]any
	require.NoError(t, json.Unmarshal(raw, &data))
	out := make([]map[string]string, 0, len(data[col]))
	for _, doc := range data[col] {
		m := map[string]string{}
		for _, f := range fields {
			m[f] = fmt.Sprint(doc[f])
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return fmt.Sprint(out[i]) < fmt.Sprint(out[j]) })
	return out
}

func queryStrings(t *testing.T, db *node.DB, col, field string) []string {
	t.Helper()
	var out []string
	for _, doc := range queryDocs(t, db, col, field) {
		out = append(out, doc[field])
	}
	return out
}

func joinFields(fields []string) string {
	s := ""
	for _, f := range fields {
		s += f + " "
	}
	return s
}

func writePayload(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "payload.json")
	require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	return p
}

// TestImportDocs_ExportRoundTrip is the case BasicImport gets wrong: two entries that differ only
// by their tx link.
func TestImportDocs_ExportRoundTrip(t *testing.T) {
	// No t.Parallel: StartDefraInstanceWithTestConfig writes the shared DefaultConfig.
	ctx := context.Background()
	src := newDevLinkedNode(t)
	for _, m := range []string{
		`mutation { add_Tx(input: {hash: "0x1"}) { _docID } }`,
		`mutation { add_Tx(input: {hash: "0x2"}) { _docID } }`,
	} {
		require.Empty(t, src.ExecRequest(ctx, m).GQL.Errors)
	}
	for _, tx := range queryDocs(t, src, "Tx", "_docID") {
		m := fmt.Sprintf(`mutation { add_Entry(input: {address: "0xa", tx: %q}) { _docID } }`, tx["_docID"])
		require.Empty(t, src.ExecRequest(ctx, m).GQL.Errors)
	}
	export := filepath.Join(t.TempDir(), "export.json")
	require.NoError(t, src.BasicExport(ctx, export))

	dst := newLinkedNode(t)
	n, err := ImportDocs(ctx, dst, export)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Equal(t, queryDocs(t, src, "Tx", "_docID", "hash"), queryDocs(t, dst, "Tx", "_docID", "hash"))
	require.Equal(t, queryDocs(t, src, "Entry", "_docID", "_txID"), queryDocs(t, dst, "Entry", "_docID", "_txID"))
}

// An overlapping or interrupted import leaves some docs in, which a second import has to skip.
func TestImportDocs_SkipsStoredDocs(t *testing.T) {
	// No t.Parallel: StartDefraInstanceWithTestConfig writes the shared DefaultConfig.
	ctx := context.Background()
	src := newDevLinkedNode(t)
	for _, hash := range []string{"0x1", "0x2"} {
		require.Empty(t, src.ExecRequest(ctx, fmt.Sprintf(`mutation { add_Tx(input: {hash: %q}) { _docID } }`, hash)).GQL.Errors)
	}
	for _, tx := range queryDocs(t, src, "Tx", "_docID") {
		m := fmt.Sprintf(`mutation { add_Entry(input: {address: "0xa", tx: %q}) { _docID } }`, tx["_docID"])
		require.Empty(t, src.ExecRequest(ctx, m).GQL.Errors)
	}
	export := filepath.Join(t.TempDir(), "export.json")
	require.NoError(t, src.BasicExport(ctx, export))

	dst := newLinkedNode(t)
	// One parent is there already, the other isn't, and neither is any child.
	require.Empty(t, dst.ExecRequest(ctx, `mutation { add_Tx(input: {hash: "0x1"}) { _docID } }`).GQL.Errors)
	n, err := ImportDocs(ctx, dst, export)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, queryDocs(t, src, "Tx", "_docID", "hash"), queryDocs(t, dst, "Tx", "_docID", "hash"))
	require.Equal(t, queryDocs(t, src, "Entry", "_docID", "_txID"), queryDocs(t, dst, "Entry", "_docID", "_txID"))

	n, err = ImportDocs(ctx, dst, export)
	require.NoError(t, err)
	require.Zero(t, n)
}

// A deleted doc can't be added again, so the import has to fail, not pass as complete.
func TestImportDocs_FailsOnDeletedDoc(t *testing.T) {
	// No t.Parallel: StartDefraInstanceWithTestConfig writes the shared DefaultConfig.
	ctx := context.Background()
	src := newDevLinkedNode(t)
	addTx := `mutation { add_Tx(input: {hash: "0x1"}) { _docID } }`
	require.Empty(t, src.ExecRequest(ctx, addTx).GQL.Errors)
	export := filepath.Join(t.TempDir(), "export.json")
	require.NoError(t, src.BasicExport(ctx, export))

	dst := newLinkedNode(t)
	require.Empty(t, dst.ExecRequest(ctx, addTx).GQL.Errors)
	require.Empty(t, dst.ExecRequest(ctx, `mutation { delete_Tx(filter: {hash: {_eq: "0x1"}}) { _docID } }`).GQL.Errors)

	_, err := ImportDocs(ctx, dst, export)
	require.ErrorContains(t, err, "add 1 Tx docs")
	require.Empty(t, queryDocs(t, dst, "Tx", "_docID"))
}

func TestImportDocs_RemapsFileIDs(t *testing.T) {
	// No t.Parallel: StartDefraInstanceWithTestConfig writes the shared DefaultConfig.
	ctx := context.Background()
	// Children first in the file, and IDs no node would give these docs.
	path := writePayload(t, `{
		"Entry": [
			{"_docID": "bae-file-e1", "address": "0xa", "_txID": "bae-file-t1"},
			{"_docID": "bae-file-e2", "address": "0xa", "_txID": "bae-file-t2"}
		],
		"Tx": [
			{"_docID": "bae-file-t1", "hash": "0x1"},
			{"_docID": "bae-file-t2", "_docIDNew": "bae-file-t2-new", "hash": "0x2"}
		]
	}`)
	dst := newLinkedNode(t)
	n, err := ImportDocs(ctx, dst, path)
	require.NoError(t, err)
	require.Equal(t, 4, n)

	txs := queryDocs(t, dst, "Tx", "_docID", "hash")
	byHash := map[string]string{}
	for _, tx := range txs {
		byHash[tx["hash"]] = tx["_docID"]
	}
	got := queryStrings(t, dst, "Entry", "_txID")
	want := []string{byHash["0x1"], byHash["0x2"]}
	sort.Strings(want)
	require.Equal(t, want, got)
}

func TestImportDocs_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		payload string
		wantErr error
	}{
		{name: "array root", payload: `[]`, wantErr: ErrPayloadShape},
		{name: "collection not an array", payload: `{"Tx": {}}`, wantErr: ErrPayloadShape},
		{name: "trailing data", payload: `{"Tx": []} {}`, wantErr: ErrPayloadShape},
		{
			name:    "links in a loop",
			payload: `{"A": [{"_docID": "a1", "_bID": "b1"}], "B": [{"_docID": "b1", "_aID": "a1"}]}`,
			wantErr: ErrRelationCycle,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ImportDocs(context.Background(), nil, writePayload(t, tt.payload))
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestTopoOrder(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		names   []string
		deps    map[string]map[string]bool
		want    []string
		wantErr error
	}{
		{name: "no links sorts by name", names: []string{"B", "A"}, want: []string{"A", "B"}},
		{
			name:  "shinzo chain",
			names: []string{"AccessListEntry", "Block", "Log", "Transaction"},
			deps: map[string]map[string]bool{
				"AccessListEntry": {"Transaction": true},
				"Log":             {"Block": true, "Transaction": true},
				"Transaction":     {"Block": true},
			},
			want: []string{"Block", "Transaction", "AccessListEntry", "Log"},
		},
		{name: "self link", names: []string{"A"}, deps: map[string]map[string]bool{"A": {"A": true}}, wantErr: ErrRelationCycle},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := topoOrder(tt.names, tt.deps)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

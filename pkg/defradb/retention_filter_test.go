package defradb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// floors is a RetentionRule over fixed collection floors.
type floors map[string]struct {
	field string
	floor int64
}

func (f floors) RetentionFloor(collectionName string) (string, int64, bool) {
	c, ok := f[collectionName]
	return c.field, c.floor, ok
}

// refuseAll is a replication filter that refuses every document.
type refuseAll struct{}

func (refuseAll) AllowReplication(context.Context, string, string, map[string]any) bool { return false }

func TestRetentionFilter(t *testing.T) {
	t.Parallel()
	rule := floors{
		"Block":          {field: "number", floor: 100},
		"Log":            {field: "blockNumber", floor: 100},
		"BlockSignature": {field: "blockNumber", floor: 100},
		"Fresh":          {field: "number", floor: 0},
	}
	tests := []struct {
		name       string
		collection string
		fields     map[string]any
		want       bool
	}{
		{name: "uint64 below floor refused", collection: "Block", fields: map[string]any{"number": uint64(99)}},
		{name: "uint64 at floor kept", collection: "Block", fields: map[string]any{"number": uint64(100)}, want: true},
		{name: "uint64 above floor kept", collection: "Log", fields: map[string]any{"blockNumber": uint64(500)}, want: true},
		{name: "int64 below floor refused", collection: "Log", fields: map[string]any{"blockNumber": int64(-1)}},
		{name: "negative int64 below a zero floor", collection: "Fresh", fields: map[string]any{"number": int64(-1)}},
		{name: "uint64 with a zero floor kept", collection: "Fresh", fields: map[string]any{"number": uint64(0)}, want: true},
		{name: "missing height kept", collection: "Block", fields: map[string]any{"hash": "0x1"}, want: true},
		{name: "non-integer height kept", collection: "Block", fields: map[string]any{"number": "99"}, want: true},
		{name: "signature below floor refused", collection: "BlockSignature", fields: map[string]any{"blockNumber": uint64(1)}},
		{name: "signature above floor kept", collection: "BlockSignature", fields: map[string]any{"blockNumber": uint64(101)}, want: true},
		{name: "collection without a floor kept", collection: "SnapshotSignature", fields: map[string]any{"endBlock": uint64(1)}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := replicationFilter(nil, rule)
			require.Equal(t, tt.want, f.AllowReplication(context.Background(), tt.collection, "docID", tt.fields))
		})
	}
}

func TestReplicationFilterComposition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	require.Nil(t, replicationFilter(nil, nil))
	require.Equal(t, refuseAll{}, replicationFilter(refuseAll{}, nil))

	// Above the floor the next filter decides.
	f := replicationFilter(refuseAll{}, floors{"Block": {field: "number", floor: 10}})
	require.False(t, f.AllowReplication(ctx, "Block", "docID", map[string]any{"number": uint64(50)}))
}

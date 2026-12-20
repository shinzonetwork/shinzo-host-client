package defradb

import (
	"context"

	node "github.com/shinzonetwork/shinzo-host-client/pkg/defrasdk"
)

// RetentionRule gives a collection's block height field and the floor below which its replicated
// documents are refused. ok is false for a collection the rule does not cover.
type RetentionRule interface {
	RetentionFloor(collectionName string) (field string, floor int64, ok bool)
}

// retentionFilter refuses documents below their collection's retention floor, then defers to next.
// The SDK node has no retention rule of its own, so it rides on the replication filter.
type retentionFilter struct {
	rule RetentionRule
	next node.ReplicationFilter
}

// AllowReplication implements node.ReplicationFilter.
func (f retentionFilter) AllowReplication(ctx context.Context, collectionName, docID string, fields map[string]any) bool {
	if field, floor, ok := f.rule.RetentionFloor(collectionName); ok && belowFloor(fields[field], floor) {
		return false
	}
	if f.next == nil {
		return true
	}
	return f.next.AllowReplication(ctx, collectionName, docID, fields)
}

// belowFloor reports whether height, as the SDK decodes it (uint64, or int64 when negative), is
// below floor. A missing or non-integer height keeps the document.
func belowFloor(height any, floor int64) bool {
	switch h := height.(type) {
	case uint64:
		return floor > 0 && h < uint64(floor)
	case int64:
		return h < floor
	}
	return false
}

// replicationFilter combines filter and rule into the node's one replication filter. Either may be
// nil; both nil gives nil so the node keeps everything.
func replicationFilter(filter node.ReplicationFilter, rule RetentionRule) node.ReplicationFilter {
	if rule == nil {
		return filter
	}
	return retentionFilter{rule: rule, next: filter}
}

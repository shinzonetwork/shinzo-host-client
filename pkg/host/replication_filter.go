package host

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/sourcenetwork/defradb/client"

	"github.com/shinzonetwork/shinzo-host-client/config"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
)

// EventReplicationFilter implements client.ReplicationFilter using the
// host's EventFilterConfig. It inspects incoming P2P document fields and
// decides whether the document should be stored based on contract addresses,
// event topics, and block-number ranges defined in the configuration.
type EventReplicationFilter struct {
	cfg         config.EventFilterConfig
	collections chain.Collections
	// base58 maps each base58 contract address in cfg to the account it names, on a Tron chain.
	base58 map[string]string
	// names maps a collection ID or version ID to the collection's name.
	names atomic.Pointer[map[string]string]
}

// NewEventReplicationFilter creates a filter that applies cfg to the collections of one chain.
// Returns nil if the filter is not enabled so callers can pass nil directly
// to StartDefraInstance (which disables filtering).
func NewEventReplicationFilter(cfg config.EventFilterConfig, collections chain.Collections) *EventReplicationFilter {
	if !cfg.Enabled {
		return nil
	}
	f := &EventReplicationFilter{cfg: cfg, collections: collections}
	if collections.Tron() {
		f.base58 = make(map[string]string)
		for _, g := range cfg.Groups {
			for _, c := range g.Contracts {
				if !strings.HasPrefix(c.Address, "T") {
					continue
				}
				// CheckChainSettings refuses an address that does not decode. Left as written, it
				// matches nothing.
				if account, err := chain.TronAccount(c.Address); err == nil {
					f.base58[c.Address] = account
				}
			}
		}
	}
	return f
}

// ResolveCollections maps the collection ID and the version ID of each of cols to its name.
// DefraDB names a document's collection by collection ID, and a replicator retry by version ID,
// which differs from the collection ID once the collection is patched. The IDs exist only once the
// schema is applied, so until this runs the filter cannot tell which rules apply and allows every
// document: DefraDB treats a refusal as final, so refusing then could drop a document the rules
// would keep.
func (f *EventReplicationFilter) ResolveCollections(cols []client.Collection) {
	names := make(map[string]string, len(cols))
	for _, col := range cols {
		names[col.CollectionID()] = col.Name()
		names[col.VersionID()] = col.Name()
	}
	f.names.Store(&names)
}

// AllowReplication implements client.ReplicationFilter. DefraDB can ask before a document's field
// values have arrived and treats a refusal as final, so a rule that needs a missing field allows
// the document; DefraDB asks again once it has fetched the values. Every document is allowed until
// ResolveCollections has run.
func (f *EventReplicationFilter) AllowReplication(
	_ context.Context,
	collectionID string,
	_ string,
	fields map[string]any,
) bool {
	names := f.names.Load()
	if names == nil {
		return true
	}
	name := (*names)[collectionID]

	// A block is checked against the block range by its number; signatures always pass.
	switch name {
	case f.collections.Block.Name:
		return f.allowBlock(fields)
	case f.collections.BlockSignature.Name, f.collections.SnapshotSignature.Name:
		return true
	}

	// Block-range gate: if the document carries a blockNumber and it is outside
	// the configured range, reject immediately.
	if !f.inBlockRange(fields) {
		return false
	}

	switch name {
	case "":
		// An ID ResolveCollections did not map. It goes first because the table a chain's family
		// lacks, AccessListEntry on Tron and InternalTransfer elsewhere, has an empty name too.
		return true
	case f.collections.Transaction.Name:
		return f.allowTransaction(fields)
	case f.collections.Log.Name:
		return f.allowLog(fields)
	case f.collections.AccessListEntry.Name:
		return f.allowAccessListEntry(fields)
	case f.collections.InternalTransfer.Name:
		return f.allowInternalTransfer(fields)
	default:
		// Unknown collection — let it through.
		return true
	}
}

// ---------------------------------------------------------------------------
// Per-collection helpers
// ---------------------------------------------------------------------------

func (f *EventReplicationFilter) allowBlock(fields map[string]any) bool {
	if f.cfg.BlockRange == nil {
		return true
	}
	num, ok := fieldUint64(fields, "number")
	if !ok {
		return true // can't determine — allow
	}
	if num < f.cfg.BlockRange.MinBlock {
		return false
	}
	if f.cfg.BlockRange.MaxBlock > 0 && num > f.cfg.BlockRange.MaxBlock {
		return false
	}
	return true
}

func (f *EventReplicationFilter) allowTransaction(fields map[string]any) bool {
	if !hasFields(fields, "to") {
		return true
	}
	to, _ := fieldString(fields, "to")
	return f.matchesGroups([]string{to}, nil, colTypeTransaction)
}

func (f *EventReplicationFilter) allowLog(fields map[string]any) bool {
	if !hasFields(fields, "address", "topics") {
		return true
	}
	addr, _ := fieldString(fields, "address")
	topics := fieldStringSlice(fields, "topics")
	return f.matchesGroups([]string{addr}, topics, colTypeLog)
}

func (f *EventReplicationFilter) allowAccessListEntry(fields map[string]any) bool {
	if !hasFields(fields, "address") {
		return true
	}
	addr, _ := fieldString(fields, "address")
	return f.matchesGroups([]string{addr}, nil, colTypeAccessListEntry)
}

// allowInternalTransfer matches a contract filter against both the sender and the recipient, so a
// contract's rule covers the transfers it makes and the ones it receives.
func (f *EventReplicationFilter) allowInternalTransfer(fields map[string]any) bool {
	if !hasFields(fields, "from", "to") {
		return true
	}
	from, _ := fieldString(fields, "from")
	to, _ := fieldString(fields, "to")
	return f.matchesGroups([]string{from, to}, nil, colTypeInternalTransfer)
}

// ---------------------------------------------------------------------------
// Core matching logic
// ---------------------------------------------------------------------------

// matchesGroups checks whether a document (identified by its addresses, topics, and
// collection type) matches any enabled filter group.
//
// In allowlist mode the document must match at least one group to be accepted.
// In blocklist mode the document is rejected when it matches any group.
func (f *EventReplicationFilter) matchesGroups(addresses, topics []string, colType string) bool {
	isAllowlist := f.cfg.Mode != filterModeBlocklist // default to allowlist

	matched := false
	for i := range f.cfg.Groups {
		g := &f.cfg.Groups[i]
		if !g.Enabled {
			continue
		}
		matches := func(address string) bool { return f.groupMatches(g, address, topics, colType) }
		if slices.ContainsFunc(addresses, matches) {
			matched = true
			break
		}
	}

	if isAllowlist {
		// No enabled groups at all → nothing to filter → allow everything.
		if !f.hasEnabledGroups() {
			return true
		}
		return matched
	}
	// blocklist: reject when matched
	return !matched
}

func (f *EventReplicationFilter) hasEnabledGroups() bool {
	for i := range f.cfg.Groups {
		if f.cfg.Groups[i].Enabled {
			return true
		}
	}
	return false
}

// groupMatches returns true when the document matches this filter group.
// A group matches when any of its contract filters or topic filters hit.
func (f *EventReplicationFilter) groupMatches(
	g *config.FilterGroup,
	address string,
	topics []string,
	colType string,
) bool {
	// Contract address matching.
	if address != "" {
		for _, cf := range g.Contracts {
			if !contractAppliesToType(cf, colType, f.cfg.CascadeFilters) {
				continue
			}
			if strings.EqualFold(f.account(cf.Address), f.account(address)) {
				return true
			}
		}
	}

	// Topic matching (logs only).
	if colType == colTypeLog && len(topics) > 0 {
		for _, tf := range g.Topics {
			if topicFilterMatches(tf, topics) {
				return true
			}
		}
	}

	return false
}

// account returns an address in the form contract filters compare: without 0x and, on a Tron chain,
// as the 20-byte account. Tron stores the account after 41 in transactions and internal transfers
// and alone in logs, and a contract filter can give it in base58.
func (f *EventReplicationFilter) account(address string) string {
	if account, ok := f.base58[address]; ok {
		return account
	}
	address = trimHexPrefix(address)
	if f.collections.Tron() && len(address) == 42 && strings.HasPrefix(address, "41") {
		return address[2:]
	}
	return address
}

// contractAppliesToType checks if the ContractFilter is relevant for the given
// collection type. When cascade is true, a filter targeting transaction also
// applies to log, accessListEntry and internalTransfer.
func contractAppliesToType(cf config.ContractFilter, colType string, cascade bool) bool {
	for _, t := range cf.Types {
		if strings.EqualFold(t, colType) {
			return true
		}
		if cascade && strings.EqualFold(t, colTypeTransaction) &&
			(colType == colTypeLog || colType == colTypeAccessListEntry || colType == colTypeInternalTransfer) {
			return true
		}
	}
	return false
}

// topicFilterMatches checks if a log's topics match a TopicFilter.
// topic0 is required; topic1-3 are optional (empty = wildcard).
func topicFilterMatches(tf config.TopicFilter, topics []string) bool {
	if len(topics) == 0 || tf.Topic0 == "" {
		return false
	}
	if !sameHex(tf.Topic0, topics[0]) {
		return false
	}
	if tf.Topic1 != "" && (len(topics) < 2 || !sameHex(tf.Topic1, topics[1])) {
		return false
	}
	if tf.Topic2 != "" && (len(topics) < 3 || !sameHex(tf.Topic2, topics[2])) {
		return false
	}
	if tf.Topic3 != "" && (len(topics) < 4 || !sameHex(tf.Topic3, topics[3])) {
		return false
	}
	return true
}

// sameHex reports whether a and b are the same hex value, ignoring case and a 0x prefix.
func sameHex(a, b string) bool {
	return strings.EqualFold(trimHexPrefix(a), trimHexPrefix(b))
}

// trimHexPrefix returns s without a leading 0x or 0X.
func trimHexPrefix(s string) string {
	if len(s) >= 2 && strings.EqualFold(s[:2], "0x") {
		return s[2:]
	}
	return s
}

// ---------------------------------------------------------------------------
// Block range helpers
// ---------------------------------------------------------------------------

func (f *EventReplicationFilter) inBlockRange(fields map[string]any) bool {
	if f.cfg.BlockRange == nil {
		return true
	}
	num, ok := fieldUint64(fields, "blockNumber")
	if !ok {
		return true // can't determine — allow
	}
	if num < f.cfg.BlockRange.MinBlock {
		return false
	}
	if f.cfg.BlockRange.MaxBlock > 0 && num > f.cfg.BlockRange.MaxBlock {
		return false
	}
	return true
}

// ---------------------------------------------------------------------------
// Field extraction helpers
// ---------------------------------------------------------------------------

// hasFields reports whether fields holds every key. A key holding nil is present: the field is null.
func hasFields(fields map[string]any, keys ...string) bool {
	for _, key := range keys {
		if _, ok := fields[key]; !ok {
			return false
		}
	}
	return true
}

func fieldString(fields map[string]any, key string) (string, bool) {
	v, ok := fields[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func fieldUint64(fields map[string]any, key string) (uint64, bool) {
	v, ok := fields[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		return uint64(n), true //nolint:gosec
	case uint64:
		return n, true
	case float64:
		return uint64(n), true
	case int:
		return uint64(n), true //nolint:gosec // int to uint64 conversion is safe here, negative values won't occur
	}
	return 0, false
}

func fieldStringSlice(fields map[string]any, key string) []string {
	v, ok := fields[key]
	if !ok {
		return nil
	}
	switch s := v.(type) {
	case []string:
		return s
	case []any:
		out := make([]string, 0, len(s))
		for _, item := range s {
			if str, ok := item.(string); ok {
				out = append(out, str)
			}
		}
		return out
	}
	return nil
}

package defrasdk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/ipfs/go-cid"
	sdk "github.com/sourcenetwork/defradb-go-sdk"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/event"
	"github.com/sourcenetwork/immutable/enumerable"
)

// ErrNotSupported is returned by calls the adapter does not offer.
var ErrNotSupported = errors.New("not supported by the defradb.rs adapter")

// ErrHubJoinPending is what AddP2PCollections returns when no pinc hub
// confirmed the topic join yet. The collections are subscribed and keep joining.
var ErrHubJoinPending = errors.New("no pinc hub confirmed the join yet")

func errNotSupported(method string) error {
	return fmt.Errorf("defra: %s: %w", method, ErrNotSupported)
}

// wrapErr adds op to a library error and wraps the client sentinel Go
// DefraDB returns for it, so errors.Is matches as it does there. The library
// reports errors as text only, so matching it is the one way.
func wrapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	switch {
	case strings.Contains(message, "not authorized to perform operation"):
		return fmt.Errorf("%w: %s", client.ErrNotAuthorizedToPerformOperation, message)
	case strings.Contains(message, "document not found or not authorized"):
		return fmt.Errorf("%w: %s", client.ErrDocumentNotFoundOrNotAuthorized, message)
	case strings.Contains(message, "collection not found"),
		strings.Contains(message, "collection '") && strings.Contains(message, "' not found"):
		return fmt.Errorf("%w: %s", client.ErrCollectionNotFound, message)
	default:
		return fmt.Errorf("defra: %s: %w", op, err)
	}
}

// joinPending wraps ErrHubJoinPending around the errors a topic join fails
// with once its subscription is stored.
func joinPending(err error) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	if strings.Contains(message, "no pinc hub confirmed the join of") ||
		strings.Contains(message, "timed out subscribing to collection") {
		return fmt.Errorf("%w: %w", ErrHubJoinPending, err)
	}
	return err
}

func newOptions[T any](opts ...enumerable.Enumerable[func(*T)]) *T {
	o := new(T)
	applyOptions(o, opts...)
	return o
}

func applyOptions[T any](o *T, opts ...enumerable.Enumerable[func(*T)]) {
	for _, e := range opts {
		if e == nil {
			continue
		}
		e.Reset()
		for {
			ok, err := e.Next()
			if err != nil || !ok {
				break
			}
			apply, err := e.Value()
			if err == nil && apply != nil {
				apply(o)
			}
		}
	}
}

// ReplicationFilter decides whether a document the node writes or receives
// is replicated.
type ReplicationFilter interface {
	AllowReplication(ctx context.Context, collectionName string, docID string, fields map[string]any) bool
}

// replicationFilter adapts f to the SDK's JSON filter. A filter that panics
// keeps the document.
func replicationFilter(f ReplicationFilter) sdk.ReplicationFilter {
	return sdk.ReplicationFilterFunc(func(_, collectionName, docID, fieldsJSON string) (keep bool) {
		defer func() {
			if recover() != nil {
				keep = true
			}
		}()
		fields, err := decodeFields(fieldsJSON)
		if err != nil {
			fields = map[string]any{}
		}
		return f.AllowReplication(context.Background(), collectionName, docID, fields)
	})
}

// decodeFields decodes a document's fields with non-negative integers as
// uint64, the type Go DefraDB gave block numbers the filters compare.
func decodeFields(raw string) (map[string]any, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		return nil, err
	}
	for name, value := range fields {
		fields[name] = numbers(value)
	}
	return fields, nil
}

func numbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			if i >= 0 {
				return uint64(i)
			}
			return i
		}
		if u, err := strconv.ParseUint(v.String(), 10, 64); err == nil {
			return u
		}
		if f, err := v.Float64(); err == nil {
			return f
		}
		return v.String()
	case []any:
		for i := range v {
			v[i] = numbers(v[i])
		}
		return v
	case map[string]any:
		for k := range v {
			v[k] = numbers(v[k])
		}
		return v
	default:
		return v
	}
}

// goEvent is the Go DefraDB event a library event JSON describes.
func goEvent(raw string) (event.Message, bool) {
	var e struct {
		Name         string `json:"name"`
		DocID        string `json:"doc_id"`
		Cid          string `json:"cid"`
		CollectionID string `json:"collection_id"`
		Block        string `json:"block"`
		IsRetry      bool   `json:"is_retry"`
		IsRelay      bool   `json:"is_relay"`
		Topic        string `json:"topic"`
		ByPeer       string `json:"by_peer"`
		PeerID       string `json:"peer_id"`
		EventType    string `json:"event_type"`
	}
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		return event.Message{}, false
	}
	id, _ := cid.Decode(e.Cid)
	switch event.Name(e.Name) {
	case event.UpdateName:
		block, _ := base64.StdEncoding.DecodeString(e.Block)
		return event.NewMessage(event.UpdateName, event.Update{
			DocID:        e.DocID,
			Cid:          id,
			CollectionID: e.CollectionID,
			Block:        block,
			IsRetry:      e.IsRetry,
			IsRelay:      e.IsRelay,
		}), true
	case event.MergeCompleteName:
		return event.NewMessage(event.MergeCompleteName, event.MergeComplete{Merge: event.Merge{
			DocID:        e.DocID,
			ByPeer:       e.ByPeer,
			Cid:          id,
			CollectionID: e.CollectionID,
		}}), true
	case event.ReplicatorCompletedName:
		return event.NewMessage(event.ReplicatorCompletedName, nil), true
	case event.TopicPeerEventName:
		return event.NewMessage(event.TopicPeerEventName, event.TopicPeerEvent{
			PeerID:    e.PeerID,
			Topic:     e.Topic,
			EventType: e.EventType,
		}), true
	case event.SEArtifactReceivedName:
		return event.NewMessage(event.SEArtifactReceivedName, event.SEArtifactReceived{DocID: e.DocID}), true
	}
	return event.Message{}, false
}

// ComputeMerkleRoot builds a deterministic binary Merkle tree from cids and
// returns its SHA-256 root. The CIDs are sorted by their bytes first, so the
// root does not depend on their order. Generators sign this root.
func ComputeMerkleRoot(cids []cid.Cid) []byte {
	if len(cids) == 0 {
		h := sha256.Sum256(nil)
		return h[:]
	}
	sorted := make([]cid.Cid, len(cids))
	copy(sorted, cids)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].Bytes(), sorted[j].Bytes()) < 0
	})
	layer := make([][]byte, len(sorted))
	for i, c := range sorted {
		h := sha256.Sum256(c.Bytes())
		layer[i] = h[:]
	}
	for len(layer) > 1 {
		var next [][]byte
		for i := 0; i < len(layer); i += 2 {
			left := layer[i]
			right := left // an odd last node pairs with itself
			if i+1 < len(layer) {
				right = layer[i+1]
			}
			h := sha256.Sum256(append(append([]byte{}, left...), right...))
			next = append(next, h[:])
		}
		layer = next
	}
	return layer[0]
}

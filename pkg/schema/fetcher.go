package schema

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"

	"github.com/shinzonetwork/shinzo-host-client/config"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
)

// Sentinel errors for schema fetch and validation failures.
var (
	ErrSchemaFetchNetwork        = fmt.Errorf("schema fetch network error")
	ErrSchemaFetchStatus         = fmt.Errorf("schema fetch non-OK status")
	ErrSchemaEmptyResponse       = fmt.Errorf("schema field is empty in indexer response")
	ErrSchemaMalformedResponse   = fmt.Errorf("schema response is malformed or invalid JSON")
	ErrSchemaInvalidSDL          = fmt.Errorf("schema is not valid GraphQL SDL")
	ErrSchemaWrongNetwork        = fmt.Errorf("schema is for another chain")
	ErrSchemaForeignType         = fmt.Errorf("schema has a type outside the chain's prefix")
	ErrSchemaHostOwnedType       = fmt.Errorf("schema declares a type the host owns")
	ErrSchemaMissingType         = fmt.Errorf("schema is missing a collection the generator writes")
	ErrSchemaTronTables          = fmt.Errorf("schema has Tron tables, so the chain needs caip2 tron:<chain id>")
	ErrSchemaMissingIndexedField = fmt.Errorf("schema is missing a field the host indexes")
	ErrSchemaUnindexedHeight     = fmt.Errorf("schema does not index a table's height field")
	// ErrSchemaNoResponse marks a FetchSchema error that came from FetchResponse: the generator
	// returned no usable schema response, as opposed to a schema the checks refuse.
	ErrSchemaNoResponse = fmt.Errorf("generator returned no usable schema response")
)

// maxSchemaBodyBytes caps the schema response size to mitigate DoS via oversized payloads.
// 64 KB provides ~20x headroom over the current ~3.2 KB schema while keeping a tight
// anomaly ceiling for unauthenticated fetches — NewSchemaHTTPClient does not enforce
// a non-empty AuthToken, so the untrusted path is reachable today.
// TODO: Once AuthToken is made required (remove the empty-token fallback in NewSchemaHTTPClient), bump to 512 << 10 for effectively permanent headroom.
const maxSchemaBodyBytes = 64 << 10 // 64 KB

// Response represents the JSON response from the indexer's schema endpoint.
type Response struct {
	Network string `json:"network"`
	Schema  string `json:"schema"`
	// document is Schema parsed. FetchResponse sets it, so a Response built any other way has none.
	document *ast.SchemaDocument
}

// FetchSchema fetches a chain's schema from fullURL, a generator's schema endpoint, and returns
// it ready to apply: checked against the chain's collections and with the host's indexes. It
// returns an error on an HTTP error, a malformed response or a failed check. An error from
// FetchResponse also wraps ErrSchemaNoResponse.
func FetchSchema(ctx context.Context, httpClient *http.Client, fullURL string, collections chain.Collections) (string, error) {
	schemaResp, err := FetchResponse(ctx, httpClient, fullURL)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrSchemaNoResponse, err)
	}
	return prepareSchema(schemaResp, collections)
}

// prepareSchema checks a generator's schema response, as FetchResponse returns it, against the
// chain's collections and returns its schema with the host's indexes. It returns an error when a
// check refuses the schema or the schema lacks a field the host indexes.
func prepareSchema(resp Response, c chain.Collections) (string, error) {
	if err := checkSchema(resp, c); err != nil {
		return "", fmt.Errorf("check schema: %w", err)
	}
	withIndexes, err := applyHostIndexes(resp.Schema, c.Prefix, SchemaGraphQL+internalTransferIndexes)
	if err != nil {
		return "", fmt.Errorf("apply host indexes: %w", err)
	}
	return withIndexes, nil
}

// FetchResponse fetches a generator's schema response from fullURL, its schema endpoint, without
// checking it against a chain, and parses the schema. It returns an error on an HTTP error, a
// malformed response, an empty schema or a schema that does not parse.
func FetchResponse(ctx context.Context, httpClient *http.Client, fullURL string) (Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return Response{}, fmt.Errorf("create schema request: %w: %w", ErrSchemaFetchNetwork, err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return Response{}, fmt.Errorf("fetch schema: %w: %w", ErrSchemaFetchNetwork, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return Response{}, fmt.Errorf("fetch schema status %d: %w", resp.StatusCode, ErrSchemaFetchStatus)
	}

	var schemaResp Response
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxSchemaBodyBytes)).Decode(&schemaResp); err != nil {
		return Response{}, fmt.Errorf("decode schema response: %w: %w", ErrSchemaMalformedResponse, err)
	}

	if strings.TrimSpace(schemaResp.Schema) == "" {
		return Response{}, ErrSchemaEmptyResponse
	}
	doc, err := parser.ParseSchema(&ast.Source{Input: schemaResp.Schema})
	if err != nil {
		return Response{}, fmt.Errorf("parse schema: %w: %w", ErrSchemaInvalidSDL, err)
	}
	schemaResp.document = doc
	return schemaResp, nil
}

// checkSchema checks a generator's schema response, as FetchResponse returns it, against the
// chain's collections: it is for this chain, every type is under the chain's prefix, the types the
// host writes are left out, and every collection the generator writes is there. In
// tokens mode each of those collections must also index its height field: the pruner skips a
// dependent table whose height field has no index, and applyHostIndexes indexes full-mode tables
// only.
func checkSchema(resp Response, c chain.Collections) error {
	if resp.Network != c.Prefix {
		return fmt.Errorf("network %q, want %q: %w", resp.Network, c.Prefix, ErrSchemaWrongNetwork)
	}
	doc := resp.document
	for _, def := range doc.Definitions {
		if !strings.HasPrefix(def.Name, c.Prefix+"__") {
			return fmt.Errorf("type %s: %w", def.Name, ErrSchemaForeignType)
		}
		if def.Name == c.AttestationRecord.Name || def.Name == c.VerifiedBlock.Name {
			return fmt.Errorf("type %s: %w", def.Name, ErrSchemaHostOwnedType)
		}
	}
	for _, col := range c.Generated() {
		def := doc.Definitions.ForName(col.Name)
		if def == nil {
			// A Tron generator serves InternalTransfer in place of AccessListEntry.
			internalTransfer := chain.Tron(c.Prefix).InternalTransfer.Name
			if col.Name == c.AccessListEntry.Name && doc.Definitions.ForName(internalTransfer) != nil {
				return fmt.Errorf("type %s: %w", internalTransfer, ErrSchemaTronTables)
			}
			return fmt.Errorf("type %s: %w", col.Name, ErrSchemaMissingType)
		}
		if !c.TokensMode() {
			continue
		}
		if f := def.Fields.ForName(col.HeightField); f == nil || f.Directives.ForName(indexDirective) == nil {
			return fmt.Errorf("%s.%s: %w", col.Name, col.HeightField, ErrSchemaUnindexedHeight)
		}
	}
	return nil
}

// authTransport wraps an http.RoundTripper to inject a Bearer token
// into the Authorization header of every outgoing request.
type authTransport struct {
	base  http.RoundTripper
	token string
}

func (t *authTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(req)
}

// NewSchemaHTTPClient creates an HTTP client suitable for schema fetching,
// using the timeout from the provided SchemaConfig. When AuthToken is non-empty,
// the client's transport injects an Authorization: Bearer <token> header on
// every outgoing request.
func NewSchemaHTTPClient(cfg config.SchemaConfig) *http.Client {
	var transport http.RoundTripper = http.DefaultTransport.(*http.Transport).Clone()
	if cfg.AuthToken != "" {
		transport = &authTransport{base: transport, token: cfg.AuthToken}
	}
	return &http.Client{
		Timeout:   time.Duration(cfg.HTTPClientTimeoutSecs) * time.Second,
		Transport: transport,
	}
}

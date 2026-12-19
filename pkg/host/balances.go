package host

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/cosmos/btcutil/base58"
	"github.com/shinzonetwork/shinzo-evidence-codec/sig"
	"github.com/shinzonetwork/shinzo-evidence-codec/statement"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
)

const (
	// balancesEndpoint is the route that reads a token's balances, on the host's state listener and on
	// each generator.
	balancesEndpoint = "/api/v1/balances"

	// maxBalanceAccounts is the most accounts a generator reads in one request. A larger read is
	// refused here instead of by every generator.
	maxBalanceAccounts = 99

	// maxBalancesAnswerBytes caps a generator's balances answer. The answer to the largest read,
	// maxBalanceAccounts frozen accounts each at the largest balance, is 26,022 bytes.
	maxBalancesAnswerBytes = 64 << 10
)

var (
	errBalancesChain      = errors.New("chain is not a tokens-mode tron or solana chain this host serves")
	errBalancesAddress    = errors.New("token and accounts must be 40 lower-case hex digits on tron, 32 bytes in base58 on solana")
	errBalancesAccounts   = errors.New("accounts must name each account once")
	errBalancesRefused    = errors.New("the generator refused the balances request")
	errBalancesInvalid    = errors.New("the generator found the request invalid")
	errBalancesCPUTimeout = errors.New("the generator's node stopped the read at its CPU time limit")
	errBalancesTooLarge   = errors.New("the generator's balances answer is too large")
	errBalancesSigner     = errors.New("the read is not signed by one of the chain's signers")
	errBalancesOtherRead  = errors.New("the read is of another chain, token or accounts")
)

// tronAddressPattern is how balance statements write a Tron address.
var tronAddressPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// balancesRequest asks for the supply of a token the chain's generators track, the accounts with
// authority over it (on Tron its contract's owner() address, on Solana its mint and freeze
// authorities), and the balances of accounts on a tokens-mode Tron or Solana chain.
type balancesRequest struct {
	Chain    string   `json:"chain"`
	Token    string   `json:"token"`
	Accounts []string `json:"accounts"`
}

// generatorBalancesRequest is a generator's balances route's request.
type generatorBalancesRequest struct {
	Token    string   `json:"token"`
	Accounts []string `json:"accounts"`
}

// signedBalances is a generator's read: the encoded balance statement in hex and the generator's
// signature over it.
type signedBalances struct {
	Statement     string `json:"statement"`
	SignatureType string `json:"signatureType"`
	Signer        string `json:"signer"`
	Signature     string `json:"signature"`
}

// balancesAnswer holds each generator's read, in the order of the chain's generators.
type balancesAnswer struct {
	Reads []signedBalances `json:"reads"`
}

// serveBalances asks every generator of the chain for the read at once and answers with all of their
// reads, each signed by one of the chain's signers and naming the chain, the token and the accounts
// asked for. Each generator reads at its own node's newest final block. When any generator fails, so
// does the read: with 400 and the first generator's reason when every generator found the request
// invalid, with 422 when a generator's java-tron node ended its constant call at the node's CPU time
// limit (the generator reads all accounts in one call, so fewer accounts per request can fit), and
// with 502 otherwise.
func (h *Host) serveBalances(w http.ResponseWriter, r *http.Request, client *http.Client) {
	var req balancesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "the request is not a balances request", http.StatusBadRequest)
		return
	}
	c, accounts, err := h.checkBalancesRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	reads := make([]signedBalances, len(c.Generators))
	errs := make([]error, len(c.Generators))
	var wg sync.WaitGroup
	for i, g := range c.Generators {
		wg.Go(func() {
			reads[i], errs[i] = askGeneratorBalances(r.Context(), client, g.URL, generatorBalancesRequest{Token: req.Token, Accounts: req.Accounts})
			if errs[i] == nil {
				errs[i] = checkBalances(c, req.Token, accounts, reads[i])
			}
		})
	}
	wg.Wait()

	status := http.StatusOK
	invalid := 0
	for i, err := range errs {
		if err == nil {
			continue
		}
		logger.Sugar.Warnf("Generator %s did not answer a balances read of %d accounts of token %s: %v (chain: %s)",
			c.Generators[i].URL, len(req.Accounts), req.Token, err, c.Prefix)
		if errors.Is(err, errBalancesInvalid) {
			invalid++
		}
		if errors.Is(err, errBalancesCPUTimeout) {
			status = http.StatusUnprocessableEntity
		} else if status == http.StatusOK {
			status = http.StatusBadGateway
		}
	}
	if invalid > 0 && invalid == len(errs) {
		status = http.StatusBadRequest
	}
	switch status {
	case http.StatusBadRequest:
		http.Error(w, errs[0].Error(), status)
	case http.StatusUnprocessableEntity:
		http.Error(w, "a generator's node stopped the read at its CPU time limit, read fewer accounts at a time", status)
	case http.StatusBadGateway:
		http.Error(w, "a generator did not answer with a read that verifies", status)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(balancesAnswer{Reads: reads})
	}
}

// checkBalancesRequest returns the chain req names and its accounts in ascending order, or why req
// cannot be served.
func (h *Host) checkBalancesRequest(req balancesRequest) (chain.Config, []string, error) {
	c, ok := h.tokensChain(req.Chain, "tron", "solana")
	if !ok {
		return chain.Config{}, nil, fmt.Errorf("%w: %q", errBalancesChain, req.Chain)
	}
	namespace, _, _ := strings.Cut(c.CAIP2, ":")
	if !isStatementAddress(namespace, req.Token) {
		return chain.Config{}, nil, fmt.Errorf("%w: %q", errBalancesAddress, req.Token)
	}
	for _, account := range req.Accounts {
		if !isStatementAddress(namespace, account) {
			return chain.Config{}, nil, fmt.Errorf("%w: %q", errBalancesAddress, account)
		}
	}
	sorted := slices.Sorted(slices.Values(req.Accounts))
	if len(sorted) > maxBalanceAccounts || len(slices.Compact(sorted)) != len(req.Accounts) {
		return chain.Config{}, nil, fmt.Errorf("%w, at most %d", errBalancesAccounts, maxBalanceAccounts)
	}
	return c, sorted, nil
}

// isStatementAddress reports whether address is written as balance statements write addresses on a
// chain of namespace.
func isStatementAddress(namespace, address string) bool {
	switch namespace {
	case "tron":
		return tronAddressPattern.MatchString(address)
	case "solana":
		return len(base58.Decode(address)) == 32 //nolint:mnd // a Solana address is 32 bytes
	}
	return false
}

// askGeneratorBalances asks the generator whose HTTP API is at base for a read. A refusal of the
// request as invalid returns errBalancesInvalid with the generator's reason, a refusal for the node's
// CPU time limit returns errBalancesCPUTimeout, and an answer over maxBalancesAnswerBytes returns
// errBalancesTooLarge. A 400 without a readable reason returns errBalancesRefused, since a proxy in
// front of the generator can answer 400 too.
func askGeneratorBalances(ctx context.Context, client *http.Client, base string, req generatorBalancesRequest) (signedBalances, error) {
	resp, err := postGenerator(ctx, client, base, balancesEndpoint, req)
	if err != nil {
		return signedBalances{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest:
		var refusal struct {
			Message string `json:"message"`
		}
		if err := readCapped(resp.Body, maxBalancesAnswerBytes, errBalancesTooLarge, &refusal); err != nil {
			return signedBalances{}, fmt.Errorf("%w: %s: read the reason: %w", errBalancesRefused, resp.Status, err)
		}
		if refusal.Message == "" {
			return signedBalances{}, fmt.Errorf("%w: %s without a reason", errBalancesRefused, resp.Status)
		}
		return signedBalances{}, fmt.Errorf("%w: %s", errBalancesInvalid, refusal.Message)
	case http.StatusUnprocessableEntity:
		return signedBalances{}, errBalancesCPUTimeout
	default:
		return signedBalances{}, fmt.Errorf("%w: %s", errBalancesRefused, resp.Status)
	}
	var answer signedBalances
	if err := readCapped(resp.Body, maxBalancesAnswerBytes, errBalancesTooLarge, &answer); err != nil {
		return signedBalances{}, fmt.Errorf("read the balances answer: %w", err)
	}
	return answer, nil
}

// checkBalances checks that read is signed by one of c's signers and is a read of token's accounts on
// c, accounts in ascending order.
func checkBalances(c chain.Config, token string, accounts []string, read signedBalances) error {
	if !slices.Contains(c.Signers, read.Signer) {
		return fmt.Errorf("%w: %s", errBalancesSigner, read.Signer)
	}
	encoded, err := hex.DecodeString(read.Statement)
	if err != nil {
		return fmt.Errorf("read the statement: %w", err)
	}
	if err := sig.VerifyStatement(encoded, read.Signer, read.SignatureType, read.Signature); err != nil {
		return err
	}
	b, err := statement.DecodeBalances(encoded)
	if err != nil {
		return err
	}
	asked := func(a statement.Account, address string) bool { return a.Address == address }
	if b.Chain != c.CAIP2 || b.Token != token || len(b.Owners) != 0 || !slices.EqualFunc(b.Accounts, accounts, asked) {
		return errBalancesOtherRead
	}
	return nil
}

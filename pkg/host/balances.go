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

	// maxBalanceAccounts is the generator's cap on accounts in one balances request. A Solana node reads
	// the accounts and the token's mint in one getMultipleAccounts call of at most 100 keys, and the
	// generator applies the same cap on Tron. A larger read is refused here instead of by every
	// generator.
	maxBalanceAccounts = 99

	// maxBalanceOwners is the most owners whose token accounts a Solana generator looks up in one
	// request. A request naming more is refused here instead of by every generator.
	maxBalanceOwners = 10

	// maxBalancesAnswerBytes caps a generator's balances answer. A Solana owner asked for alone is read
	// with all of its token accounts. On 2026-12-27 the most USDT token accounts any of the 1,000
	// largest owners held was 2,057 (counted with getTokenAccountsByOwner), and the answer for that
	// owner was 414,931 bytes, about 202 bytes per account, so the cap holds an owner of about 5,000
	// accounts. A larger answer fails the read with 502.
	maxBalancesAnswerBytes = 1 << 20
)

var (
	errBalancesChain      = errors.New("chain is not a tokens-mode tron or solana chain this host serves")
	errBalancesAddress    = errors.New("token, accounts and owners must be 40 lower-case hex digits on tron, 32 bytes in base58 on solana")
	errBalancesAccounts   = errors.New("accounts must name each account once")
	errBalancesOwners     = errors.New("owners must name each owner once")
	errBalancesOwnersTron = errors.New("owners are read on solana only")
	errBalancesRefused    = errors.New("the generator refused the balances request")
	errBalancesInvalid    = errors.New("the generator found the request invalid")
	errBalancesNeedsSplit = errors.New("the generator cannot make the read in one call of its node")
	errBalancesTooLarge   = errors.New("the generator's balances answer is too large")
	errBalancesSigner     = errors.New("the read is not signed by one of the chain's signers")
	errBalancesOtherRead  = errors.New("the read is of another chain, token, accounts or owners")
)

// tronAddressPattern is how balance statements write a Tron address.
var tronAddressPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// balancesRequest asks for the supply of a token the chain's generators track, the accounts with
// authority over it (on Tron its contract's owner() address, on Solana its mint and freeze
// authorities), and the balances of accounts on a tokens-mode Tron or Solana chain, and on Solana of
// owners' token accounts.
type balancesRequest struct {
	Chain    string   `json:"chain"`
	Token    string   `json:"token"`
	Accounts []string `json:"accounts"`
	Owners   []string `json:"owners"`
}

// generatorBalancesRequest is a generator's balances route's request.
type generatorBalancesRequest struct {
	Token    string   `json:"token"`
	Accounts []string `json:"accounts"`
	Owners   []string `json:"owners"`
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
// reads, each signed by one of the chain's signers and naming the chain, the token, the accounts and
// the owners asked for. Each generator reads at its own node's newest final block. When any generator
// fails, so does the read: with 400 and the first generator's reason when every generator found the
// request invalid, with 422 when a generator cannot make the read in one call of its node, which fewer
// accounts or owners at a time can avoid (on Tron its java-tron node ended the constant call at the
// node's CPU time limit; on Solana the accounts and the owners' token accounts are more than one
// getMultipleAccounts call reads), and with 502 otherwise.
func (h *Host) serveBalances(w http.ResponseWriter, r *http.Request, client *http.Client) {
	var req balancesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "the request is not a balances request", http.StatusBadRequest)
		return
	}
	c, owners, err := h.checkBalancesRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	reads := make([]signedBalances, len(c.Generators))
	errs := make([]error, len(c.Generators))
	var wg sync.WaitGroup
	for i, g := range c.Generators {
		wg.Go(func() {
			ask := generatorBalancesRequest{Token: req.Token, Accounts: req.Accounts, Owners: req.Owners}
			reads[i], errs[i] = askGeneratorBalances(r.Context(), client, g.URL, ask)
			if errs[i] == nil {
				errs[i] = checkBalances(c, req.Token, req.Accounts, owners, reads[i])
			}
		})
	}
	wg.Wait()

	status := http.StatusOK
	invalid, tooLarge := 0, false
	for i, err := range errs {
		if err == nil {
			continue
		}
		logger.Sugar.Warnf("Generator %s did not answer a balances read of %d accounts and %d owners of token %s: %v (chain: %s)",
			c.Generators[i].URL, len(req.Accounts), len(req.Owners), req.Token, err, c.Prefix)
		if errors.Is(err, errBalancesInvalid) {
			invalid++
		}
		tooLarge = tooLarge || errors.Is(err, errBalancesTooLarge)
		if errors.Is(err, errBalancesNeedsSplit) {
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
		http.Error(w, "a generator cannot make the read in one call of its node, read fewer accounts or owners at a time", status)
	case http.StatusBadGateway:
		reason := "a generator did not answer with a read that verifies"
		if tooLarge {
			reason = fmt.Sprintf("a generator's answer is over %d bytes", maxBalancesAnswerBytes)
		}
		http.Error(w, reason, status)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(balancesAnswer{Reads: reads})
	}
}

// checkBalancesRequest returns the chain req names and its owners in ascending order, or why req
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
	owners := slices.Sorted(slices.Values(req.Owners))
	if len(owners) > 0 && namespace != "solana" {
		return chain.Config{}, nil, errBalancesOwnersTron
	}
	if len(owners) > maxBalanceOwners || len(slices.Compact(owners)) != len(req.Owners) {
		return chain.Config{}, nil, fmt.Errorf("%w, at most %d", errBalancesOwners, maxBalanceOwners)
	}
	for _, owner := range req.Owners {
		if !isStatementAddress(namespace, owner) {
			return chain.Config{}, nil, fmt.Errorf("%w: %q", errBalancesAddress, owner)
		}
	}
	return c, owners, nil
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
// request as invalid returns errBalancesInvalid with the generator's reason, a refusal because one
// call of the node cannot make the read returns errBalancesNeedsSplit, and an answer over
// maxBalancesAnswerBytes returns errBalancesTooLarge. A 400 without a readable reason returns
// errBalancesRefused, since a proxy in front of the generator can answer 400 too.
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
		return signedBalances{}, errBalancesNeedsSplit
	default:
		return signedBalances{}, fmt.Errorf("%w: %s", errBalancesRefused, resp.Status)
	}
	var answer signedBalances
	if err := readCapped(resp.Body, maxBalancesAnswerBytes, errBalancesTooLarge, &answer); err != nil {
		return signedBalances{}, fmt.Errorf("read the balances answer: %w", err)
	}
	return answer, nil
}

// checkBalances checks that read is signed by one of c's signers and is a read of token on c that
// names owners and lists each of accounts, and any other account only when one of owners holds it.
// owners are in ascending order.
func checkBalances(c chain.Config, token string, accounts, owners []string, read signedBalances) error {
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
	if b.Chain != c.CAIP2 || b.Token != token || !slices.Equal(b.Owners, owners) {
		return errBalancesOtherRead
	}
	// DecodeBalances refuses accounts that are not in strictly ascending order, so a statement lists
	// each account once and counting the accounts asked for finds any left out.
	listed := 0
	for _, a := range b.Accounts {
		switch {
		case slices.Contains(accounts, a.Address):
			listed++
		case !slices.Contains(owners, a.Owner):
			return errBalancesOtherRead
		}
	}
	if listed != len(accounts) {
		return errBalancesOtherRead
	}
	return nil
}

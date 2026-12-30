package host

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cosmos/btcutil/base58"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/shinzonetwork/shinzo-evidence-codec/sig"
	"github.com/shinzonetwork/shinzo-evidence-codec/statement"
	"github.com/stretchr/testify/require"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
)

// A balances read asks every generator of the chain at once and answers with all of their reads, in
// the order of the chain's generators, when each is signed by one of the chain's signers and reads
// the chain, token, accounts and owners asked for, with any account not asked for held by one of the
// owners. Any other answer fails the read with 502, with 422 when a generator cannot make the read in
// one call of its node, or with 400 and a generator's reason when every generator found the request
// invalid. A request this host cannot serve is refused with 400 without asking a generator.
func TestBalancesHandler(t *testing.T) {
	t.Parallel()
	const (
		caip2 = "tron:728126428"
		token = "a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	)
	keys, signers := testSigners(3)
	signers = signers[:2] // the third key signs, but is not one of the chain's signers

	// Asked out of order: a read lists them in ascending order.
	asked := []string{"000000000000000000000000000000000000000b", "000000000000000000000000000000000000000a"}
	read := func(accounts ...string) statement.Balances {
		b := statement.Balances{
			Chain: caip2, Token: token, Number: 88527859, Hash: "0x" + strings.Repeat("ab", 32), ParentHash: "0x" + strings.Repeat("cd", 32),
			Supply:      "1000",
			Authorities: []statement.Authority{{Role: statement.RoleOwner, Address: "0fa695d6b065707cb4e0ef73b751c93347682bf2"}},
		}
		for _, a := range slices.Sorted(slices.Values(accounts)) {
			b.Accounts = append(b.Accounts, statement.Account{Address: a, Balance: "7"})
		}
		return b
	}
	sign := func(key *secp256k1.PrivateKey, b statement.Balances) signedBalances {
		encoded, err := b.Encode()
		require.NoError(t, err)
		digest := sha256.Sum256(encoded)
		return signedBalances{
			Statement: hex.EncodeToString(encoded), SignatureType: sig.TypeES256K,
			Signer: hex.EncodeToString(key.PubKey().SerializeCompressed()), Signature: hex.EncodeToString(ecdsa.Sign(key, digest[:]).Serialize()),
		}
	}

	honest := sign(keys[0], read(asked...))
	otherAccounts := read(asked[0], "000000000000000000000000000000000000000c")
	otherToken := read(asked...)
	otherToken.Token = "91bed8e784249c91611e61c4585c40e21fd0ace2"
	otherChain := read(asked...)
	otherChain.Chain = "tron:2494104990"
	withOwners := read(asked...)
	withOwners.Owners, withOwners.LookupNumber = []string{"0fa695d6b065707cb4e0ef73b751c93347682bf2"}, withOwners.Number
	forged := sign(keys[0], read(asked...))
	forged.Signature = sign(keys[0], otherToken).Signature
	honestJSON, err := json.Marshal(honest)
	require.NoError(t, err)

	// The largest Tron read: the most accounts, each frozen and with the largest balance.
	largest := make([]string, maxBalanceAccounts)
	for i := range largest {
		largest[i] = fmt.Sprintf("%040x", i+1)
	}
	widest := read(largest...)
	widest.Supply = "115792089237316195423570985008687907853269984665640564039457584007913129639935"
	for i := range widest.Accounts {
		widest.Accounts[i].Balance, widest.Accounts[i].Frozen = widest.Supply, true
	}

	const (
		solanaCAIP2 = "solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp"
		solanaToken = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
	)
	solanaAsked := []string{"Ck8X63CQXsM8qBGrWk9H1kuBsrELE48biaPJjGce1ZbT", "8hnVkd24Gp7s1QYVPBQSayS4uLokKEj1Uq6NFjk6PibK"}
	solanaRead := read(solanaAsked...)
	solanaRead.Chain, solanaRead.Token = solanaCAIP2, solanaToken
	solanaRead.Authorities = []statement.Authority{
		{Role: statement.RoleFreezeAuthority, Address: "Q6XprfkF8RQQKoQVG33xT88H7wi8Uk1B1CC7YAs69Gi"},
		{Role: statement.RoleMintAuthority, Address: "Q6XprfkF8RQQKoQVG33xT88H7wi8Uk1B1CC7YAs69Gi"},
	}
	solanaRead.Number, solanaRead.Hash, solanaRead.ParentHash = 483233442, "5KmzsWBXEiHqRgrHLT7p8EjW5BuUoYzEMdXTwp8fvoim", "3GzjCckVcPwYaypv29923HTZ5Z7JKtkWjFkF7RpdhowC"
	solanaHonest := sign(keys[0], solanaRead)
	// ownerRead is a read of one account and of solanaOwner, who holds the other.
	const solanaOwner = "A3znyaRYUvi7GbQv1pp9CqqiVo7anddU9rPKFH55V28R"
	ownerRead := solanaRead
	ownerRead.Owners, ownerRead.LookupNumber = []string{solanaOwner}, solanaRead.Number
	ownerRead.Accounts = slices.Clone(solanaRead.Accounts)
	ownerRead.Accounts[0].Owner = solanaOwner
	withoutOwners := ownerRead
	withoutOwners.Owners, withoutOwners.LookupNumber = nil, 0
	strayAccount := ownerRead
	strayAccount.Accounts = slices.Clone(ownerRead.Accounts)
	strayAccount.Accounts[0].Owner = "Q6XprfkF8RQQKoQVG33xT88H7wi8Uk1B1CC7YAs69Gi"
	tooManyOwners := make([]string, maxBalanceOwners+1)
	for i := range tooManyOwners {
		tooManyOwners[i] = base58.Encode(bytes.Repeat([]byte{byte(i + 1)}, 32))
	}

	type answer struct {
		status int
		body   any // written as JSON, or as is when []byte
	}
	ok := func(b signedBalances) answer { return answer{http.StatusOK, b} }
	down := answer{http.StatusServiceUnavailable, nil}
	needsSplit := answer{http.StatusUnprocessableEntity, nil}
	invalid := answer{http.StatusBadRequest, map[string]string{"error": "bad_request", "message": "account cannot hold the token"}}
	invalidJSON, err := json.Marshal(invalid.body)
	require.NoError(t, err)
	cases := []struct {
		name       string
		chain      string   // the chain's and the request's, caip2 when empty
		disabled   bool     // the chain is configured but this host does not serve it
		token      string   // token when empty
		accounts   []string // asked when nil
		owners     []string
		answers    []answer // one generator each
		wantStatus int
		want       []signedBalances
		wantReason string // in the answer's body
	}{
		{name: "every generator's read verifies", answers: []answer{ok(honest), ok(sign(keys[1], read(asked...)))}, wantStatus: http.StatusOK, want: []signedBalances{honest, sign(keys[1], read(asked...))}},
		{name: "the largest read", accounts: largest, answers: []answer{ok(sign(keys[0], widest))}, wantStatus: http.StatusOK, want: []signedBalances{sign(keys[0], widest)}},
		{name: "a generator is down", answers: []answer{ok(honest), down}, wantStatus: http.StatusBadGateway},
		{name: "a read signed by a key that is not the chain's", answers: []answer{ok(honest), ok(sign(keys[2], read(asked...)))}, wantStatus: http.StatusBadGateway},
		{name: "a signature over another statement", answers: []answer{ok(forged)}, wantStatus: http.StatusBadGateway},
		{name: "a read of other accounts", answers: []answer{ok(sign(keys[0], otherAccounts))}, wantStatus: http.StatusBadGateway},
		{name: "a read missing an account", answers: []answer{ok(sign(keys[0], read(asked[0])))}, wantStatus: http.StatusBadGateway},
		{name: "a read of another token", answers: []answer{ok(sign(keys[0], otherToken))}, wantStatus: http.StatusBadGateway},
		{name: "a read of another chain", answers: []answer{ok(sign(keys[0], otherChain))}, wantStatus: http.StatusBadGateway},
		{name: "a read naming owners", answers: []answer{ok(sign(keys[0], withOwners))}, wantStatus: http.StatusBadGateway},
		// Read whole, the answer would verify.
		{name: "an answer over the cap", answers: []answer{{http.StatusOK, append(bytes.Repeat([]byte(" "), maxBalancesAnswerBytes), honestJSON...)}}, wantStatus: http.StatusBadGateway, wantReason: "answer is over"},
		{name: "a generator cannot make the read in one call", answers: []answer{ok(honest), needsSplit}, wantStatus: http.StatusUnprocessableEntity},
		{name: "a generator down and another that cannot make the read in one call", answers: []answer{down, needsSplit}, wantStatus: http.StatusUnprocessableEntity},
		{name: "a generator that cannot make the read in one call and another down", answers: []answer{needsSplit, down}, wantStatus: http.StatusUnprocessableEntity},
		{name: "every generator finds the request invalid", answers: []answer{invalid, invalid}, wantStatus: http.StatusBadRequest, wantReason: "account cannot hold the token"},
		{name: "every generator answers 400 with a page that is not JSON", answers: []answer{{http.StatusBadRequest, []byte("<html>400 Bad Request</html>")}}, wantStatus: http.StatusBadGateway},
		{name: "every generator answers 400 without a message", answers: []answer{{http.StatusBadRequest, map[string]string{"detail": "bad request"}}}, wantStatus: http.StatusBadGateway},
		// Read whole, the answer would give a reason.
		{name: "every generator answers 400 with a body over the cap", answers: []answer{{http.StatusBadRequest, append(bytes.Repeat([]byte(" "), maxBalancesAnswerBytes), invalidJSON...)}}, wantStatus: http.StatusBadGateway},
		{name: "a generator finds the request invalid and another answers 400 without a message", answers: []answer{invalid, {http.StatusBadRequest, map[string]string{}}}, wantStatus: http.StatusBadGateway},
		{name: "a generator finds the request invalid and another reads it", answers: []answer{ok(honest), invalid}, wantStatus: http.StatusBadGateway},
		{name: "an eip155 chain", chain: "eip155:1", answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "a tron chain this host does not serve", disabled: true, answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "a token written with 0x", token: "0x" + token, answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "an account in upper case", accounts: []string{strings.ToUpper("00000000000000000000000000000000000000ab")}, answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "an account twice", accounts: []string{asked[0], asked[1], asked[0]}, answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "more accounts than a generator reads", accounts: append(slices.Clone(largest), fmt.Sprintf("%040x", maxBalanceAccounts+1)), answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "a solana chain", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusOK, want: []signedBalances{solanaHonest}},
		{name: "a tron token on a solana chain", chain: solanaCAIP2, accounts: solanaAsked, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
		{name: "a tron account on a solana chain", chain: solanaCAIP2, token: solanaToken, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
		// 31 ones decode to 31 zero bytes.
		{name: "a solana account of 31 bytes", chain: solanaCAIP2, token: solanaToken, accounts: []string{strings.Repeat("1", 31)}, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
		{name: "a solana account on a tron chain", accounts: solanaAsked[:1], answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "an owner's account on a solana chain", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked[:1], owners: []string{solanaOwner}, answers: []answer{ok(sign(keys[0], ownerRead))}, wantStatus: http.StatusOK, want: []signedBalances{sign(keys[0], ownerRead)}},
		{name: "a read without the owners asked for", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked[:1], owners: []string{solanaOwner}, answers: []answer{ok(sign(keys[0], withoutOwners))}, wantStatus: http.StatusBadGateway},
		{name: "a read of an account no owner asked for holds", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked[:1], owners: []string{solanaOwner}, answers: []answer{ok(sign(keys[0], strayAccount))}, wantStatus: http.StatusBadGateway},
		{name: "owners on a tron chain", owners: []string{asked[0]}, answers: []answer{ok(honest)}, wantStatus: http.StatusBadRequest},
		{name: "an owner twice", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked, owners: []string{solanaOwner, solanaOwner}, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
		{name: "a solana owner of 31 bytes", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked, owners: []string{strings.Repeat("1", 31)}, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
		{name: "more owners than a generator looks up", chain: solanaCAIP2, token: solanaToken, accounts: solanaAsked, owners: tooManyOwners, answers: []answer{ok(solanaHonest)}, wantStatus: http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			chainID, requestedToken, accounts := caip2, token, asked
			if tc.chain != "" {
				chainID = tc.chain
			}
			if tc.token != "" {
				requestedToken = tc.token
			}
			if tc.accounts != nil {
				accounts = tc.accounts
			}
			var requests atomic.Int32
			served := chain.Config{Prefix: "Balances__Test", Mode: chain.ModeTokens, CAIP2: chainID, Signers: signers, Required: 2}
			for _, a := range tc.answers {
				generator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					// Decoded with a struct spelling the generator's field names, so renaming a JSON
					// field of generatorBalancesRequest fails here.
					var req struct {
						Token    string   `json:"token"`
						Accounts []string `json:"accounts"`
						Owners   []string `json:"owners"`
					}
					if r.Method != http.MethodPost || r.URL.Path != balancesEndpoint || json.NewDecoder(r.Body).Decode(&req) != nil ||
						req.Token != requestedToken || !slices.Equal(req.Accounts, accounts) || !slices.Equal(req.Owners, tc.owners) {
						http.Error(w, "not the read asked for", http.StatusBadRequest)
						return
					}
					requests.Add(1)
					w.WriteHeader(a.status)
					if raw, isRaw := a.body.([]byte); isRaw {
						_, _ = w.Write(raw)
						return
					}
					_ = json.NewEncoder(w).Encode(a.body)
				}))
				t.Cleanup(generator.Close)
				served.Generators = append(served.Generators, chain.Generator{URL: generator.URL})
			}
			cfg := *DefaultConfig
			cfg.Chains = []chain.Config{served}
			h := &Host{config: &cfg}
			if !tc.disabled {
				h.chains = []chain.Collections{served.Collections()}
			}
			body, err := json.Marshal(balancesRequest{Chain: chainID, Token: requestedToken, Accounts: accounts, Owners: tc.owners})
			require.NoError(t, err)

			w := httptest.NewRecorder()
			h.StateHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, balancesEndpoint, bytes.NewReader(body)))

			require.Equal(t, tc.wantStatus, w.Code, w.Body.String())
			if tc.wantStatus == http.StatusBadRequest && tc.wantReason == "" {
				require.Zero(t, requests.Load())
				return
			}
			require.Equal(t, int32(len(tc.answers)), requests.Load(), "every generator is asked")
			require.Contains(t, w.Body.String(), tc.wantReason)
			if tc.wantStatus != http.StatusOK {
				return
			}
			var got balancesAnswer
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
			require.Equal(t, balancesAnswer{Reads: tc.want}, got)
		})
	}
}

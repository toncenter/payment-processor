package app_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/toncenter/payment-processor/internal/api"
	"github.com/toncenter/payment-processor/internal/app"
	"github.com/toncenter/payment-processor/internal/config"
	"github.com/toncenter/payment-processor/internal/status"
	"github.com/toncenter/payment-processor/internal/testdb"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
)

const (
	subA          = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10"
	subB          = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a11"
	consumerToken = "consumer-token-0123456789abcdef0123"
	v3Key         = "test-v3-key"
	startBlock    = 1000
)

var whSecret = "whsec_" + base64.StdEncoding.EncodeToString([]byte("payment-processor-test-secret-01"))

func account(b byte) tonaddr.Address {
	var a tonaddr.Address
	a.Account[0], a.Account[31] = b, b
	return a
}

var (
	cold     = account(0xC0)
	stranger = account(0x57)
)

// clock is the clock of the worker. step makes every reading move it, to
// model a process that was delayed between two steps.
type clock struct {
	mu   sync.Mutex
	t    time.Time
	step time.Duration
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.t
	c.t = c.t.Add(c.step)
	return now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// message is an external message the v3 double received.
type message struct {
	dst        tonaddr.Address
	stateInit  bool
	validUntil int64
	seqno      uint32
	// amount is the value of a hot withdrawal.
	amount uint64
}

// v3 is a test double of the two v3 API methods of the sending path.
type v3 struct {
	t   testing.TB
	srv *httptest.Server
	hot tonaddr.Address

	mu       sync.Mutex
	status   string
	balance  uint64
	seqno    *uint32
	failSend bool
	messages []message
}

func newV3(t testing.TB, hot tonaddr.Address) *v3 {
	v := &v3{t: t, hot: hot, status: "uninit"}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v3/wallet", v.wallet)
	mux.HandleFunc("POST /api/v3/message", v.message)
	v.srv = httptest.NewServer(mux)
	t.Cleanup(v.srv.Close)
	return v
}

func (v *v3) authorized(w http.ResponseWriter, r *http.Request) bool {
	if r.Header.Get("X-Api-Key") != v3Key {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"api key","code":401}`))
		return false
	}
	return true
}

func (v *v3) wallet(w http.ResponseWriter, r *http.Request) {
	if !v.authorized(w, r) {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	a, err := tonaddr.Parse(r.URL.Query().Get("address"))
	if err != nil || a != v.hot {
		v.t.Errorf("v3 double: wallet state read for %q; only hot is ever read", r.URL.Query().Get("address"))
		w.WriteHeader(http.StatusConflict)
		return
	}
	resp := map[string]any{
		"balance": fmt.Sprint(v.balance), "status": v.status,
		"last_transaction_lt": "0", "last_transaction_hash": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
	}
	if v.seqno != nil {
		resp["seqno"], resp["wallet_type"] = *v.seqno, "wallet v5 r1"
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (v *v3) message(w http.ResponseWriter, r *http.Request) {
	if !v.authorized(w, r) {
		return
	}
	var req struct {
		BOC string `json:"boc"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		v.t.Errorf("v3 double: %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(req.BOC)
	if err != nil {
		v.t.Errorf("v3 double: boc: %v", err)
	}
	m, err := v.parse(raw)
	if err != nil {
		v.t.Errorf("v3 double: message: %v", err)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.messages = append(v.messages, m)
	if v.failSend {
		// The message reached the network, the answer did not come back.
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(`{"error":"timeout","code":504}`))
		return
	}
	_, _ = w.Write([]byte(`{"message_hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`))
}

func (v *v3) parse(boc []byte) (m message, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	c, err := cell.FromBOC(boc)
	if err != nil {
		return m, err
	}
	var ext tlb.ExternalMessage
	if err := tlb.LoadFromCell(&ext, c.MustBeginParse()); err != nil {
		return m, err
	}
	if m.dst, err = tonaddr.ParseRaw(ext.DstAddr.StringRaw()); err != nil {
		return m, err
	}
	m.stateInit = ext.StateInit != nil
	body := ext.Body.MustBeginParse()
	if m.dst != v.hot {
		// V3R2: signature, subwallet_id, valid_until, seqno.
		body.MustLoadSlice(512)
		body.MustLoadUInt(32)
		m.validUntil = int64(body.MustLoadUInt(32))
		m.seqno = uint32(body.MustLoadUInt(32))
		return m, nil
	}
	// V5R1: opcode, wallet_id, valid_until, seqno, one send action.
	body.MustLoadUInt(32)
	body.MustLoadUInt(32)
	m.validUntil = int64(body.MustLoadUInt(32))
	m.seqno = uint32(body.MustLoadUInt(32))
	body.MustLoadBoolBit()
	action := body.MustLoadRef()
	action.MustLoadRef()
	action.MustLoadUInt(32)
	action.MustLoadUInt(8)
	var out tlb.Message
	if err := tlb.LoadFromCell(&out, action.MustLoadRef()); err != nil {
		return m, err
	}
	in := out.AsInternal()
	if dst, _ := tonaddr.ParseRaw(in.DstAddr.StringRaw()); dst != cold {
		return m, fmt.Errorf("withdrawal to %s, not to cold", in.DstAddr.StringRaw())
	}
	m.amount = in.Amount.Nano().Uint64()
	return m, nil
}

func (v *v3) setHot(status string, balance uint64, seqno *uint32) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.status, v.balance, v.seqno = status, balance, seqno
}

func (v *v3) setFail(fail bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.failSend = fail
}

// sent returns the messages received so far.
func (v *v3) sent() []message {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]message(nil), v.messages...)
}

func u32(n uint32) *uint32 { return &n }

// chain produces the transactions of a simulated network with consistent
// lt, blocks and prev_trans references.
type chain struct {
	mc       int32
	lt       int64
	n        uint64
	accounts map[tonaddr.Address]*accountState
}

type accountState struct {
	lt      int64
	hash    string
	deleted bool
}

var zeroHash = base64.StdEncoding.EncodeToString(make([]byte, 32))

func internalMsg(src, dst tonaddr.Address, value uint64) map[string]any {
	return map[string]any{"source": src.Raw(), "destination": dst.Raw(), "value": fmt.Sprint(value), "bounce": false, "bounced": false}
}

func externalIn(dst tonaddr.Address) map[string]any {
	return map[string]any{"source": nil, "destination": dst.Raw(), "value": nil}
}

// tx appends a transaction of the account in a new block.
func (c *chain) tx(a tonaddr.Address, in map[string]any, outs []map[string]any, endStatus string) json.RawMessage {
	c.mc += 3
	c.lt += 1000
	c.n++
	sum := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("tx"), c.n))
	hash := base64.StdEncoding.EncodeToString(sum[:])
	prevLT, prevHash := int64(0), zeroHash
	if st := c.accounts[a]; st != nil && !st.deleted {
		prevLT, prevHash = st.lt, st.hash
	}
	c.accounts[a] = &accountState{lt: c.lt, hash: hash, deleted: endStatus == "nonexist"}
	if outs == nil {
		outs = []map[string]any{}
	}
	ev, err := json.Marshal(map[string]any{
		"id": "tx:mainnet:" + hash, "type": "transaction", "mc_seqno": c.mc, "matched_addresses": []string{a.Raw()},
		"transaction": map[string]any{
			"account": a.Raw(), "hash": hash, "lt": fmt.Sprint(c.lt), "now": 1794225600 + int64(c.n),
			"mc_block_seqno": c.mc, "prev_trans_hash": prevHash, "prev_trans_lt": fmt.Sprint(prevLT),
			"orig_status": "uninit", "end_status": endStatus, "emulated": false, "finality": "finalized",
			"in_msg": in, "out_msgs": outs,
		},
	})
	if err != nil {
		panic(err)
	}
	return ev
}

// payment is an incoming transfer to an undeployed deposit.
func (c *chain) payment(deposit tonaddr.Address, amount uint64) json.RawMessage {
	return c.tx(deposit, internalMsg(stranger, deposit, amount), nil, "uninit")
}

// sweep is an executed sweep: the whole balance goes to hot, the deposit is
// destroyed.
func (c *chain) sweep(deposit, hot tonaddr.Address, amount uint64) json.RawMessage {
	return c.tx(deposit, externalIn(deposit), []map[string]any{internalMsg(deposit, hot, amount)}, "nonexist")
}

// withdrawal is an executed hot withdrawal to cold.
func (c *chain) withdrawal(hot tonaddr.Address, amount uint64) json.RawMessage {
	return c.tx(hot, externalIn(hot), []map[string]any{internalMsg(hot, cold, amount)}, "active")
}

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	subs  *testsub.Server
	v3    *v3
	clock *clock
	chain *chain
	cfg   *config.Config
	logs  *syncBuffer
	app   *app.App
	hot   tonaddr.Address
	w     *wallet.Wallets
}

func testSeed(t testing.TB) string {
	t.Helper()
	raw, err := os.ReadFile("../wallet/testdata/deposit_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Seed string `json:"seed"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v.Seed
}

// newEnv prepares a database, the doubles of ton-webhooks and the v3 API and
// an active subscription A; start runs the service on them.
func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{
		t: t, pool: testdb.Pool(t), subs: testsub.New(t), logs: &syncBuffer{},
		clock: &clock{t: time.Now()},
		chain: &chain{mc: startBlock, lt: 1_000_000, accounts: map[tonaddr.Address]*accountState{}},
	}
	seed := testSeed(t)
	w, err := wallet.New(seed, false, cold)
	if err != nil {
		t.Fatal(err)
	}
	e.w, e.hot = w, w.Hot()
	e.v3 = newV3(t, e.hot)
	v3URL, err := url.Parse(e.v3.srv.URL + "/api/v3")
	if err != nil {
		t.Fatal(err)
	}
	e.cfg = &config.Config{
		Network:             config.Mainnet,
		Seed:                config.Secret(seed),
		ColdWallet:          cold,
		WebhooksAPIURL:      e.subs.URL(),
		WebhooksAPIToken:    testsub.APIKey,
		SubscriptionID:      subA,
		SubscriptionSecret:  config.Secret(whSecret),
		IndexerAPIURL:       v3URL,
		IndexerAPIKey:       v3Key,
		ConsumerToken:       consumerToken,
		WebhookTolerance:    5 * time.Minute,
		WebhookMaxBodyBytes: 64 << 20,

		SweepMinBalance:          100,
		HotWalletMinBalance:      1_000,
		HotWalletResidualBalance: 5_000,
		HotWalletMaxBalance:      50_000,
		ColdMinAmount:            10_000,

		SendUntilMargin:          60 * time.Second,
		SubscriptionMaxLagBlocks: 300,
		SubscriptionPollInterval: 10 * time.Second,
		HotCheckInterval:         time.Minute,
		SendingEnabled:           true,
	}
	e.subs.Create(subA, startBlock)
	e.subs.Advance(subA, startBlock-1, startBlock)
	return e
}

// start runs the service as a restart does and fails the test on an error.
func (e *env) start() *env {
	e.t.Helper()
	if err := e.tryStart(); err != nil {
		e.t.Fatalf("start: %v", err)
	}
	return e
}

func (e *env) tryStart() error {
	a, err := e.instance()
	if err != nil {
		return err
	}
	e.app = a
	return nil
}

// instance starts one more instance of the service on the same database.
func (e *env) instance() (*app.App, error) {
	log := slog.New(slog.NewJSONHandler(e.logs, nil))
	return app.New(context.Background(), e.cfg, e.pool, log, app.Options{Now: e.clock.Now, Registry: prometheus.NewRegistry()})
}

// tick moves the network one block forward with the subscription following
// it and runs one pass of the worker.
func (e *env) tick() {
	e.t.Helper()
	e.chain.mc++
	e.follow()
	e.app.Worker.Tick(context.Background())
}

// follow puts the subscription at the head of the simulated network.
func (e *env) follow() {
	mc := e.chain.mc
	e.subs.Edit(e.cfg.SubscriptionID, func(s *testsub.Subscription) { s.Position, s.Head = mc, &mc })
}

// deliver posts a signed batch to the public listener and returns the code.
func (e *env) deliver(events ...json.RawMessage) int {
	e.t.Helper()
	return e.deliverTo(e.app, events...)
}

func (e *env) deliverTo(a *app.App, events ...json.RawMessage) int {
	e.t.Helper()
	from := int32(1<<31 - 1)
	for _, ev := range events {
		var x struct {
			McSeqno int32 `json:"mc_seqno"`
		}
		_ = json.Unmarshal(ev, &x)
		from = min(from, x.McSeqno)
	}
	body, err := json.Marshal(map[string]any{
		"type": "events.batch", "timestamp": "2026-11-10T12:00:00Z",
		"data": map[string]any{
			"subscription_id": e.cfg.SubscriptionID, "network": "mainnet", "stream": "transactions",
			"config_version": 1, "from_cursor": "a", "cursor": "b",
			"range":         map[string]any{"from_mc_seqno": from, "to_mc_seqno": e.chain.mc, "partial": false},
			"head_mc_seqno": e.chain.mc, "events": events,
		},
	})
	if err != nil {
		e.t.Fatal(err)
	}
	wh, err := standardwebhooks.NewWebhook(whSecret)
	if err != nil {
		e.t.Fatal(err)
	}
	id, ts := fmt.Sprintf("msg_%d", time.Now().UnixNano()), time.Now()
	sig, err := wh.Sign(id, ts, body)
	if err != nil {
		e.t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header.Set("webhook-id", id)
	req.Header.Set("webhook-timestamp", fmt.Sprint(ts.Unix()))
	req.Header.Set("webhook-signature", sig)
	rec := httptest.NewRecorder()
	a.Public.ServeHTTP(rec, req)
	return rec.Code
}

// mustDeliver delivers a batch. The subscription then has it behind it and,
// as ton-webhooks does on an acknowledgement, remembers the time.
func (e *env) mustDeliver(events ...json.RawMessage) {
	e.t.Helper()
	if code := e.deliver(events...); code != http.StatusNoContent {
		e.t.Fatalf("delivery = %d, logs:\n%s", code, e.logs.String())
	}
	e.follow()
	now := time.Now()
	e.subs.Edit(e.cfg.SubscriptionID, func(s *testsub.Subscription) { s.LastSuccess = &now })
}

func (e *env) private(method, path, token string, body any) (int, http.Header, []byte) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			e.t.Fatal(err)
		}
		rd = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	e.app.Private.ServeHTTP(rec, req)
	return rec.Code, rec.Header(), rec.Body.Bytes()
}

// issue requests the deposit address of a user.
func (e *env) issue(user string) (int, tonaddr.Address) {
	e.t.Helper()
	code, _, body := e.private(http.MethodPost, "/v1/deposit-addresses", consumerToken, map[string]string{"user_id": user, "asset": "TON"})
	if code != http.StatusOK {
		return code, tonaddr.Address{}
	}
	var resp struct {
		Address string `json:"address"`
		Asset   string `json:"asset"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Asset != "TON" {
		e.t.Fatalf("deposit address response %s: %v", body, err)
	}
	a, flags, err := tonaddr.ParseFriendly(resp.Address)
	if err != nil || flags.Bounceable || flags.Testnet {
		e.t.Fatalf("address %q is not the mainnet non-bounceable form: %v", resp.Address, err)
	}
	return code, a
}

func (e *env) mustIssue(user string) tonaddr.Address {
	e.t.Helper()
	code, a := e.issue(user)
	if code != http.StatusOK {
		e.t.Fatalf("deposit address for %s = %d, logs:\n%s", user, code, e.logs.String())
	}
	return a
}

func (e *env) status() status.Report {
	e.t.Helper()
	code, _, body := e.private(http.MethodGet, "/v1/status", "", nil)
	if code != http.StatusOK {
		e.t.Fatalf("status = %d %s", code, body)
	}
	var r status.Report
	if err := json.Unmarshal(body, &r); err != nil {
		e.t.Fatal(err)
	}
	return r
}

func (e *env) feed() []api.Payment {
	e.t.Helper()
	code, _, body := e.private(http.MethodGet, "/v1/payments?limit=1000", consumerToken, nil)
	if code != http.StatusOK {
		e.t.Fatalf("feed = %d %s", code, body)
	}
	var p api.Page
	if err := json.Unmarshal(body, &p); err != nil {
		e.t.Fatal(err)
	}
	return p.Payments
}

// metric reads a gauge or an unlabelled counter from /metrics.
func (e *env) metric(name string) float64 {
	e.t.Helper()
	_, _, body := e.private(http.MethodGet, "/metrics", "", nil)
	for _, line := range strings.Split(string(body), "\n") {
		if rest, ok := strings.CutPrefix(line, "payment_processor_"+name+" "); ok {
			v, err := strconv.ParseFloat(rest, 64)
			if err != nil {
				e.t.Fatal(err)
			}
			return v
		}
	}
	e.t.Fatalf("metric %s not found", name)
	return 0
}

type walletState struct {
	attempts  int
	sendUntil *time.Time
	deletedLT int64
	lastLT    int64
	userID    *string
}

func (e *env) wallet(a tonaddr.Address) walletState {
	e.t.Helper()
	var w walletState
	err := e.pool.QueryRow(context.Background(), `select send_attempts, send_until, deleted_lt, last_lt, user_id
		from wallets where address = $1`, a.Bytes()).Scan(&w.attempts, &w.sendUntil, &w.deletedLT, &w.lastLT, &w.userID)
	if err != nil {
		e.t.Fatalf("wallet %s: %v", a, err)
	}
	return w
}

func (e *env) progress() status.Progress {
	e.t.Helper()
	p, err := status.LoadProgress(context.Background(), e.pool)
	if err != nil || p == nil {
		e.t.Fatalf("progress: %v %v", p, err)
	}
	return *p
}

// to counts the messages the v3 double received for a wallet.
func to(msgs []message, a tonaddr.Address) (n int) {
	for _, m := range msgs {
		if m.dst == a {
			n++
		}
	}
	return n
}

func has(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

package webhook_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/toncenter/payment-processor/internal/ledger"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/testdb"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/webhook"
)

const testSubscription = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10"

var (
	testSecret  = "whsec_" + base64.StdEncoding.EncodeToString([]byte("payment-processor-test-secret-01"))
	otherSecret = "whsec_" + base64.StdEncoding.EncodeToString([]byte("payment-processor-test-secret-02"))
)

type fixtureWallet struct {
	Address        string `json:"address"`
	Role           string `json:"role"`
	UserID         string `json:"user_id"`
	SubwalletID    *int64 `json:"subwallet_id"`
	ChainFromFirst bool   `json:"chain_from_first"`
}

type walletExpect struct {
	LastLT     string `json:"last_lt"`
	DeletedLT  string `json:"deleted_lt"`
	VerifiedLT string `json:"verified_lt"`
	Broken     bool   `json:"broken"`
}

type fixture struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Synthetic   bool            `json:"synthetic"`
	Hot         string          `json:"hot"`
	Cold        string          `json:"cold"`
	Wallets     []fixtureWallet `json:"wallets"`
	Expect      struct {
		Kinds    []string                `json:"kinds"`
		Payments map[string]string       `json:"payments"`
		Wallets  map[string]walletExpect `json:"wallets"`
	} `json:"expect"`
	Batch json.RawMessage `json:"batch"`
}

// events returns the raw events of the fixture batch.
func (f *fixture) events(t *testing.T) []json.RawMessage {
	t.Helper()
	var b struct {
		Data struct {
			Events []json.RawMessage `json:"events"`
		} `json:"data"`
	}
	if err := json.Unmarshal(f.Batch, &b); err != nil {
		t.Fatal(err)
	}
	return b.Data.Events
}

func loadFixtures(t *testing.T) []*fixture {
	t.Helper()
	paths, err := filepath.Glob("testdata/fixtures/*.json")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	var out []*fixture
	for _, p := range paths {
		out = append(out, loadFixture(t, strings.TrimSuffix(filepath.Base(p), ".json")))
	}
	return out
}

func loadFixture(t *testing.T, name string) *fixture {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata/fixtures", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return &f
}

func mustAddr(t testing.TB, s string) tonaddr.Address {
	t.Helper()
	a, err := tonaddr.Parse(s)
	if err != nil {
		t.Fatalf("%s: %v", s, err)
	}
	return a
}

// syncBuffer collects log output from concurrent handlers.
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

// env is a receiver on its own database.
type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	h      http.Handler
	logs   *syncBuffer
	ledger *ledger.Ledger
	secret string
}

func newEnv(t *testing.T, f *fixture) *env {
	t.Helper()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, pool: pool, logs: &syncBuffer{}, secret: testSecret}
	e.ledger = &ledger.Ledger{Hot: mustAddr(t, f.Hot), Cold: mustAddr(t, f.Cold)}
	e.h = e.handler(testSecret)
	for _, w := range f.Wallets {
		e.addWallet(w)
	}
	// The worker creates the progress row before the listener opens.
	if _, err := pool.Exec(context.Background(),
		"insert into progress (subscription_id, mc_seqno) values ($1, $2)", testSubscription, testProgress); err != nil {
		t.Fatal(err)
	}
	return e
}

// testProgress is progress.mc_seqno of a new test database: after every
// block of the fixtures, so that tests of other things do not move it.
const testProgress = 200000000

func (e *env) handler(secret string) http.Handler {
	return e.handlerWith(secret, 64<<20)
}

func (e *env) handlerWith(secret string, maxBody int64) http.Handler {
	e.t.Helper()
	log := slog.New(slog.NewJSONHandler(e.logs, nil))
	h, err := webhook.New(webhook.Config{
		SubscriptionID: testSubscription,
		Network:        "mainnet",
		Secret:         secret,
		Tolerance:      5 * time.Minute,
		MaxBodyBytes:   maxBody,
	}, e.pool, e.ledger, webhook.NewMetrics(prometheus.NewRegistry()), log)
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

func (e *env) addWallet(w fixtureWallet) {
	e.t.Helper()
	var user *string
	if w.UserID != "" {
		user = &w.UserID
	}
	_, err := e.pool.Exec(context.Background(), `insert into wallets
			(address, role, subwallet_id, user_id, asset, chain_from_first)
		values ($1, $2, $3, $4, 'TON', $5)`,
		mustAddr(e.t, w.Address).Bytes(), w.Role, w.SubwalletID, user, w.ChainFromFirst)
	if err != nil {
		e.t.Fatal(err)
	}
}

// sign returns Standard Webhooks headers for body.
func sign(t testing.TB, secret, id string, ts time.Time, body []byte) http.Header {
	t.Helper()
	wh, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := wh.Sign(id, ts, body)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", fmt.Sprint(ts.Unix()))
	h.Set("webhook-signature", sig)
	return h
}

var deliveryCounter struct {
	sync.Mutex
	n int
}

func nextID() string {
	deliveryCounter.Lock()
	defer deliveryCounter.Unlock()
	deliveryCounter.n++
	return fmt.Sprintf("msg_test%018d", deliveryCounter.n)
}

// deliver signs body with the current secret and posts it.
func (e *env) deliver(body []byte) int {
	return e.deliverWith(e.h, sign(e.t, e.secret, nextID(), time.Now(), body), body)
}

func (e *env) deliverWith(h http.Handler, hdr http.Header, body []byte) int {
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header = hdr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func mustDeliver(t *testing.T, e *env, body []byte) {
	t.Helper()
	if code := e.deliver(body); code != http.StatusNoContent {
		t.Fatalf("delivery = %d, logs:\n%s", code, e.logs.String())
	}
}

// batchOf wraps events in an events.batch envelope of the test subscription.
func batchOf(t testing.TB, events []json.RawMessage) []byte {
	t.Helper()
	minMc, maxMc := int32(1<<31-1), int32(0)
	for _, ev := range events {
		var e struct {
			McSeqno int32 `json:"mc_seqno"`
		}
		_ = json.Unmarshal(ev, &e)
		minMc, maxMc = min(minMc, e.McSeqno), max(maxMc, e.McSeqno)
	}
	b, err := json.Marshal(map[string]any{
		"type":      "events.batch",
		"timestamp": "2026-11-10T12:00:00Z",
		"data": map[string]any{
			"subscription_id": testSubscription,
			"network":         "mainnet",
			"stream":          "transactions",
			"config_version":  1,
			"from_cursor":     "a",
			"cursor":          "b",
			"range":           map[string]any{"from_mc_seqno": minMc, "to_mc_seqno": maxMc, "partial": false},
			"head_mc_seqno":   maxMc,
			"events":          events,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type paymentRow struct {
	Seq     int64
	TxHash  string
	UserID  string
	Deposit string
	Amount  string
	Source  string
	Time    int64
	LT      int64
}

func (e *env) payments() []paymentRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `select seq, encode(tx_hash, 'base64'), coalesce(user_id, ''),
			encode(deposit_address, 'hex'), amount::text, coalesce(encode(source, 'hex'), ''),
			extract(epoch from tx_time)::bigint, lt
		from payments order by seq`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []paymentRow
	for rows.Next() {
		var p paymentRow
		if err := rows.Scan(&p.Seq, &p.TxHash, &p.UserID, &p.Deposit, &p.Amount, &p.Source, &p.Time, &p.LT); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

type walletRow struct {
	Address        string
	LastLT         int64
	DeletedLT      int64
	VerifiedLT     *int64
	VerifiedHash   string
	VerifiedMc     *int32
	VerifiedDelete bool
	FromFirst      bool
	SendAttempts   int
}

func (w walletRow) broken() bool {
	v := int64(0)
	if w.VerifiedLT != nil {
		v = *w.VerifiedLT
	}
	return w.LastLT > v
}

func (e *env) wallets() map[string]walletRow {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `select address, last_lt, deleted_lt, verified_lt,
			coalesce(encode(verified_hash, 'base64'), ''), verified_mc_seqno, verified_deleted, chain_from_first, send_attempts
		from wallets`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]walletRow{}
	for rows.Next() {
		var w walletRow
		var addr []byte
		if err := rows.Scan(&addr, &w.LastLT, &w.DeletedLT, &w.VerifiedLT, &w.VerifiedHash, &w.VerifiedMc,
			&w.VerifiedDelete, &w.FromFirst, &w.SendAttempts); err != nil {
			e.t.Fatal(err)
		}
		a, err := tonaddr.FromBytes(addr)
		if err != nil {
			e.t.Fatal(err)
		}
		w.Address = a.Raw()
		out[w.Address] = w
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

// paymentSet is the content of payments without seq, for comparing
// databases filled in different orders.
func paymentSet(ps []paymentRow) []string {
	var out []string
	for _, p := range ps {
		out = append(out, fmt.Sprintf("%s %s %s %s %s %d %d", p.TxHash, p.UserID, p.Deposit, p.Amount, p.Source, p.Time, p.LT))
	}
	sort.Strings(out)
	return out
}

func (e *env) progress() (mc int32, skipped *int32, ok bool) {
	e.t.Helper()
	err := e.pool.QueryRow(context.Background(), "select mc_seqno, skipped_mc_seqno from progress").Scan(&mc, &skipped)
	if err != nil {
		return 0, nil, false
	}
	return mc, skipped, true
}

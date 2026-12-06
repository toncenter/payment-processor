package api_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/api"
	"github.com/toncenter/payment-processor/internal/ledger"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/testdb"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

const token = "consumer-token-0123456789abcdef0123"

const (
	deposit = "0:8603F249AADC2BC7887E844BF38E7762C618B0B1747EFA672A78B803BCACE937"
	hot     = "0:86FE15F5BBE0A296CFEFCA2B276FF687F8DD112EDD8FDEAFB19DA4A34777CB8F"
)

func addr(t testing.TB, s string) tonaddr.Address {
	t.Helper()
	a, err := tonaddr.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func setup(t *testing.T) (*pgxpool.Pool, http.Handler) {
	t.Helper()
	pool := testdb.Pool(t)
	ctx := context.Background()
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `insert into wallets (address, role, subwallet_id, user_id, asset) values
		($1, 'deposit', 1, 'user-1', 'TON'), ($2, 'hot', null, null, 'TON')`,
		addr(t, deposit).Bytes(), addr(t, hot).Bytes())
	if err != nil {
		t.Fatal(err)
	}
	a := api.New(pool, token, false, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return pool, a.Handler()
}

// applyFixture applies the real transactions of the deposit_lifecycle
// fixture through the ledger.
func applyFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	raw, err := os.ReadFile("../webhook/testdata/fixtures/deposit_lifecycle.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Batch struct {
			Data struct {
				Events []struct {
					Transaction json.RawMessage `json:"transaction"`
				} `json:"events"`
			} `json:"data"`
		} `json:"batch"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	l := &ledger.Ledger{Hot: addr(t, hot), Cold: addr(t, hot)}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := ledger.Lock(ctx, tx); err != nil {
		t.Fatal(err)
	}
	for _, ev := range f.Batch.Data.Events {
		x, err := ledger.ParseTx(ev.Transaction)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.Apply(ctx, tx, x); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, h http.Handler, query string, auth string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/payments"+query, nil)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func page(t *testing.T, h http.Handler, query string) api.Page {
	t.Helper()
	code, body := get(t, h, query, "Bearer "+token)
	if code != http.StatusOK {
		t.Fatalf("%s = %d %s", query, code, body)
	}
	var p api.Page
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// the response equals the reference JSON written from the real
// transactions; tx_hash is the lowercase hexadecimal transaction hash.
func TestFeedReference(t *testing.T) {
	pool, h := setup(t)
	applyFixture(t, pool)

	code, body := get(t, h, "?after=0&limit=2", "Bearer "+token)
	if code != http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}
	want, err := os.ReadFile("testdata/feed_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var got, exp any
	_ = json.Unmarshal(body, &got)
	_ = json.Unmarshal(want, &exp)
	g, _ := json.Marshal(got)
	e, _ := json.Marshal(exp)
	if !bytes.Equal(g, e) {
		t.Fatalf("feed:\n%s\nwant:\n%s", body, want)
	}

	// Transaction hashes use lowercase hexadecimal.
	// over the 32 hash bytes, which v3 shows in base64.
	hash, _ := base64.StdEncoding.DecodeString("yoEp409QOfb7DYOfMrjs1iiqM/URrngvw061OxQlY+g=")
	p := page(t, h, "?limit=1")
	if p.Payments[0].TxHash != fmt.Sprintf("%x", hash) {
		t.Fatalf("tx_hash %s, expected hexadecimal %x", p.Payments[0].TxHash, hash)
	}

	empty := page(t, h, "?after=4")
	if len(empty.Payments) != 0 || empty.Next != 4 {
		t.Fatalf("empty page %+v, want next = after", empty)
	}
	if body := mustRaw(t, h, "?after=4"); !bytes.Contains(body, []byte(`"payments":[]`)) {
		t.Fatalf("empty page is not an empty array: %s", body)
	}
}

func mustRaw(t *testing.T, h http.Handler, q string) []byte {
	t.Helper()
	_, b := get(t, h, q, "Bearer "+token)
	return b
}

// paging through 10 000 records returns each once, in seq order.
func TestFeedPaging(t *testing.T) {
	pool, h := setup(t)
	_, err := pool.Exec(context.Background(), `insert into payments
			(tx_hash, user_id, asset, deposit_address, amount, source, tx_time, lt)
		select sha256(int8send(i)), 'user-1', 'TON', $1, 1000 + i, null, now(), i
		from generate_series(1, 10000) as i`, addr(t, deposit).Bytes())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	after, last := int64(0), int64(0)
	for {
		p := page(t, h, fmt.Sprintf("?after=%d&limit=1000", after))
		if len(p.Payments) == 0 {
			break
		}
		for _, x := range p.Payments {
			if x.Seq <= last {
				t.Fatalf("seq %d after %d", x.Seq, last)
			}
			if seen[x.TxHash] {
				t.Fatalf("%s twice", x.TxHash)
			}
			if x.Source != "" {
				t.Fatalf("source %q for a null sender", x.Source)
			}
			seen[x.TxHash], last = true, x.Seq
		}
		after = p.Next
	}
	if len(seen) != 10000 {
		t.Fatalf("%d records", len(seen))
	}
}

//	(processor side): with user_id and min_amount only the payment is
//
// returned after 1500 small transfers; a payment with an empty user_id is
// in the common feed and in no user's feed.
func TestFeedFilters(t *testing.T) {
	pool, h := setup(t)
	ctx := context.Background()
	recovered := addr(t, "0:0000000000000000000000000000000000000000000000000000000000000001")
	if _, err := pool.Exec(ctx, `insert into wallets (address, role, subwallet_id, user_id, asset)
		values ($1, 'deposit', 2, null, 'TON')`, recovered.Bytes()); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `insert into payments (tx_hash, user_id, asset, deposit_address, amount, tx_time, lt)
		select sha256(int8send(i)), 'user-1', 'TON', $1, 1000, now(), i from generate_series(1, 1500) as i`,
		addr(t, deposit).Bytes())
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `insert into payments (tx_hash, user_id, asset, deposit_address, amount, tx_time, lt) values
		(sha256('payment'), 'user-1', 'TON', $1, 50000000, now(), 2000),
		(sha256('other user'), 'user-2', 'TON', $1, 70000000, now(), 2001),
		(sha256('recovered'), null, 'TON', $2, 90000000, now(), 2002)`,
		addr(t, deposit).Bytes(), recovered.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	p := page(t, h, "?user_id=user-1&min_amount=50000000&limit=1000")
	if len(p.Payments) != 1 || p.Payments[0].Amount != "50000000" || p.Payments[0].Seq != 1501 {
		t.Fatalf("filtered feed %+v", p.Payments)
	}
	if p := page(t, h, "?user_id=user-1&limit=1000"); len(p.Payments) != 1000 {
		t.Fatalf("user feed page %d", len(p.Payments))
	}
	all := page(t, h, "?after=1500&limit=1000")
	if len(all.Payments) != 3 || all.Payments[2].UserID != "" {
		t.Fatalf("common feed %+v", all.Payments)
	}
	for _, u := range []string{"user-1", "user-2", "null", " "} {
		for _, x := range page(t, h, "?after=1500&user_id="+url.QueryEscape(u)).Payments {
			if x.UserID == "" {
				t.Fatalf("recovered payment in the feed of %q", u)
			}
		}
	}
}

func TestFeedAuthAndParameters(t *testing.T) {
	_, h := setup(t)
	for _, auth := range []string{"", "Bearer wrong", "Basic " + token, token, "Bearer " + token + "x"} {
		if code, _ := get(t, h, "", auth); code != http.StatusUnauthorized {
			t.Errorf("auth %q = %d", auth, code)
		}
	}
	for _, q := range []string{"?after=-1", "?after=x", "?limit=0", "?limit=1001", "?min_amount=1.5",
		"?min_amount=-1", "?user_id=", "?min_amount=", "?user_id=a%00b", "?user_id=%FF",
		"?user_id=" + strings.Repeat("u", api.MaxUserIDBytes+1),
		// A pair the parser cannot read must not be dropped: without its
		// user_id the query would return the payments of every user.
		"?user_id=%zz", "?user_id=a;b", "?limit=5&user_id=%"} {
		if code, _ := get(t, h, q, "Bearer "+token); code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", q, code)
		}
	}
	for _, q := range []string{"?limit=1000&min_amount=0", "?user_id=" + strings.Repeat("u", api.MaxUserIDBytes),
		"?user_id=" + url.QueryEscape("пользователь 1")} {
		if code, _ := get(t, h, q, "Bearer "+token); code != http.StatusOK {
			t.Errorf("valid query %s = %d", q, code)
		}
	}
}

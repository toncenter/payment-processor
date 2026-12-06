package webhook_test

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
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/toncenter/payment-processor/internal/ledger"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/webhook"
)

// Every fixture envelope is a valid delivery by the ton-webhooks contract.
func TestFixturesMatchOpenAPI(t *testing.T) {
	for _, f := range loadFixtures(t) {
		if err := testsub.Validate(t, "WebhookBody", f.Batch); err != nil {
			t.Errorf("%s: %v", f.Name, err)
		}
	}
}

// the classification of every fixture transaction and the
// resulting wallets and payments.
func TestFixtures(t *testing.T) {
	for _, f := range loadFixtures(t) {
		t.Run(f.Name, func(t *testing.T) {
			t.Logf("%s (synthetic=%v)", f.Description, f.Synthetic)
			events := f.events(t)
			if len(events) != len(f.Expect.Kinds) {
				t.Fatalf("%d events, %d expected kinds", len(events), len(f.Expect.Kinds))
			}

			// Kinds, through the ledger directly.
			e := newEnv(t, f)
			for i, raw := range events {
				tx := parseEvent(t, raw)
				var res ledger.Result
				err := pgxTx(t, e, func(ctx context.Context, apply func(*ledger.Tx) (ledger.Result, error)) error {
					var err error
					res, err = apply(tx)
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if string(res.Kind) != f.Expect.Kinds[i] {
					t.Errorf("event %d (%s): kind %s (%s), want %s", i, tx.Account, res.Kind, res.Reason, f.Expect.Kinds[i])
				}
			}

			// State, through the receiver on a fresh database.
			e = newEnv(t, f)
			mustDeliver(t, e, f.Batch)
			checkState(t, e, f)
			logs := e.logs.String()
			wantAnomaly := slices.Contains(f.Expect.Kinds, "anomaly")
			if wantAnomaly != strings.Contains(logs, `"msg":"anomaly"`) {
				t.Errorf("anomaly logged = %v, want %v:\n%s", !wantAnomaly, wantAnomaly, logs)
			}
			wantBreak := false
			for _, w := range f.Expect.Wallets {
				wantBreak = wantBreak || w.Broken
			}
			if wantBreak != strings.Contains(logs, "transaction chain broken") {
				t.Errorf("chain break logged = %v, want %v:\n%s", !wantBreak, wantBreak, logs)
			}
		})
	}
}

func checkState(t *testing.T, e *env, f *fixture) {
	t.Helper()
	got := map[string]string{}
	for _, p := range e.payments() {
		got[p.TxHash] = p.Amount
	}
	if len(got) != len(f.Expect.Payments) {
		t.Errorf("payments %v, want %v", got, f.Expect.Payments)
	}
	for h, amount := range f.Expect.Payments {
		if got[h] != amount {
			t.Errorf("payment %s = %q, want %s", h, got[h], amount)
		}
	}
	wallets := e.wallets()
	for addr, want := range f.Expect.Wallets {
		w, ok := wallets[mustAddr(t, addr).Raw()]
		if !ok {
			t.Fatalf("wallet %s missing", addr)
		}
		verified := ""
		if w.VerifiedLT != nil {
			verified = fmt.Sprint(*w.VerifiedLT)
		}
		if fmt.Sprint(w.LastLT) != want.LastLT || fmt.Sprint(w.DeletedLT) != want.DeletedLT ||
			verified != want.VerifiedLT || w.broken() != want.Broken {
			t.Errorf("wallet %s: last_lt %d deleted_lt %d verified_lt %s broken %v, want %+v",
				addr, w.LastLT, w.DeletedLT, verified, w.broken(), want)
		}
	}
}

func parseEvent(t testing.TB, raw json.RawMessage) *ledger.Tx {
	t.Helper()
	var ev struct {
		Transaction json.RawMessage `json:"transaction"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	tx, err := ledger.ParseTx(ev.Transaction)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func pgxTx(t *testing.T, e *env, fn func(ctx context.Context, apply func(*ledger.Tx) (ledger.Result, error)) error) error {
	t.Helper()
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := ledger.Lock(ctx, tx); err != nil {
		return err
	}
	if err := fn(ctx, func(x *ledger.Tx) (ledger.Result, error) { return e.ledger.Apply(ctx, tx, x) }); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// one set of transactions applied again, in another order and with
// other batch boundaries, leaves payments and wallets unchanged; a database
// filled event by event has the same content.
func TestReplayAndRegrouping(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	events := f.events(t)

	e := newEnv(t, f)
	mustDeliver(t, e, f.Batch)
	payments, wallets := e.payments(), e.wallets()

	rng := rand.New(rand.NewPCG(1, 2))
	for round := 0; round < 5; round++ {
		shuffled := slices.Clone(events)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		for len(shuffled) > 0 {
			n := 1 + rng.IntN(len(shuffled))
			mustDeliver(t, e, batchOf(t, shuffled[:n]))
			shuffled = shuffled[n:]
		}
		if got := e.payments(); !slices.Equal(got, payments) {
			t.Fatalf("round %d: payments changed:\n%v\n%v", round, got, payments)
		}
		if got := e.wallets(); !mapsEqual(got, wallets) {
			t.Fatalf("round %d: wallets changed:\n%+v\n%+v", round, got, wallets)
		}
	}

	// A late parallel retry of the same batch, through separate receivers as
	// in separate instances: one receiver takes MaxConcurrent at once.
	var wg sync.WaitGroup
	for range 4 {
		h := e.handler(testSecret)
		wg.Go(func() {
			if code := e.deliverWith(h, sign(t, testSecret, nextID(), time.Now(), f.Batch), f.Batch); code != http.StatusNoContent {
				t.Errorf("parallel retry = %d", code)
			}
		})
	}
	wg.Wait()
	if got := e.payments(); !slices.Equal(got, payments) {
		t.Fatal("parallel retry changed payments")
	}

	one := newEnv(t, f)
	for _, ev := range events {
		mustDeliver(t, one, batchOf(t, []json.RawMessage{ev}))
	}
	if !slices.Equal(paymentSet(one.payments()), paymentSet(payments)) {
		t.Fatal("event-by-event delivery gives other payments")
	}
	if !mapsEqual(one.wallets(), wallets) {
		t.Fatal("event-by-event delivery gives other wallets")
	}
}

func mapsEqual(a, b map[string]walletRow) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		w, ok := b[k]
		if !ok || canonical(v) != canonical(w) {
			return false
		}
	}
	return true
}

func canonical(w walletRow) string {
	return fmt.Sprintf("%s %d %d %v %s %v %v %v %d", w.Address, w.LastLT, w.DeletedLT, deref(w.VerifiedLT),
		w.VerifiedHash, deref32(w.VerifiedMc), w.VerifiedDelete, w.FromFirst, w.SendAttempts)
}

func deref(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func deref32(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}

//	(detection): a transaction missing from the middle breaks the chain;
//
// redelivery from the verified position converges it and records the
// missed payment once.
func TestChainGapAndRepair(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	events := f.events(t)
	deposit := mustAddr(t, f.Wallets[0].Address).Raw()

	e := newEnv(t, f)
	withGap := append(slices.Clone(events[:2]), events[3:]...)
	mustDeliver(t, e, batchOf(t, withGap))
	w := e.wallets()[deposit]
	if !w.broken() {
		t.Fatalf("chain not broken after a gap: %+v", w)
	}
	if !strings.Contains(e.logs.String(), "transaction chain broken") {
		t.Error("chain break not logged")
	}
	if len(e.payments()) != 3 {
		t.Fatalf("%d payments before repair", len(e.payments()))
	}

	// A new subscription reads again from the verified block.
	if err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		if err := ledger.Lock(context.Background(), tx); err != nil {
			return err
		}
		return ledger.ForgetUnverified(context.Background(), tx)
	}); err != nil {
		t.Fatal(err)
	}
	mustDeliver(t, e, batchOf(t, events[2:]))
	w = e.wallets()[deposit]
	if w.broken() {
		t.Fatalf("chain did not converge: %+v", w)
	}
	ps := e.payments()
	if len(ps) != 4 {
		t.Fatalf("%d payments after repair, want 4", len(ps))
	}
	checkState(t, e, f)
}

// synthPayments builds n payments to the deposit of the fixture with
// distinct hashes and LTs from a real payment transaction.
func synthPayments(t testing.TB, base json.RawMessage, start, n int) []json.RawMessage {
	t.Helper()
	var ev map[string]any
	if err := json.Unmarshal(base, &ev); err != nil {
		t.Fatal(err)
	}
	var out []json.RawMessage
	for i := start; i < start+n; i++ {
		var c map[string]any
		b, _ := json.Marshal(ev)
		_ = json.Unmarshal(b, &c)
		sum := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("synthetic payment"), uint64(i)))
		hash := base64.StdEncoding.EncodeToString(sum[:])
		tx := c["transaction"].(map[string]any)
		tx["hash"] = hash
		tx["lt"] = fmt.Sprint(200_000_000_000_000 + i*10)
		tx["prev_trans_lt"] = fmt.Sprint(200_000_000_000_000 + (i-1)*10)
		tx["in_msg"].(map[string]any)["value"] = fmt.Sprint(1000 + i)
		c["id"] = "tx:mainnet:" + hash
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, raw)
	}
	return out
}

// 16 concurrent deliveries and a feed reader. seq follows the
// commit order and the reader sees every record exactly once.
func TestConcurrentApplyAndReader(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	base := f.events(t)[0]
	e := newEnv(t, f)

	const writers, perWriter = 16, 20
	done := make(chan struct{})
	seen := map[string]int{}
	var readerErr error
	var rwg sync.WaitGroup
	rwg.Go(func() {
		after := int64(0)
		finish := false
		for {
			rows, err := e.pool.Query(context.Background(),
				"select seq, encode(tx_hash, 'base64') from payments where seq > $1 order by seq limit 7", after)
			if err != nil {
				readerErr = err
				return
			}
			n := 0
			for rows.Next() {
				var seq int64
				var h string
				if err := rows.Scan(&seq, &h); err != nil {
					readerErr = err
					rows.Close()
					return
				}
				if seq <= after {
					readerErr = fmt.Errorf("seq %d after %d", seq, after)
				}
				after = seq
				seen[h]++
				n++
			}
			rows.Close()
			if n == 0 && finish {
				return
			}
			select {
			case <-done:
				finish = true
			default:
			}
		}
	})

	var wg sync.WaitGroup
	for w := range writers {
		// A receiver per writer, as separate instances on one database: one
		// receiver takes MaxConcurrent deliveries at once.
		h := e.handler(testSecret)
		wg.Go(func() {
			for i, ev := range synthPayments(t, base, w*perWriter, perWriter) {
				// Mix single events and pairs with a repeat.
				body := batchOf(t, []json.RawMessage{ev})
				if i%3 == 0 {
					body = batchOf(t, []json.RawMessage{ev, ev})
				}
				if code := e.deliverWith(h, sign(t, testSecret, nextID(), time.Now(), body), body); code != http.StatusNoContent {
					t.Errorf("writer %d: %d", w, code)
					return
				}
			}
		})
	}
	wg.Wait()
	close(done)
	rwg.Wait()
	if readerErr != nil {
		t.Fatal(readerErr)
	}
	if len(seen) != writers*perWriter {
		t.Fatalf("reader saw %d payments, want %d", len(seen), writers*perWriter)
	}
	for h, n := range seen {
		if n != 1 {
			t.Fatalf("payment %s seen %d times", h, n)
		}
	}
}
func TestAuthentication(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	e := newEnv(t, f)
	body := f.Batch

	cases := []struct {
		name string
		hdr  http.Header
		body []byte
	}{
		{"wrong secret", sign(t, otherSecret, nextID(), time.Now(), body), body},
		{"body changed after signing", sign(t, testSecret, nextID(), time.Now(), body), append(slices.Clone(body), ' ')},
		{"old timestamp", sign(t, testSecret, nextID(), time.Now().Add(-6*time.Minute), body), body},
		{"future timestamp", sign(t, testSecret, nextID(), time.Now().Add(6*time.Minute), body), body},
		{"no signature", http.Header{"Content-Type": {"application/json"}}, body},
	}
	for _, s := range []struct{ field, value string }{
		{"subscription_id", "11111111-2222-3333-4444-555555555555"},
		{"network", "testnet"},
		{"stream", "jetton_transfers"},
	} {
		b := strings.Replace(string(body), fmt.Sprintf(`"%s": "%s"`, s.field, map[string]string{
			"subscription_id": testSubscription, "network": "mainnet", "stream": "transactions"}[s.field]),
			fmt.Sprintf(`"%s": "%s"`, s.field, s.value), 1)
		if b == string(body) {
			t.Fatalf("could not replace %s", s.field)
		}
		cases = append(cases, struct {
			name string
			hdr  http.Header
			body []byte
		}{"other " + s.field, sign(t, testSecret, nextID(), time.Now(), []byte(b)), []byte(b)})
	}
	for _, c := range cases {
		if code := e.deliverWith(e.h, c.hdr, c.body); code != http.StatusUnauthorized {
			t.Errorf("%s: %d, want 401", c.name, code)
		}
	}
	if len(e.payments()) != 0 {
		t.Fatal("rejected deliveries changed data")
	}

	// webhook.test is acknowledged without effect.
	test := []byte(`{"type":"webhook.test","timestamp":"2026-11-10T00:00:00Z","data":{"subscription_id":"` +
		testSubscription + `","network":"mainnet","stream":"transactions"}}`)
	if code := e.deliver(test); code != http.StatusNoContent {
		t.Fatalf("webhook.test = %d", code)
	}
	if mc, skipped, _ := e.progress(); mc != testProgress || skipped != nil || len(e.payments()) != 0 {
		t.Fatal("webhook.test changed data")
	}

	// Rotation: the old secret is rejected, the new one accepted.
	rotated := e.handler(otherSecret)
	if code := e.deliverWith(rotated, sign(t, testSecret, nextID(), time.Now(), body), body); code != http.StatusUnauthorized {
		t.Errorf("old secret after rotation = %d", code)
	}
	if code := e.deliverWith(rotated, sign(t, otherSecret, nextID(), time.Now(), body), body); code != http.StatusNoContent {
		t.Errorf("new secret after rotation = %d", code)
	}
	if len(e.payments()) != 4 {
		t.Fatalf("%d payments after the accepted delivery", len(e.payments()))
	}
}

// a failure before the commit gives 5xx and leaves nothing; a retry
// after a commit whose response was lost adds no duplicates; an unavailable
// database gives 5xx.
func TestFailureAtomicity(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	e := newEnv(t, f)
	ctx := context.Background()
	// The fifth event (7646 nanoTON) fails inside the SQL transaction.
	_, err := e.pool.Exec(ctx, `
		create function fail_small() returns trigger language plpgsql as $$
		begin
			if new.amount = 7646 then raise exception 'injected failure'; end if;
			return new;
		end $$;
		create trigger fail_small before insert on payments for each row execute function fail_small();`)
	if err != nil {
		t.Fatal(err)
	}
	if code := e.deliver(f.Batch); code < 500 {
		t.Fatalf("failing batch = %d, want 5xx", code)
	}
	if len(e.payments()) != 0 {
		t.Fatal("partial batch committed")
	}
	for _, w := range e.wallets() {
		if w.LastLT != 0 {
			t.Fatalf("wallet changed by a failed batch: %+v", w)
		}
	}
	if _, err := e.pool.Exec(ctx, "drop trigger fail_small on payments"); err != nil {
		t.Fatal(err)
	}
	mustDeliver(t, e, f.Batch)
	mustDeliver(t, e, f.Batch) // the response to the first one was lost
	checkState(t, e, f)

	e.pool.Close()
	if code := e.deliver(f.Batch); code < 500 {
		t.Fatalf("delivery without a database = %d, want 5xx", code)
	}
}

// unknown address, unparsable event and non-final transactions are
// skipped; the rest of the batch is applied and acknowledged; the earliest
// skipped block is kept in progress.
func TestSkippedEvents(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	events := f.events(t)
	other := loadFixture(t, "deposit_bounce_and_own_transfers").events(t)
	e := newEnv(t, f)

	edit := func(raw json.RawMessage, fn func(ev, tx map[string]any)) json.RawMessage {
		var ev map[string]any
		_ = json.Unmarshal(raw, &ev)
		fn(ev, ev["transaction"].(map[string]any))
		b, _ := json.Marshal(ev)
		return b
	}
	unknown := other[0] // a deposit of another service: mc 96258630
	unparsable := json.RawMessage(`{"id":"tx:mainnet:x","type":"transaction","mc_seqno":101214000,"transaction":{"account":"not an address"}}`)
	pending := edit(synthPayments(t, events[0], 1, 1)[0], func(_, tx map[string]any) { tx["finality"] = "pending" })
	emulated := edit(synthPayments(t, events[0], 2, 1)[0], func(_, tx map[string]any) { tx["emulated"] = true })
	batch := []json.RawMessage{events[0], unknown, events[1], unparsable, pending, emulated}
	batch = append(batch, events[2:]...)

	mustDeliver(t, e, batchOf(t, batch))
	checkState(t, e, f)
	_, skipped, _ := e.progress()
	if skipped == nil || *skipped != 96258630 {
		t.Fatalf("skipped_mc_seqno = %v, want 96258630", skipped)
	}
	logs := e.logs.String()
	for _, want := range []string{`"reason":"unknown_wallet"`, `"reason":"unparsable"`, `"reason":"not_final"`, "not an address"} {
		if !strings.Contains(logs, want) {
			t.Errorf("log lacks %s", want)
		}
	}

	// A later skip with a higher block keeps the earliest one.
	mustDeliver(t, e, batchOf(t, []json.RawMessage{unparsable}))
	if _, skipped, _ = e.progress(); *skipped != 96258630 {
		t.Fatalf("skipped_mc_seqno moved to %d", *skipped)
	}

	// The recorded block is the first block of the batch, whatever the block
	// of the skipped event.
	first := newEnv(t, f)
	const laterBlock = 101300000
	later := json.RawMessage(`{"id":"tx:mainnet:y","type":"transaction","mc_seqno":101300000,"transaction":{"account":"not an address"}}`)
	mustDeliver(t, first, batchOf(t, []json.RawMessage{events[0], later}))
	from := parseEvent(t, events[0]).McSeqno
	if _, skipped, _ := first.progress(); skipped == nil || *skipped != from || from >= laterBlock {
		t.Fatalf("skipped_mc_seqno = %v, want the batch start %d", skipped, from)
	}

	// A signed delivery with an unparsable envelope is acknowledged too.
	fresh := newEnv(t, f)
	if code := fresh.deliver([]byte(`{"type":"events.batch","data":`)); code != http.StatusNoContent {
		t.Fatalf("unparsable envelope = %d", code)
	}
	if _, skipped, _ := fresh.progress(); skipped == nil || *skipped != testProgress {
		t.Fatalf("envelope skip recorded %v, want the progress position", skipped)
	}

}

// progress moves with applied batches, in their SQL transaction.
func TestProgressFollowsBatches(t *testing.T) {
	ctx := context.Background()
	f := loadFixture(t, "deposit_lifecycle")
	events := f.events(t)
	e := newEnv(t, f)
	if _, err := e.pool.Exec(ctx, "update progress set mc_seqno = 0"); err != nil {
		t.Fatal(err)
	}
	lastBatch := func() (at *time.Time) {
		t.Helper()
		if err := e.pool.QueryRow(ctx, "select last_batch_at from progress").Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	if lastBatch() != nil {
		t.Fatal("last_batch_at is set before the first batch")
	}

	mustDeliver(t, e, batchOf(t, events[:2]))
	second := parseEvent(t, events[1]).McSeqno
	if mc, skipped, _ := e.progress(); mc != second || skipped != nil {
		t.Fatalf("progress %d (skipped %v), want the last block of the batch %d", mc, skipped, second)
	}
	first := lastBatch()
	if first == nil || time.Since(*first) > time.Minute {
		t.Fatalf("last_batch_at = %v", first)
	}

	mustDeliver(t, e, batchOf(t, events[2:]))
	last := parseEvent(t, events[len(events)-1]).McSeqno
	if mc, _, _ := e.progress(); mc != last || last <= second {
		t.Fatalf("progress %d, want %d", mc, last)
	}
	// A late retry of an earlier batch does not move progress back, but it
	// is an acknowledged delivery.
	mustDeliver(t, e, batchOf(t, events[:2]))
	if mc, _, _ := e.progress(); mc != last {
		t.Fatalf("a late retry moved progress to %d", mc)
	}
	if again := lastBatch(); !again.After(*first) {
		t.Fatal("last_batch_at did not move with an acknowledged delivery")
	}

	// A batch that fails leaves progress as it was.
	if _, err := e.pool.Exec(ctx, "update progress set mc_seqno = 0"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, "alter table payments add constraint injected check (false) not valid"); err != nil {
		t.Fatal(err)
	}
	extra := synthPayments(t, events[0], 1, 1)
	if code := e.deliver(batchOf(t, extra)); code < 500 {
		t.Fatalf("failing batch = %d", code)
	}
	if mc, _, _ := e.progress(); mc != 0 {
		t.Fatalf("a failed batch moved progress to %d", mc)
	}

	// Without the progress row of the working subscription the position of
	// a batch cannot be kept, so the delivery is not acknowledged.
	if _, err := e.pool.Exec(ctx, "alter table payments drop constraint injected; delete from progress"); err != nil {
		t.Fatal(err)
	}
	if code := e.deliver(batchOf(t, extra)); code < 500 {
		t.Fatalf("delivery without a progress row = %d, want 5xx", code)
	}
	if len(e.payments()) != 4 {
		t.Fatalf("%d payments; the unacknowledged delivery must leave nothing", len(e.payments()))
	}
}

// 500 events within 5 seconds; unknown fields are ignored.
func TestLargeBatchAndUnknownFields(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	e := newEnv(t, f)
	events := synthPayments(t, f.events(t)[0], 0, 500)
	for i := range events {
		var ev map[string]any
		_ = json.Unmarshal(events[i], &ev)
		ev["future_event_field"] = map[string]any{"x": 1}
		ev["transaction"].(map[string]any)["future_tx_field"] = []int{1, 2}
		events[i], _ = json.Marshal(ev)
	}
	var env map[string]any
	_ = json.Unmarshal(batchOf(t, events), &env)
	env["future_envelope_field"] = true
	env["data"].(map[string]any)["future_batch_field"] = "x"
	body, _ := json.Marshal(env)

	start := time.Now()
	mustDeliver(t, e, body)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("500 events took %s", d)
	} else {
		t.Logf("500 events in %s", d)
	}
	if n := len(e.payments()); n != 500 {
		t.Fatalf("%d payments", n)
	}
}

func TestBodyLimit(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	e := newEnv(t, f)
	h := e.handlerWith(testSecret, 1024)
	if code := e.deliverWith(h, sign(t, testSecret, nextID(), time.Now(), f.Batch), f.Batch); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body = %d, want 413", code)
	}
}

// an empty or short signing key is refused at start: anyone could sign a
// delivery with it.
func TestShortSecretRejected(t *testing.T) {
	for _, secret := range []string{
		"whsec_",
		"whsec_" + base64.StdEncoding.EncodeToString(make([]byte, webhook.MinSecretBytes-1)),
		"whsec_not base64!",
		base64.StdEncoding.EncodeToString(make([]byte, 32)),
	} {
		_, err := webhook.New(webhook.Config{Secret: secret}, nil, &ledger.Ledger{},
			webhook.NewMetrics(prometheus.NewRegistry()), slog.New(slog.DiscardHandler))
		if err == nil {
			t.Errorf("secret %q accepted", secret)
		}
	}
}

// gateReader is a request body that blocks until release is closed.
type gateReader struct {
	started chan<- struct{}
	release <-chan struct{}
	once    sync.Once
}

func (g *gateReader) Read([]byte) (int, error) {
	g.once.Do(func() { g.started <- struct{}{} })
	<-g.release
	return 0, io.EOF
}

// readFlag records whether its body was read.
type readFlag struct {
	r    io.Reader
	read bool
}

func (f *readFlag) Read(p []byte) (int, error) {
	f.read = true
	return f.r.Read(p)
}

// at most MaxConcurrent deliveries are processed at once; one more gets 503
// without its body being read, and a slot is free again after a delivery.
func TestConcurrencyLimit(t *testing.T) {
	f := loadFixture(t, "deposit_lifecycle")
	e := newEnv(t, f)
	started, release := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	for range webhook.MaxConcurrent {
		wg.Go(func() {
			req := httptest.NewRequest(http.MethodPost, "/webhook", &gateReader{started: started, release: release})
			e.h.ServeHTTP(httptest.NewRecorder(), req)
		})
		<-started
	}

	body := &readFlag{r: bytes.NewReader(f.Batch)}
	req := httptest.NewRequest(http.MethodPost, "/webhook", body)
	req.Header = sign(t, testSecret, nextID(), time.Now(), f.Batch)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || body.read {
		t.Fatalf("delivery over the limit = %d, body read %v; want 503 without reading", rec.Code, body.read)
	}

	close(release)
	wg.Wait()
	mustDeliver(t, e, f.Batch)
	if len(e.payments()) != 4 {
		t.Fatalf("%d payments after the slots were freed", len(e.payments()))
	}
}

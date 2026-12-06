package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/toncenter/payment-processor/internal/app"
	"github.com/toncenter/payment-processor/internal/status"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/worker"
)

var ctx = context.Background()

func (e *env) deposits() (n int) {
	e.t.Helper()
	if err := e.pool.QueryRow(ctx, "select count(*) from wallets where role = 'deposit'").Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

//	and the API rules of step 3: one address per user under concurrent
//
// requests, no address before a successful PATCH, the same address on retry.
func TestIssueAddress(t *testing.T) {
	e := newEnv(t).start()

	const parallel = 50
	got := make([]tonaddr.Address, parallel)
	var wg sync.WaitGroup
	for i := range parallel {
		wg.Go(func() { got[i] = e.mustIssue("user-1") })
	}
	wg.Wait()
	for _, a := range got {
		if a != got[0] {
			t.Fatalf("concurrent requests returned %s and %s", got[0], a)
		}
	}
	if e.deposits() != 1 || !e.subs.Has(subA, got[0]) {
		t.Fatalf("%d deposits, in subscription = %v", e.deposits(), e.subs.Has(subA, got[0]))
	}
	if want, _ := e.w.Deposit(1); got[0] != want {
		t.Fatalf("the first address is not subwallet_id 1 of the seed")
	}
	if again := e.mustIssue("user-1"); again != got[0] {
		t.Fatal("a repeated request returned another address")
	}

	// A failed PATCH: 503 with Retry-After, the address is not returned and
	// is not in the subscription; the retry returns that same address.
	e.subs.FailNextPatches(1)
	code, hdr, _ := e.private(http.MethodPost, "/v1/deposit-addresses", consumerToken, map[string]string{"user_id": "user-2", "asset": "TON"})
	if code != http.StatusServiceUnavailable || hdr.Get("Retry-After") == "" {
		t.Fatalf("failed PATCH = %d, Retry-After %q", code, hdr.Get("Retry-After"))
	}
	second, _ := e.w.Deposit(2)
	if e.subs.Has(subA, second) {
		t.Fatal("the address is in the subscription after a failed PATCH")
	}
	if a := e.mustIssue("user-2"); a != second || !e.subs.Has(subA, second) {
		t.Fatalf("retry returned %s, want %s in the subscription", a, second)
	}

	// A crash between the PATCH and the record of it: no second address.
	if _, err := e.pool.Exec(ctx, "update wallets set subscribed_to = null where user_id = 'user-2'"); err != nil {
		t.Fatal(err)
	}
	if a := e.mustIssue("user-2"); a != second || e.deposits() != 2 {
		t.Fatalf("after a lost record: %s, %d deposits", a, e.deposits())
	}

	// 401 without the token or with a wrong one; 400 for a bad request.
	body := map[string]any{"user_id": "user-3", "asset": "TON"}
	for _, token := range []string{"", "wrong-token-0123456789abcdef01234567"} {
		if code, _, _ := e.private(http.MethodPost, "/v1/deposit-addresses", token, body); code != http.StatusUnauthorized {
			t.Errorf("token %q = %d, want 401", token, code)
		}
	}
	for name, bad := range map[string]any{
		"unsupported asset": map[string]any{"user_id": "user-3", "asset": "USDT"},
		"no asset":          map[string]any{"user_id": "user-3"},
		"empty user":        map[string]any{"user_id": "", "asset": "TON"},
		"numeric user":      map[string]any{"user_id": 3, "asset": "TON"},
		"user with NUL":     map[string]any{"user_id": "a\x00b", "asset": "TON"},
		"user with newline": map[string]any{"user_id": "a\nb", "asset": "TON"},
		"user too long":     map[string]any{"user_id": strings.Repeat("u", 257), "asset": "TON"},
		"not an object":     []string{"x"},
	} {
		if code, _, _ := e.private(http.MethodPost, "/v1/deposit-addresses", consumerToken, bad); code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", name, code)
		}
	}
	if e.deposits() != 2 {
		t.Fatalf("rejected requests created addresses: %d", e.deposits())
	}
}

// an exhausted address quota gives 503, a reason in the status and a
// metric for the alert.
func TestAddressQuota(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	e.mustIssue("user-1")
	e.subs.SetQuota(len(e.subs.Addresses(subA)))

	if code, _ := e.issue("user-2"); code != http.StatusServiceUnavailable {
		t.Fatalf("over quota = %d, want 503", code)
	}
	e.tick()
	if !e.status().Addresses.QuotaExceeded || e.metric("address_quota_exceeded") != 1 {
		t.Fatal("the exhausted quota is not in the status and metrics")
	}
	if !strings.Contains(e.logs.String(), "address quota") {
		t.Error("the exhausted quota is not logged")
	}

	e.subs.SetQuota(0)
	want, _ := e.w.Deposit(2)
	if a := e.mustIssue("user-2"); a != want {
		t.Fatalf("after the quota was raised: %s, want the same address %s", a, want)
	}
	e.tick()
	if e.status().Addresses.QuotaExceeded || e.metric("address_quota_exceeded") != 0 {
		t.Fatal("the quota flag was not cleared")
	}
}

// a subscription with more addresses than the database blocks
// issuance; the webhook receiver keeps working.
func TestIssuanceBlockedBySubscriptionAhead(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.mustIssue("user-1")
	lost, _ := e.w.Deposit(2)
	e.subs.AddAddress(subA, lost)
	e.tick()

	code, hdr, _ := e.private(http.MethodPost, "/v1/deposit-addresses", consumerToken, map[string]string{"user_id": "user-2", "asset": "TON"})
	if code != http.StatusServiceUnavailable || hdr.Get("Retry-After") == "" {
		t.Fatalf("issuance = %d, want 503 with Retry-After", code)
	}
	if !e.status().Addresses.IssuanceBlocked || e.metric("issuance_blocked") != 1 {
		t.Fatal("the block is not in the status and metrics")
	}
	// A known user still gets their address: nothing new is assigned.
	if again := e.mustIssue("user-1"); again != dep || e.deposits() != 1 {
		t.Fatalf("a known user got %s, %d deposits", again, e.deposits())
	}
	e.mustDeliver(e.chain.payment(dep, 500))
	if len(e.feed()) != 1 {
		t.Fatal("the webhook receiver does not work while issuance is blocked")
	}
}

func TestWorkerMetricsKeepLastSuccessOnFailure(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	updated := e.metric("status_updated_timestamp_seconds")
	if updated == 0 || e.metric("sending_enabled") != 1 {
		t.Fatal("initial worker status was not observed")
	}
	e.clock.Advance(10 * time.Second)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	e.app.Worker.Tick(cancelled)
	if e.metric("status_updated_timestamp_seconds") != updated || e.metric("status_errors_total") == 0 {
		t.Fatal("a failed report must not refresh the last successful status timestamp")
	}
	e.tick()
	if e.metric("status_updated_timestamp_seconds") <= updated {
		t.Fatal("worker recovery was not observed")
	}
	e.cfg.SendingEnabled = false
	e.start()
	e.tick()
	if e.metric("sending_enabled") != 0 {
		t.Fatal("sending disabled must be visible even when sending is not blocked")
	}
}

// the reasons of is_synced=false; silence keeps it true.
func TestSyncedReasons(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	if r := e.status(); !r.IsSynced || len(r.Reasons) != 0 {
		t.Fatalf("healthy subscription: %+v", r.Reasons)
	}

	for _, c := range []struct {
		edit   func(*testsub.Subscription)
		reason string
	}{
		{func(s *testsub.Subscription) { s.Status, s.StatusReason = "paused", "endpoint_failing" }, status.ReasonPaused},
		{func(s *testsub.Subscription) { s.Status, s.StatusReason = "expired", "history_unavailable" }, status.ReasonExpired},
		{func(s *testsub.Subscription) { s.Status, s.StatusReason, s.Suspended = "active", "", true }, status.ReasonSuspended},
	} {
		e.subs.Edit(subA, c.edit)
		e.tick()
		r := e.status()
		if r.IsSynced || !has(r.Reasons, c.reason) || !has(r.Sending.Deferred, c.reason) {
			t.Fatalf("want %s: synced=%v reasons=%v deferred=%v", c.reason, r.IsSynced, r.Reasons, r.Sending.Deferred)
		}
		if e.metric("synced") != 0 || e.metric(`not_synced{reason="`+c.reason+`"}`) != 1 {
			t.Fatalf("%s is not in the metrics", c.reason)
		}
	}
	if r := e.status(); r.Subscription == nil || r.Subscription.Status != "active" || !r.Subscription.Suspended {
		t.Fatalf("subscription state in the report: %+v", r.Subscription)
	}
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.Suspended = false })
	e.tick()
	if r := e.status(); !r.IsSynced || e.metric("synced") != 1 || e.metric(`not_synced{reason="`+status.ReasonSuspended+`"}`) != 0 {
		t.Fatalf("after the subscription recovered: %v", r.Reasons)
	}

	// fresh answers with a head that does not move.
	for range 8 {
		e.clock.Advance(10 * time.Second)
		e.app.Worker.Tick(ctx)
	}
	if r := e.status(); r.IsSynced || !has(r.Reasons, status.ReasonHeadStalled) || !has(r.Sending.Deferred, status.ReasonHeadStalled) {
		t.Fatalf("stalled head: %v", r.Reasons)
	}
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.Head = nil })
	e.app.Worker.Tick(ctx)
	if r := e.status(); !has(r.Reasons, status.ReasonHeadStalled) {
		t.Fatalf("null head: %v", r.Reasons)
	}

	// no transactions for longer than the lag threshold. Head moves
	// and the subscription saves its empty progress; is_synced stays true.
	// progress of the database follows applied batches, so it stays.
	before := e.progress()
	for range 60 {
		e.clock.Advance(10 * time.Second)
		e.tick()
		if r := e.status(); !r.IsSynced {
			t.Fatalf("silence: %v", r.Reasons)
		}
	}
	if after := e.progress(); after.McSeqno != before.McSeqno || e.chain.mc <= before.McSeqno+50 {
		t.Fatalf("progress moved without a batch: %+v -> %+v", before, after)
	}

	// The answers themselves stop: the data is stale.
	e.clock.Advance(31 * time.Second)
	if r := e.status(); r.IsSynced || !has(r.Reasons, status.ReasonPollStale) {
		t.Fatalf("stale poll: %v", r.Reasons)
	}
}

// a restart after a downtime needs nothing; a database restored
// from a backup is not started on the previous subscription; a subscription
// that starts after the recovery position is refused.
func TestRestartRestoreAndLateSubscription(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.mustIssue("user-1")
	e.mustDeliver(e.chain.payment(dep, 10))
	saved := e.progress()
	if saved.McSeqno != e.chain.mc || saved.LastBatchAt == nil {
		t.Fatalf("progress after a batch: %+v, network at %d", saved, e.chain.mc)
	}

	// A downtime of any length: nothing was delivered meanwhile, the
	// subscription only saved its empty progress. No operator action.
	e.clock.Advance(3 * time.Hour)
	e.chain.mc += 5000
	e.follow()
	e.start()
	e.tick()
	if p := e.progress(); p.McSeqno != saved.McSeqno || !e.status().IsSynced {
		t.Fatalf("after a downtime: progress %+v, reasons %v", p, e.status().Reasons)
	}

	// the subscription has acknowledged a batch this database does
	// not have, so the database was restored from a backup. The service
	// does not start and names the recovery position.
	var cfgErr *worker.ConfigError
	lostBatch := time.Now().Add(5 * time.Minute)
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.LastSuccess = &lostBatch })
	err := e.tryStart()
	if !errors.As(err, &cfgErr) || !strings.Contains(err.Error(), fmt.Sprintf("start_mc_seqno %d", saved.McSeqno)) {
		t.Fatalf("start on a restored database: %v, want a configuration error naming block %d", err, saved.McSeqno)
	}
	if p := e.progress(); p.McSeqno != saved.McSeqno || !p.LastBatchAt.Equal(*saved.LastBatchAt) {
		t.Fatalf("a refused start changed progress: %+v", p)
	}
	// The clocks of two servers and a retried acknowledgement stay within
	// the tolerance.
	near := time.Now().Add(20 * time.Second)
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.LastSuccess = &near })
	e.start()

	// a new subscription that starts later than the recovery position.
	e.subs.Create(subB, saved.McSeqno+1)
	e.cfg.SubscriptionID = subB
	if err := e.tryStart(); !errors.As(err, &cfgErr) {
		t.Fatalf("start with a late subscription: %v, want a configuration error", err)
	}
	if p := e.progress(); p.SubscriptionID != subA || p.McSeqno != saved.McSeqno {
		t.Fatalf("a refused subscription changed progress: %+v", p)
	}

	// A new subscription from the recovery position is accepted, whatever
	// the previous one has delivered, and resets the skipped block.
	if _, err := e.pool.Exec(ctx, "update progress set skipped_mc_seqno = mc_seqno - 10"); err != nil {
		t.Fatal(err)
	}
	rec, err := status.LoadRecoveryPosition(ctx, e.pool)
	if err != nil || *rec != saved.McSeqno-10 {
		t.Fatalf("recovery position %v, %v", rec, err)
	}
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.LastSuccess = &lostBatch })
	e.subs.Edit(subB, func(s *testsub.Subscription) { s.Start, s.Position = *rec, *rec-1 })
	e.start()
	if p := e.progress(); p.SubscriptionID != subB || p.SkippedMcSeqno != nil || p.McSeqno != *rec-1 || p.LastBatchAt != nil {
		t.Fatalf("progress after a new subscription: %+v, recovery %d", p, *rec)
	}
}

// fund issues an address and delivers a payment to it.
func (e *env) fund(user string, amount uint64) tonaddr.Address {
	e.t.Helper()
	dep := e.mustIssue(user)
	e.mustDeliver(e.chain.payment(dep, amount))
	return dep
}

// one message in flight per deposit, growing
// pauses, a reset by the deletion transaction.
func TestSweep(t *testing.T) {
	e := newEnv(t).start()
	e.tick()

	// A payment below the threshold is not swept.
	small := e.fund("small", 99)
	e.tick()
	if to(e.v3.sent(), small) != 0 {
		t.Fatal("a deposit below sweep_min_balance was swept")
	}

	// the API times out, but the message is executed.
	dep := e.fund("user-1", 500)
	e.v3.setFail(true)
	sentAt := e.clock.Now()
	e.tick()
	e.v3.setFail(false)
	msgs := e.v3.sent()
	if to(msgs, dep) != 1 {
		t.Fatalf("%d sweep messages, want 1", to(msgs, dep))
	}
	m := msgs[len(msgs)-1]
	if !m.stateInit || m.seqno != 0 || m.validUntil != sentAt.Add(worker.MessageLifetime).Unix() {
		t.Fatalf("sweep message %+v, want state_init, seqno 0, valid_until %d", m, sentAt.Add(worker.MessageLifetime).Unix())
	}
	w := e.wallet(dep)
	if w.attempts != 1 || w.sendUntil == nil || w.sendUntil.Unix() != m.validUntil+60 {
		t.Fatalf("wallet %+v, want send_until = valid_until + 60 s", w)
	}
	for range 6 {
		e.clock.Advance(15 * time.Second)
		e.tick()
	}
	if to(e.v3.sent(), dep) != 1 {
		t.Fatal("a second message was signed before send_until")
	}
	e.mustDeliver(e.chain.sweep(dep, e.hot, 500))
	if w := e.wallet(dep); w.attempts != 0 || w.deletedLT == 0 {
		t.Fatalf("after the deletion transaction: %+v", w)
	}
	e.clock.Advance(10 * time.Minute)
	e.tick()
	if to(e.v3.sent(), dep) != 1 {
		t.Fatal("the deposit was swept again after its deletion arrived")
	}

	// the deposit is paid again, below the threshold, and the old
	// sweep message is replayed by someone else: a sweep the service did
	// not send. No anomaly, the counter is reset, nothing is left to sweep.
	e.mustDeliver(e.chain.payment(dep, 50))
	if _, err := e.pool.Exec(ctx, "update wallets set send_attempts = 2 where address = $1", dep.Bytes()); err != nil {
		t.Fatal(err)
	}
	e.mustDeliver(e.chain.sweep(dep, e.hot, 50))
	if w := e.wallet(dep); w.attempts != 0 || w.deletedLT != w.lastLT {
		t.Fatalf("after a replayed sweep: %+v", w)
	}
	if strings.Contains(e.logs.String(), `"msg":"anomaly"`) {
		t.Fatalf("a replayed sweep is logged as an anomaly:\n%s", e.logs.String())
	}
	if len(e.feed()) != 3 {
		t.Fatalf("%d payments in the feed, want 3", len(e.feed()))
	}

	// the message is never executed. After each send_until
	// there is exactly one new attempt, and the pauses grow.
	stuck := e.fund("user-2", 700)
	wantPause := []time.Duration{0, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute}
	for attempt, pause := range wantPause {
		at := e.clock.Now()
		e.tick()
		if n := to(e.v3.sent(), stuck); n != attempt+1 {
			t.Fatalf("attempt %d: %d messages", attempt+1, n)
		}
		w := e.wallet(stuck)
		window := w.sendUntil.Sub(at.Truncate(time.Second))
		if w.attempts != attempt+1 || window != 2*time.Minute+pause {
			t.Fatalf("attempt %d: counter %d, window %s, want %s", attempt+1, w.attempts, window, 2*time.Minute+pause)
		}
		failing := e.status().SendFailing
		if alert := attempt+1 >= 3; (failing.Count == 1) != alert || (e.metric("send_failing_wallets") == 1) != alert {
			t.Fatalf("attempt %d: failing wallets %d, metric %v", attempt+1, failing.Count, e.metric("send_failing_wallets"))
		}
		// Nothing more until send_until.
		e.clock.Advance(window - 5*time.Second)
		e.tick()
		if n := to(e.v3.sent(), stuck); n != attempt+1 {
			t.Fatalf("attempt %d: a message before send_until", attempt+1)
		}
		e.clock.Advance(10 * time.Second)
	}
	if f := e.status().SendFailing; len(f.Wallets) != 1 || f.Wallets[0].Address != stuck.Raw() || f.Wallets[0].Attempts != len(wantPause) {
		t.Fatalf("failing wallets in the status: %+v", f)
	}
	// Receiving goes on meanwhile.
	other := e.fund("user-3", 800)
	e.tick()
	if to(e.v3.sent(), other) != 1 {
		t.Fatal("another deposit is not swept while one keeps failing")
	}
}

// withdrawals of hot to cold.
func TestHotWithdrawal(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	withdrawals := func() []message {
		var out []message
		for _, m := range e.v3.sent() {
			if m.dst == e.hot {
				out = append(out, m)
			}
		}
		return out
	}

	// At the maximum, and with a surplus below cold_min_amount: nothing.
	e.v3.setHot("uninit", 50_000, nil)
	e.clock.Advance(61 * time.Second)
	e.tick()
	if len(withdrawals()) != 0 {
		t.Fatal("a withdrawal at hot_wallet_max_balance")
	}

	// an undeployed hot above the maximum is deployed by its first
	// withdrawal.
	e.v3.setHot("uninit", 80_000, nil)
	e.clock.Advance(61 * time.Second)
	e.tick()
	ws := withdrawals()
	if len(ws) != 1 || !ws[0].stateInit || ws[0].seqno != 0 || ws[0].amount != 75_000 {
		t.Fatalf("first withdrawal %+v, want state_init, seqno 0, amount 75000", ws)
	}
	if e.metric("hot_wallet_balance_nano") != 80_000 || e.metric("hot_wallet_below_min") != 0 {
		t.Fatal("hot balance metrics")
	}

	// repeated passes within the window send nothing more.
	for range 5 {
		e.clock.Advance(20 * time.Second)
		e.tick()
	}
	if len(withdrawals()) != 1 {
		t.Fatalf("%d withdrawals within one send_until window", len(withdrawals()))
	}

	// several successful withdrawals in a row. Each transaction
	// resets the counter, the pauses do not grow, there is no alert.
	seqno := uint32(0)
	for round := range 4 {
		e.mustDeliver(e.chain.withdrawal(e.hot, 75_000))
		seqno++
		if w := e.wallet(e.hot); w.attempts != 0 {
			t.Fatalf("round %d: counter %d after an executed withdrawal", round, w.attempts)
		}
		e.v3.setHot("active", 60_000, u32(seqno))
		e.clock.Advance(121 * time.Second)
		at := e.clock.Now()
		e.tick()
		ws := withdrawals()
		last := ws[len(ws)-1]
		if len(ws) != round+2 || last.stateInit || last.seqno != seqno || last.amount != 55_000 {
			t.Fatalf("round %d: withdrawals %+v", round, ws)
		}
		if window := e.wallet(e.hot).sendUntil.Sub(at.Truncate(time.Second)); window != 2*time.Minute {
			t.Fatalf("round %d: window %s, the pause grew", round, window)
		}
		if e.status().SendFailing.Count != 0 {
			t.Fatalf("round %d: alert on successful withdrawals", round)
		}
	}

	// a manual transfer from hot while a withdrawal is in flight
	// takes its seqno. No second withdrawal in the window; the anomaly is
	// logged; after send_until the decision is taken from the fresh state.
	before := len(withdrawals())
	e.mustDeliver(e.chain.tx(e.hot, externalIn(e.hot), []map[string]any{internalMsg(e.hot, stranger, 1_000)}, "active"))
	if !strings.Contains(e.logs.String(), `"msg":"anomaly"`) {
		t.Fatal("a manual transfer from hot is not logged as an anomaly")
	}
	e.v3.setHot("active", 59_000, u32(seqno+1))
	for range 5 {
		e.clock.Advance(20 * time.Second)
		e.tick()
	}
	if len(withdrawals()) != before {
		t.Fatal("a second withdrawal while one was in flight")
	}
	e.clock.Advance(2 * time.Minute)
	e.tick()
	ws = withdrawals()
	if len(ws) != before+1 || ws[len(ws)-1].seqno != seqno+1 || ws[len(ws)-1].amount != 54_000 {
		t.Fatalf("after send_until: %+v, want one withdrawal of 54000 with seqno %d", ws[before:], seqno+1)
	}

	// Below the minimum: only the alert metric.
	e.v3.setHot("active", 500, u32(seqno+2))
	e.clock.Advance(61 * time.Second)
	e.tick()
	if e.metric("hot_wallet_below_min") != 1 {
		t.Fatal("hot below the minimum is not in the metrics")
	}
}

//	and sending is deferred while the subscription lags and never
//
// happens with the flag off.
func TestSendingDeferredAndDisabled(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.fund("user-1", 500)
	e.v3.setHot("active", 90_000, u32(4))

	// The subscription falls behind by more than the threshold.
	e.subs.Edit(subA, func(s *testsub.Subscription) { h := s.Position + 301; s.Head = &h })
	for range 4 {
		e.clock.Advance(61 * time.Second)
		e.subs.Edit(subA, func(s *testsub.Subscription) { h := *s.Head + 1; s.Head = &h })
		e.app.Worker.Tick(ctx)
	}
	if n := len(e.v3.sent()); n != 0 {
		t.Fatalf("%d messages while the subscription lags", n)
	}
	if r := e.status(); r.IsSynced || !has(r.Sending.Deferred, status.ReasonLagging) || e.metric("subscription_lag_blocks") < 301 {
		t.Fatalf("lagging: %v", r.Reasons)
	}
	// It catches up: one sweep and one withdrawal, nothing extra.
	e.chain.mc += 400
	e.clock.Advance(61 * time.Second)
	e.tick()
	e.tick()
	if msgs := e.v3.sent(); len(msgs) != 2 || to(msgs, dep) != 1 || to(msgs, e.hot) != 1 {
		t.Fatalf("after catching up: %+v", msgs)
	}

	// the same situation with sending switched off.
	off := newEnv(t)
	off.cfg.SendingEnabled = false
	off.start()
	off.tick()
	off.fund("user-1", 500)
	off.v3.setHot("active", 90_000, u32(4))
	for range 5 {
		off.clock.Advance(61 * time.Second)
		off.tick()
	}
	if n := len(off.v3.sent()); n != 0 {
		t.Fatalf("%d messages with sending disabled", n)
	}
	if r := off.status(); r.Sending.Enabled || !r.IsSynced || len(off.feed()) != 1 {
		t.Fatalf("with sending disabled: %+v", r.Sending)
	}
	if off.metric("hot_wallet_balance_nano") != 90_000 {
		t.Fatal("hot balance is not observed with sending disabled")
	}
}

// two instances on one database.
func TestTwoInstances(t *testing.T) {
	e := newEnv(t).start()
	first := e.app
	second, err := e.instance()
	if err != nil {
		t.Fatal(err)
	}
	e.tick()
	dep := e.mustIssue("user-1")
	e.v3.setHot("active", 90_000, u32(4))

	// The same batch reaches both instances at once.
	pay := e.chain.payment(dep, 500)
	var wg sync.WaitGroup
	for _, a := range []*app.App{first, second, first, second} {
		wg.Go(func() {
			if code := e.deliverTo(a, pay); code != http.StatusNoContent {
				t.Errorf("delivery = %d", code)
			}
		})
	}
	wg.Wait()
	e.follow()
	if n := len(e.feed()); n != 1 {
		t.Fatalf("%d payments from two instances, want 1", n)
	}

	// Both workers run through the same window.
	e.clock.Advance(61 * time.Second)
	e.chain.mc++
	e.follow()
	for range 5 {
		for _, a := range []*app.App{first, second} {
			wg.Go(func() { a.Worker.Tick(ctx) })
		}
		wg.Wait()
		e.clock.Advance(10 * time.Second)
		e.chain.mc++
		e.follow()
	}
	if msgs := e.v3.sent(); to(msgs, dep) != 1 || to(msgs, e.hot) != 1 {
		t.Fatalf("two instances signed %d sweeps and %d withdrawals in one window", to(msgs, dep), to(msgs, e.hot))
	}
}

// a failed start-up check blocks sending and new addresses, not receiving
// or the addresses already issued.
func TestStartupChecksBlockSending(t *testing.T) {
	// A stored address that does not follow from the seed.
	e := newEnv(t).start()
	e.tick()
	dep := e.fund("user-1", 500)
	if _, err := e.pool.Exec(ctx, "update wallets set subwallet_id = 777 where address = $1", dep.Bytes()); err != nil {
		t.Fatal(err)
	}
	e.start()
	e.clock.Advance(61 * time.Second)
	e.tick()
	if r := e.status(); !strings.Contains(r.Sending.Blocked, "subwallet_id 777") || e.metric("sending_blocked") != 1 {
		t.Fatalf("sending is not blocked: %+v", r.Sending)
	}
	// An address derived now may not be the deployment's.
	if code, _ := e.issue("user-2"); code != http.StatusServiceUnavailable {
		t.Fatalf("a new address with a failed start-up check = %d, want 503", code)
	}
	if r := e.status(); !r.Addresses.IssuanceBlocked || e.metric("issuance_blocked") != 1 {
		t.Fatalf("issuance is not reported as blocked: %+v", r.Addresses)
	}
	if got := e.mustIssue("user-1"); got != dep {
		t.Fatalf("the issued address of user-1 changed: %s, want %s", got.Raw(), dep.Raw())
	}
	e.mustDeliver(e.chain.payment(dep, 600))
	e.tick()
	if len(e.v3.sent()) != 0 || len(e.feed()) != 2 {
		t.Fatalf("%d messages, %d payments; want no messages and both payments", len(e.v3.sent()), len(e.feed()))
	}

	// A subscription of another network.
	n := newEnv(t)
	n.subs.Edit(subA, func(s *testsub.Subscription) { s.Network = "testnet" })
	n.start()
	n.tick()
	if r := n.status(); !strings.Contains(r.Sending.Blocked, "testnet") {
		t.Fatalf("a subscription of another network does not block sending: %+v", r.Sending)
	}
	if code, _ := n.issue("user-1"); code != http.StatusServiceUnavailable {
		t.Fatalf("a new address with a subscription of another network = %d, want 503", code)
	}
}

// switchTo makes a new subscription the working one, as  steps 2–4
// do: created at the recovery position, the service restarted, all addresses
// added, then resumed.
func (e *env) switchTo(id string) {
	e.t.Helper()
	rec, err := status.LoadRecoveryPosition(ctx, e.pool)
	if err != nil || rec == nil {
		e.t.Fatalf("recovery position: %v %v", rec, err)
	}
	e.subs.Create(id, *rec)
	e.cfg.SubscriptionID = id
	e.start()
	e.app.Worker.Tick(ctx)
	if r := e.status(); r.Addresses.NotInSubscription != 0 || r.Progress.SubscriptionID != id {
		e.t.Fatalf("after the switch: %d addresses not in the subscription, progress of %s", r.Addresses.NotInSubscription, r.Progress.SubscriptionID)
	}
	e.subs.Edit(id, func(s *testsub.Subscription) { s.Status, s.StatusReason = "active", "" })
}

// a transaction lost in delivery breaks the chain and alerts; a new
// working subscription from the recovery position delivers it; the payment
// is recorded once and the chain converges.
func TestChainGapRecovery(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.mustIssue("user-1")
	p1, p2, p3 := e.chain.payment(dep, 10), e.chain.payment(dep, 20), e.chain.payment(dep, 30)
	e.mustDeliver(p1)
	e.tick()
	verified := e.progress().McSeqno
	e.mustDeliver(p3) // p2 is lost
	e.tick()

	r := e.status()
	if r.IsSynced || !has(r.Reasons, status.ReasonChainBroken) || r.BrokenChains.Count != 1 || r.BrokenChains.Addresses[0] != dep.Raw() {
		t.Fatalf("broken chain in the status: %v %+v", r.Reasons, r.BrokenChains)
	}
	if e.metric("broken_chains") != 1 || !strings.Contains(e.logs.String(), "transaction chain broken") {
		t.Fatal("the broken chain is not in the metrics and the log")
	}
	if *r.RecoveryMcSeqno > verified || *r.RecoveryMcSeqno >= r.Progress.McSeqno {
		t.Fatalf("recovery position %d, want at or before the verified block %d", *r.RecoveryMcSeqno, verified)
	}
	if len(e.feed()) != 2 {
		t.Fatalf("%d payments before the repair", len(e.feed()))
	}

	e.switchTo(subB)
	e.mustDeliver(p1, p2, p3)
	e.tick()
	feed := e.feed()
	if len(feed) != 3 || feed[2].Amount != "20" {
		t.Fatalf("feed after the repair: %+v", feed)
	}
	if r := e.status(); !r.IsSynced || r.BrokenChains.Count != 0 {
		t.Fatalf("after the repair: %v", r.Reasons)
	}
}

//	(reading again): after the cause of a skip is fixed, a new working
//
// subscription records the skipped payment and the skipped block is reset.
func TestSkippedEventIsReadAgain(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.mustIssue("user-1")
	first, final := e.chain.payment(dep, 10), e.chain.payment(dep, 300)
	var ev map[string]any
	if err := json.Unmarshal(final, &ev); err != nil {
		t.Fatal(err)
	}
	ev["transaction"].(map[string]any)["finality"] = "pending"
	pending, _ := json.Marshal(ev)
	e.mustDeliver(first, pending)
	e.tick()

	r := e.status()
	if r.IsSynced || !has(r.Reasons, status.ReasonSkipped) || r.Progress.SkippedMcSeqno == nil ||
		*r.RecoveryMcSeqno != *r.Progress.SkippedMcSeqno || *r.RecoveryMcSeqno >= r.Progress.McSeqno {
		t.Fatalf("after a skip: %v, progress %+v, recovery %v", r.Reasons, r.Progress, r.RecoveryMcSeqno)
	}
	if len(e.feed()) != 1 {
		t.Fatalf("%d payments after a skip", len(e.feed()))
	}

	e.switchTo(subB)
	if e.progress().SkippedMcSeqno != nil {
		t.Fatal("the skipped block was not reset by the new subscription")
	}
	e.mustDeliver(first, final)
	e.tick()
	if feed := e.feed(); len(feed) != 2 || feed[1].Amount != "300" {
		t.Fatalf("feed after reading again: %+v", feed)
	}
	if r := e.status(); !r.IsSynced {
		t.Fatalf("after reading again: %v", r.Reasons)
	}
}

// a database restored from a backup. Everything the
// restored database does not have is simply never applied to it here, while
// the subscription has moved on: the same state a restore leaves.
func TestDatabaseRestore(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	depA := e.mustIssue("user-a")
	e.mustDeliver(e.chain.payment(depA, 40))
	e.tick()
	backup := e.progress()
	if len(e.feed()) != 1 {
		t.Fatal("setup")
	}

	// After the backup: a payment to a known address, an address issued to
	// a user and a payment to it. The previous subscription delivered them
	// to the database that was lost.
	lost, _ := e.w.Deposit(2)
	e.subs.AddAddress(subA, lost)
	pA, pLost := e.chain.payment(depA, 55), e.chain.payment(lost, 170)
	e.chain.mc += 2000
	e.follow()
	delivered := time.Now().Add(30 * time.Minute)
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.LastSuccess = &delivered })
	e.clock.Advance(30 * time.Minute)

	// the service does not start on the previous subscription.
	var cfgErr *worker.ConfigError
	if err := e.tryStart(); !errors.As(err, &cfgErr) {
		t.Fatalf("start on a restored database: %v, want a configuration error", err)
	}
	if p := e.progress(); p.McSeqno != backup.McSeqno {
		t.Fatalf("progress %+v, want the backup position %d", p, backup.McSeqno)
	}

	//  step 1, with the service stopped: recover-addresses, then
	// status gives the recovery position and max_seq for the consumer.
	if n, err := app.RecoverAddresses(ctx, e.cfg, e.pool, subA); err != nil || n != 1 {
		t.Fatalf("recover-addresses = %d, %v", n, err)
	}
	if w := e.wallet(lost); w.userID != nil {
		t.Fatalf("the recovered address has user_id %q", *w.userID)
	}
	var out bytes.Buffer
	var r status.Report
	if err := app.Status(ctx, e.cfg, e.pool, &out); err != nil || json.Unmarshal(out.Bytes(), &r) != nil {
		t.Fatalf("status: %v: %s", err, out.String())
	}
	if *r.RecoveryMcSeqno != backup.McSeqno || r.MaxSeq != 1 {
		t.Fatalf("recovery %d, max_seq %d; want %d and 1", *r.RecoveryMcSeqno, r.MaxSeq, backup.McSeqno)
	}

	// Steps 2–4: a new working subscription from the recovery position
	// delivers the history again.
	e.switchTo(subB)
	next := e.mustIssue("user-b")
	if want, _ := e.w.Deposit(3); next != want {
		t.Fatal("subwallet_id of a recovered address was assigned again")
	}
	e.mustDeliver(pA, pLost)
	e.tick()

	feed := e.feed()
	if len(feed) != 3 {
		t.Fatalf("%d payments after the restore, want 3: %+v", len(feed), feed)
	}
	// the payments read again get a seq above any cursor the
	// consumer may hold, so the consumer keeps its cursor.
	if p := feed[1]; p.Amount != "55" || p.UserID != "user-a" || p.Seq <= r.MaxSeq+worker.FeedSeqGap {
		t.Fatalf("returned payment to a known address: %+v", p)
	}
	if p := feed[2]; p.Amount != "170" || p.UserID != "" || p.DepositAddress != lost.Friendly(tonaddr.Flags{}) || p.Seq <= feed[1].Seq {
		t.Fatalf("returned payment to a recovered address: %+v", p)
	}
	// The consumer had read far beyond max_seq of the restored database
	// before the failure. With that cursor untouched it still gets every
	// returned payment.
	const consumerCursor = 5000
	code, _, body := e.private(http.MethodGet, fmt.Sprintf("/v1/payments?after=%d", consumerCursor), consumerToken, nil)
	if code != http.StatusOK || strings.Count(string(body), `"seq"`) != 2 {
		t.Fatalf("feed after the consumer cursor = %d %s", code, body)
	}
	// The payment to the recovered address is swept as usual.
	if msgs := e.v3.sent(); to(msgs, lost) != 1 || to(msgs, depA) != 0 {
		t.Fatalf("sweeps after the restore: %+v", msgs)
	}
	if r := e.status(); !r.IsSynced {
		t.Fatalf("after the restore: %v", r.Reasons)
	}
}

// the status subcommand prints the report with the recovery position
// and max_seq, also when the subscriptions API does not answer.
func TestStatusSubcommand(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	e.fund("user-1", 50)
	e.tick()

	var out bytes.Buffer
	if err := app.Status(ctx, e.cfg, e.pool, &out); err != nil {
		t.Fatal(err)
	}
	var r status.Report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	if !r.IsSynced || r.RecoveryMcSeqno == nil || *r.RecoveryMcSeqno != e.progress().McSeqno || r.MaxSeq != 1 ||
		r.Subscription == nil || r.Subscription.Status != "active" || r.Addresses.Total != 2 {
		t.Fatalf("status subcommand: %s", out.String())
	}

	cfg := *e.cfg
	cfg.WebhooksAPIURL, _ = url.Parse("http://127.0.0.1:1/api/webhooks/v1")
	out.Reset()
	err := app.Status(ctx, &cfg, e.pool, &out)
	if err == nil {
		t.Fatal("no error although the subscription was not read")
	}
	if json.Unmarshal(out.Bytes(), &r) != nil || r.MaxSeq != 1 || *r.RecoveryMcSeqno != e.progress().McSeqno || r.IsSynced {
		t.Fatalf("status without the API: %s", out.String())
	}
}

// a listener that cannot bind stops the service with an error instead of
// leaving the worker running without it.
func TestRunStopsWhenListenerFails(t *testing.T) {
	e := newEnv(t)
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()
	e.cfg.PublicListen = busy.Addr().String()
	e.cfg.PrivateListen = "127.0.0.1:0"
	e.start()

	done := make(chan error, 1)
	go func() { done <- e.app.Run(context.Background()) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "public listener") {
			t.Fatalf("Run = %v, want the public listener error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the public listener failed")
	}
}

// a payment is lost right after the deposit was deleted, and a later one
// is delivered: the gap is reported. A sweep and the next payment on the
// re-created account must not make it disappear, nor must a repeated
// delivery; only a new subscription that reads the wallet again closes it.
func TestGapBehindDeletionStaysUntilReadAgain(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	dep := e.mustIssue("user-1")
	e.mustDeliver(e.chain.payment(dep, 500), e.chain.sweep(dep, e.hot, 500))
	e.tick()
	verified := e.progress().McSeqno

	lost := e.chain.payment(dep, 10)
	second, sweep := e.chain.payment(dep, 500), e.chain.sweep(dep, e.hot, 510)
	e.mustDeliver(second, sweep)
	e.tick()
	if r := e.status(); r.BrokenChains.Count != 1 {
		t.Fatalf("the lost payment is not reported: %+v", r.BrokenChains)
	}

	next := e.chain.payment(dep, 30)
	e.mustDeliver(next)
	e.mustDeliver(next) // a repeated delivery of the same batch
	e.tick()
	r := e.status()
	if r.IsSynced || r.BrokenChains.Count != 1 || !has(r.Reasons, status.ReasonChainBroken) {
		t.Fatalf("the gap disappeared without the lost payment: %v %+v", r.Reasons, r.BrokenChains)
	}
	if *r.RecoveryMcSeqno > verified {
		t.Fatalf("recovery position %d moved past the verified block %d", *r.RecoveryMcSeqno, verified)
	}
	if len(e.feed()) != 3 {
		t.Fatalf("%d payments before the repair, want 3", len(e.feed()))
	}

	e.switchTo(subB)
	if r := e.status(); !has(r.Reasons, status.ReasonChainBroken) || r.BrokenChains.Count != 1 {
		t.Fatalf("switching cleared the gap before replay: %+v", r)
	}
	e.mustDeliver(lost, second)
	e.start()
	if r := e.status(); r.IsSynced || !has(r.Reasons, status.ReasonChainBroken) || r.BrokenChains.Count != 1 {
		t.Fatalf("restarting during partial replay cleared the gap: %+v", r)
	}
	e.mustDeliver(sweep, next)
	e.tick()
	feed := e.feed()
	if len(feed) != 4 || feed[3].Amount != "10" {
		t.Fatalf("feed after the repair: %+v", feed)
	}
	if r := e.status(); !r.IsSynced || r.BrokenChains.Count != 0 {
		t.Fatalf("after the repair: %v %+v", r.Reasons, r.BrokenChains)
	}
}

// a replacement subscription that was resumed before the service added
// its addresses has read blocks without them. It is refused; one that still
// stands at its start is accepted.
func TestReplacementSubscriptionMustNotHaveReadBlocks(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	e.fund("user-1", 50)
	e.tick()
	saved := e.progress()
	rec, err := status.LoadRecoveryPosition(ctx, e.pool)
	if err != nil || rec == nil {
		t.Fatal(rec, err)
	}

	e.subs.Create(subB, *rec)
	e.subs.Advance(subB, *rec+5, *rec+6)
	e.cfg.SubscriptionID = subB
	var cfgErr *worker.ConfigError
	if err := e.tryStart(); !errors.As(err, &cfgErr) || !strings.Contains(cfgErr.Msg, "must be paused at its start") {
		t.Fatalf("start on a subscription that already read blocks: %v", err)
	}
	if p := e.progress(); p.SubscriptionID != subA || p.McSeqno != saved.McSeqno {
		t.Fatalf("a refused subscription changed progress: %+v", p)
	}

	// Resumed, read blocks, paused again: paused is not enough.
	e.subs.Edit(subB, func(s *testsub.Subscription) { s.Status, s.StatusReason = "paused", "manual" })
	if err := e.tryStart(); !errors.As(err, &cfgErr) {
		t.Fatalf("accepted a paused replacement that has read blocks: %v", err)
	}

	e.subs.Create(subB, *rec)
	e.subs.Advance(subB, *rec-1, *rec)
	if err := e.tryStart(); !errors.As(err, &cfgErr) {
		t.Fatalf("accepted an active replacement at its initial cursor: %v", err)
	}
	e.subs.Edit(subB, func(s *testsub.Subscription) {
		s.Status, s.StatusReason, s.Pending = "paused", "manual", true
	})
	if err := e.tryStart(); !errors.As(err, &cfgErr) {
		t.Fatalf("accepted a paused replacement with a pending delivery: %v", err)
	}
	if p := e.progress(); p.SubscriptionID != subA || p.McSeqno != saved.McSeqno {
		t.Fatalf("refusing a replacement changed progress: %+v", p)
	}
	e.subs.Edit(subB, func(s *testsub.Subscription) { s.Pending = false })
	e.start()
	if p := e.progress(); p.SubscriptionID != subB {
		t.Fatalf("a subscription at its start was not accepted: %+v", p)
	}
}

// the subscription lost an address this service had added, as after a
// restore of the ton-webhooks database. The status says so until a new
// subscription holds every address again.
func TestAddressMissingInSubscription(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	first, second := e.mustIssue("user-1"), e.mustIssue("user-2")
	e.tick()
	if r := e.status(); !r.IsSynced || r.Addresses.MissingInSubscription != 0 {
		t.Fatalf("healthy state: %v %+v", r.Reasons, r.Addresses)
	}

	covered := e.chain.mc
	e.subs.RemoveAddress(subA, second)
	lost := e.chain.payment(second, 25)
	e.mustDeliver(e.chain.payment(first, 30))
	// Issuance during GET temporarily masks the lost address in the
	// remote count. This poll must not advance the coverage checkpoint.
	client := subscriptions.New(e.cfg.WebhooksAPIURL, e.cfg.WebhooksAPIToken.Value())
	_, err := status.ReadSubscription(ctx, e.pool, subA, func(ctx context.Context, id string) (*subscriptions.Subscription, error) {
		e.mustIssue("issued-during-poll")
		return client.Get(ctx, id)
	})
	if err != nil {
		t.Fatal(err)
	}
	// The CLI detects the loss before the next worker tick. An unrelated
	// payment has already advanced the local delivery position.
	var out bytes.Buffer
	var cli status.Report
	if err := app.Status(ctx, e.cfg, e.pool, &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &cli); err != nil || cli.IsSynced ||
		!has(cli.Reasons, status.ReasonAddressesMissing) || cli.Addresses.MissingInSubscription != 1 ||
		cli.RecoveryMcSeqno == nil || *cli.RecoveryMcSeqno != covered {
		t.Fatalf("CLI after address loss: %v %s", err, out.String())
	}
	e.tick()
	r := e.status()
	if r.IsSynced || !has(r.Reasons, status.ReasonAddressesMissing) || r.Addresses.MissingInSubscription != 1 {
		t.Fatalf("a missing address is not reported: %v %+v", r.Reasons, r.Addresses)
	}
	if r.RecoveryMcSeqno == nil || *r.RecoveryMcSeqno != *cli.RecoveryMcSeqno {
		t.Fatalf("different HTTP and CLI recovery bounds: %+v, %+v", r, cli)
	}
	if !strings.Contains(e.logs.String(), "fewer addresses than this service added") {
		t.Fatal("the missing address is not logged")
	}
	// A new address does not hide it, and is not counted as missing itself.
	e.mustIssue("user-3")
	e.tick()
	if r := e.status(); r.Addresses.MissingInSubscription != 1 {
		t.Fatalf("after a new address: %+v", r.Addresses)
	}

	e.subs.AddAddress(subA, second)
	e.start()
	if r := e.status(); r.IsSynced || !has(r.Reasons, status.ReasonAddressesMissing) ||
		r.Addresses.MissingInSubscription != 0 || r.RecoveryMcSeqno == nil || *r.RecoveryMcSeqno != covered {
		t.Fatalf("restoring the count and restarting forgot the missing interval: %+v", r)
	}
	e.cfg.SubscriptionID = subB
	e.subs.Create(subB, covered+1)
	var cfgErr *worker.ConfigError
	if err := e.tryStart(); !errors.As(err, &cfgErr) || !strings.Contains(cfgErr.Msg, "later than the recovery position") {
		t.Fatalf("replacement starting after the saved bound: %v", err)
	}
	e.switchTo(subB)
	e.mustDeliver(lost)
	e.tick()
	if r := e.status(); !r.IsSynced || r.Addresses.MissingInSubscription != 0 {
		t.Fatalf("after the replacement: %v %+v", r.Reasons, r.Addresses)
	}
	if !e.subs.Has(subB, first) || !e.subs.Has(subB, second) {
		t.Fatal("the new subscription does not hold every address")
	}
	if feed := e.feed(); len(feed) != 2 || feed[1].UserID != "user-2" || feed[1].Amount != "25" {
		t.Fatalf("recovered payments: %+v", feed)
	}
}

// The CLI may be the first command after an upgrade. With no coverage
// checkpoint, recovery must cover the original subscription's full history.
func TestLegacyStatusWithoutCoverage(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	missing := e.mustIssue("user-1")
	e.fund("user-2", 50)
	e.subs.RemoveAddress(subA, missing)
	if _, err := e.pool.Exec(ctx, "update progress set network = null, coverage_mc_seqno = null"); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := app.Status(ctx, e.cfg, e.pool, &out); err != nil {
		t.Fatal(err)
	}
	var r status.Report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.RecoveryMcSeqno == nil || *r.RecoveryMcSeqno != startBlock {
		t.Fatalf("recovery without a checkpoint: %v %s", err, out.String())
	}
	if p := e.progress(); p.Network != nil || p.MissingFromMcSeqno == nil || *p.MissingFromMcSeqno != startBlock {
		t.Fatalf("legacy progress after the offline status command: %+v", p)
	}
}

// deposit addresses are the same in mainnet and testnet. A database that
// worked on one network is not started on the other, where transfers to
// the same addresses would enter the feed as payments.
func TestDatabaseKeepsItsNetwork(t *testing.T) {
	e := newEnv(t).start()
	e.tick()
	e.fund("user-1", 50)
	if p := e.progress(); p.Network == nil || *p.Network != "mainnet" {
		t.Fatalf("network of a new database: %v", p.Network)
	}

	e.cfg.Network = "testnet"
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.Network = "testnet" })
	var cfgErr *worker.ConfigError
	if err := e.tryStart(); !errors.As(err, &cfgErr) || !strings.Contains(cfgErr.Msg, "belongs to mainnet") {
		t.Fatalf("start on the other network: %v", err)
	}

	// Legacy database: the wrong network derives a different V5 hot wallet.
	if _, err := e.pool.Exec(ctx, "update progress set network = null"); err != nil {
		t.Fatal(err)
	}
	if err := e.tryStart(); !errors.As(err, &cfgErr) || e.progress().Network != nil {
		t.Fatalf("legacy database took a network with the wrong hot wallet: %v", err)
	}
	e.cfg.Network = "mainnet"
	if err := e.tryStart(); !errors.As(err, &cfgErr) || e.progress().Network != nil {
		t.Fatalf("legacy database took a network with the wrong subscription: %v", err)
	}
	e.subs.Edit(subA, func(s *testsub.Subscription) { s.Network = "mainnet" })
	e.start()
	if p := e.progress(); p.Network == nil || *p.Network != "mainnet" {
		t.Fatalf("network after the first start with the column: %v", p.Network)
	}
}

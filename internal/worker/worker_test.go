package worker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/toncenter/payment-processor/internal/indexer"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/testdb"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
)

// no pause after the first attempt, then 1, 2, 4… minutes up to an hour.
func TestBackoff(t *testing.T) {
	want := map[int]time.Duration{
		0: 0, 1: time.Minute, 2: 2 * time.Minute, 3: 4 * time.Minute, 6: 32 * time.Minute,
		7: time.Hour, 8: time.Hour, 60: time.Hour, 1000: time.Hour,
	}
	for attempts, d := range want {
		if got := backoff(attempts); got != d {
			t.Errorf("backoff(%d) = %s, want %s", attempts, got, d)
		}
	}
	for n := 1; n < 100; n++ {
		if backoff(n) < backoff(n-1) || backoff(n) > maxBackoff {
			t.Fatalf("backoff(%d) = %s", n, backoff(n))
		}
	}
}

type recorder struct{ sent int }

func (r *recorder) Wallet(context.Context, tonaddr.Address) (indexer.Wallet, error) {
	return indexer.Wallet{}, nil
}

func (r *recorder) SendMessage(context.Context, []byte) error {
	r.sent++
	return nil
}

// the process is delayed between the record of send_until and the
// sending for longer than valid_until. The attempt is dropped and no message
// with a later valid_until is signed before send_until.
func TestDelayedAttemptIsDropped(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var addr tonaddr.Address
	addr.Account[0] = 1
	if _, err := pool.Exec(ctx, `insert into wallets (address, role, subwallet_id, user_id, asset)
		values ($1, 'deposit', 1, 'user-1', 'TON')`, addr.Bytes()); err != nil {
		t.Fatal(err)
	}

	start := time.Now().Truncate(time.Second)
	now := start
	idx := &recorder{}
	w := &Worker{
		cfg: Config{SendUntilMargin: time.Minute}, db: pool, indexer: idx,
		metrics: NewMetrics(prometheus.NewRegistry()),
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:     func() time.Time { return now },
	}
	var signed []time.Time
	build := func(validUntil time.Time) (*wallet.Message, error) {
		signed = append(signed, validUntil)
		// The delay: the clock passes valid_until while the message is built.
		now = now.Add(MessageLifetime + time.Second)
		return &wallet.Message{BOC: []byte{1}}, nil
	}
	w.send(ctx, "sweep", addr, 0, build)

	if idx.sent != 0 {
		t.Fatal("a message past its valid_until was sent")
	}
	if len(signed) != 1 || !signed[0].Equal(start.Add(MessageLifetime)) {
		t.Fatalf("signed with valid_until %v, want %v", signed, start.Add(MessageLifetime))
	}
	var attempts int
	var until time.Time
	if err := pool.QueryRow(ctx, "select send_attempts, send_until from wallets where address = $1", addr.Bytes()).
		Scan(&attempts, &until); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || !until.Equal(start.Add(MessageLifetime+time.Minute)) {
		t.Fatalf("attempts %d, send_until %v", attempts, until)
	}

	// Still before send_until: nothing is signed, whatever counter the
	// caller saw.
	for _, seen := range []int{0, 1} {
		w.send(ctx, "sweep", addr, seen, build)
	}
	if len(signed) != 1 || idx.sent != 0 {
		t.Fatalf("a new message before send_until: signed %d, sent %d", len(signed), idx.sent)
	}
	// After send_until one message goes out, with the pause of the second
	// attempt.
	now = until.Add(time.Second)
	sendAt := now
	w.send(ctx, "sweep", addr, 1, func(validUntil time.Time) (*wallet.Message, error) {
		signed = append(signed, validUntil)
		return &wallet.Message{BOC: []byte{1}}, nil
	})
	if idx.sent != 1 || len(signed) != 2 {
		t.Fatalf("after send_until: signed %d, sent %d", len(signed), idx.sent)
	}
	if err := pool.QueryRow(ctx, "select send_attempts, send_until from wallets where address = $1", addr.Bytes()).
		Scan(&attempts, &until); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || !until.Equal(sendAt.Add(MessageLifetime+2*time.Minute)) {
		t.Fatalf("second attempt: attempts %d, send_until %v, want %v", attempts, until, sendAt.Add(MessageLifetime+2*time.Minute))
	}
}

type hangingSubs struct{ deadline time.Duration }

func (h *hangingSubs) Get(ctx context.Context, _ string) (*subscriptions.Subscription, error) {
	if d, ok := ctx.Deadline(); ok {
		h.deadline = time.Until(d)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// a subscriptions API that does not answer costs one poll interval. With a
// longer wait a single hung request made the status stale.
func TestHungPollEndsWithinOneInterval(t *testing.T) {
	const interval = 50 * time.Millisecond
	pool := testdb.Pool(t)
	if _, err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	subs := &hangingSubs{}
	reg := prometheus.NewRegistry()
	w := &Worker{
		cfg: Config{SubscriptionID: "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10", PollInterval: interval}, subs: subs, db: pool,
		metrics: NewMetrics(reg),
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	done := make(chan struct{})
	go func() { w.pollSubscription(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the poll did not end")
	}
	if subs.deadline <= 0 || subs.deadline > interval {
		t.Fatalf("poll deadline %v, want within %v", subs.deadline, interval)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "payment_processor_subscription_poll_errors_total" {
			if got := f.GetMetric()[0].GetCounter().GetValue(); got != 1 {
				t.Fatalf("poll errors %v, want 1", got)
			}
			return
		}
	}
	t.Fatal("poll error counter not found")
}

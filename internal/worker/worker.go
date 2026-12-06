// Package worker is the single background loop of the service: it polls the working subscription, keeps progress, adds
// addresses to the subscription, sweeps deposits to hot and withdraws the
// surplus of hot to cold.
//
// The worker never tracks the outcome of a message. One message is in flight
// per wallet until send_until; after that the decision is taken again from
// the data: the payments after deleted_lt for a deposit, the fresh balance
// for hot.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/indexer"
	"github.com/toncenter/payment-processor/internal/ledger"
	"github.com/toncenter/payment-processor/internal/status"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
)

const (
	// MessageLifetime is valid_until of a message relative to now.
	MessageLifetime = 60 * time.Second
	// maxBackoff is the largest pause added to send_until.
	maxBackoff = time.Hour
	// sweepBatch is the number of deposits swept in one pass.
	sweepBatch = 200
	// startRetry is the pause between attempts to read the subscription at
	// start.
	startRetry = 5 * time.Second
	// eventStream is the stream of the working subscription.
	eventStream = "transactions"
	// FeedSeqGap is how far the seq of the feed jumps when a new working
	// subscription is connected. After a database restore the
	// payments read again must get a seq above any cursor the consumer may
	// hold; the gap is far more than the payments between a backup and a
	// failure.
	FeedSeqGap = 1_000_000
)

// Config is the part of the service configuration the worker needs.
type Config struct {
	SubscriptionID string
	Network        string

	PollInterval     time.Duration
	HotCheckInterval time.Duration
	SendUntilMargin  time.Duration
	MaxLagBlocks     uint32

	// Amounts in nanoTON.
	SweepMinBalance          uint64
	HotWalletMinBalance      uint64
	HotWalletResidualBalance uint64
	HotWalletMaxBalance      uint64
	ColdMinAmount            uint64

	SendingEnabled bool
}

// Subscriptions is the part of the ton-webhooks client the worker uses.
type Subscriptions interface {
	Get(ctx context.Context, id string) (*subscriptions.Subscription, error)
}

// Indexer is the v3 API on the sending path.
type Indexer interface {
	Wallet(ctx context.Context, a tonaddr.Address) (indexer.Wallet, error)
	SendMessage(ctx context.Context, boc []byte) error
}

// Issuer is the address side of the subscription.
type Issuer interface {
	Sync(ctx context.Context) (int, error)
	SetBlocked(bool)
	Blocked() bool
	Stop()
	QuotaExceeded() bool
}

// ConfigError is a configuration problem found at start; the service must
// not run with it.
type ConfigError struct{ Msg string }

func (e *ConfigError) Error() string { return "configuration: " + e.Msg }

// Worker is the background loop.
type Worker struct {
	cfg     Config
	db      *pgxpool.Pool
	subs    Subscriptions
	indexer Indexer
	wallets *wallet.Wallets
	issuer  Issuer
	metrics *Metrics
	log     *slog.Logger
	now     func() time.Time

	mu          sync.Mutex
	poll        status.Poll
	sendBlocked string
	lastHot     time.Time

	// loggedReasons is used by the worker goroutine only.
	loggedReasons []string
}

// New returns a worker. sendBlocked is the start-up validation that
// failed, or "" when all passed; with it nothing is ever sent and no new
// address is issued.
func New(cfg Config, db *pgxpool.Pool, subs Subscriptions, idx Indexer, w *wallet.Wallets, issuer Issuer,
	m *Metrics, log *slog.Logger, now func() time.Time, sendBlocked string) *Worker {
	if sendBlocked != "" {
		issuer.Stop()
	}
	return &Worker{cfg: cfg, db: db, subs: subs, indexer: idx, wallets: w, issuer: issuer,
		metrics: m, log: log, now: now, sendBlocked: sendBlocked}
}

func (w *Worker) limits() status.Limits {
	return status.Limits{PollInterval: w.cfg.PollInterval, MaxLagBlocks: w.cfg.MaxLagBlocks}
}

// Start reads the working subscription and brings progress in line with it.
// It must finish before the webhook listener opens: a batch moves the
// progress row of its subscription, so the row must already be switched to
// the configured one. It waits until the subscriptions API
// answers.
func (w *Worker) Start(ctx context.Context) error {
	var poll status.Poll
	for {
		var err error
		if poll, err = status.ReadSubscription(ctx, w.db, w.cfg.SubscriptionID, w.subs.Get); err == nil {
			break
		}
		var apiErr *subscriptions.Error
		if errors.As(err, &apiErr) && apiErr.Status == 404 {
			return &ConfigError{Msg: "subscription " + w.cfg.SubscriptionID + " does not exist"}
		}
		w.log.Warn("cannot read the working subscription, retrying", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(startRetry):
		}
	}
	sub := poll.Sub
	if sub.Network != w.cfg.Network || sub.EventType != eventStream {
		// blocks sending and new addresses, not the webhook receiver or the
		// feed.
		w.block(fmt.Sprintf("subscription is %s/%s, the service expects %s/%s",
			sub.Network, sub.EventType, w.cfg.Network, eventStream))
	}
	if err := w.alignProgress(ctx, sub); err != nil {
		return err
	}
	w.accept(ctx, poll)
	return nil
}

func (w *Worker) block(reason string) {
	w.log.Error("sending and new addresses are blocked", "reason", reason)
	w.issuer.Stop()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sendBlocked == "" {
		w.sendBlocked = reason
	}
}

// alignProgress reconciles the saved delivery position with the subscription.
//
// progress moves only with batches applied to this database. The one thing
// that can break it is a database restored from a backup and started on the
// same subscription: the subscription has delivered batches the database
// does not have, and its next batch would move progress past them. That is
// noticed here: the last successful delivery ton-webhooks reports is later
// than the last batch of the database. A plain downtime does not look like
// this, because nothing is delivered while the service is down.
func (w *Worker) alignProgress(ctx context.Context, sub *subscriptions.Subscription) error {
	position := sub.Delivery.Position.McSeqno
	delivered := sub.Delivery.LastSuccessAt
	return pgx.BeginFunc(ctx, w.db, func(tx pgx.Tx) error {
		if err := ledger.Lock(ctx, tx); err != nil {
			return err
		}
		p, err := status.LoadProgress(ctx, tx)
		if err != nil {
			return err
		}
		if p == nil {
			// First start: any subscription is accepted as it is now.
			_, err = tx.Exec(ctx, `insert into progress (subscription_id, mc_seqno, last_batch_at, network)
				values ($1, $2, $3, $4)`, sub.ID, position, delivered, w.cfg.Network)
			return err
		}
		// Deposit addresses are the same in both networks: a database of
		// one must never record transfers of the other.
		if p.Network == nil {
			w.mu.Lock()
			blocked := w.sendBlocked
			w.mu.Unlock()
			if blocked != "" {
				return &ConfigError{Msg: "cannot establish the network of this database: " + blocked}
			}
			if _, err = tx.Exec(ctx, "update progress set network = $1", w.cfg.Network); err != nil {
				return err
			}
		} else if *p.Network != w.cfg.Network {
			return &ConfigError{Msg: fmt.Sprintf(
				"this database belongs to %s and the service is configured for %s: an installation never changes its network",
				*p.Network, w.cfg.Network)}
		}
		recovery, err := status.LoadRecoveryPosition(ctx, tx)
		if err != nil {
			return err
		}
		if p.SubscriptionID == sub.ID {
			if delivered == nil || (p.LastBatchAt != nil && !delivered.After(p.LastBatchAt.Add(status.RestoreTolerance))) {
				return nil
			}
			return &ConfigError{Msg: fmt.Sprintf(
				"subscription %s delivered a batch at %s that this database does not have (its last batch: %s): the database was restored from a backup; create a new working subscription with start_mc_seqno %d (docs/operations.md)",
				sub.ID, delivered.UTC().Format(time.RFC3339), lastBatch(p), *recovery)}
		}
		if sub.StartMcSeqno > *recovery {
			return &ConfigError{Msg: fmt.Sprintf(
				"subscription %s starts at block %d, later than the recovery position %d: the blocks in between would be lost; create a subscription with start_mc_seqno %d",
				sub.ID, sub.StartMcSeqno, *recovery, *recovery)}
		}
		// A replacement is accepted only as it was created: paused, at its
		// start, with no batch prepared. Once it has read a block or prepared
		// a batch it did so without the addresses of this service, and
		// adding them later does not change that.
		if sub.Status != subscriptions.StatusPaused || position != sub.StartMcSeqno-1 || sub.Delivery.Pending != nil {
			return &ConfigError{Msg: fmt.Sprintf(
				"subscription %s must be paused at its start with no delivery prepared (status %s, position %d, start %d): it was resumed before this service added its addresses; create a new paused subscription with start_mc_seqno %d and resume it after addresses.not_in_subscription is 0",
				sub.ID, sub.Status, position, sub.StartMcSeqno, *recovery)}
		}
		w.log.Info("new working subscription", "subscription_id", sub.ID, "previous", p.SubscriptionID,
			"start_mc_seqno", sub.StartMcSeqno, "recovery_mc_seqno", *recovery)
		if _, err = tx.Exec(ctx, `update progress set subscription_id = $1, mc_seqno = $2,
			skipped_mc_seqno = null, coverage_mc_seqno = null, missing_from_mc_seqno = null,
			last_batch_at = $3`, sub.ID, position, delivered); err != nil {
			return err
		}
		// The new subscription reads the wallets with a gap again from their
		// verified position, which is not later than its start.
		if err = ledger.ForgetUnverified(ctx, tx); err != nil {
			return err
		}
		// everything the new subscription records gets a seq no
		// consumer has seen, so the consumer never has to move its cursor
		// back. A sequence is not rolled back; a jump without a switch is
		// only a larger gap.
		_, err = tx.Exec(ctx, `select setval(s, nextval(s) + $1)
			from (select pg_get_serial_sequence('payments', 'seq')::regclass as s) q`, FeedSeqGap)
		return err
	})
}

func lastBatch(p *status.Progress) string {
	if p.LastBatchAt == nil {
		return "none"
	}
	return p.LastBatchAt.UTC().Format(time.RFC3339)
}

// accept stores a fresh answer of the subscription resource and re-evaluates
// the issuance block.
func (w *Worker) accept(ctx context.Context, next status.Poll) {
	sub := next.Sub
	now := w.now()
	w.mu.Lock()
	prev := w.poll
	next.At, next.HeadChangedAt = now, prev.HeadChangedAt
	if next.MissingAddresses > 0 && prev.MissingAddresses == 0 {
		w.log.Error("the subscription holds fewer addresses than this service added: payments to the missing ones are not delivered; replace the subscription (docs/operations.md)",
			"missing", next.MissingAddresses, "subscription_addresses", sub.AddressCount)
	}
	if prev.Sub == nil || !sameHead(prev.Sub, sub) {
		next.HeadChangedAt = now
	}
	w.poll = next
	w.mu.Unlock()

	var wallets int64
	if err := w.db.QueryRow(ctx, "select count(*) from wallets").Scan(&wallets); err != nil {
		w.log.Warn("wallets not counted", "err", err)
		return
	}
	blocked := status.IssuanceBlocked(sub.AddressCount, wallets)
	if blocked && !w.issuer.Blocked() {
		w.log.Error("the subscription has more addresses than the database: issuance is blocked until recover-addresses is run",
			"subscription_addresses", sub.AddressCount, "wallets", wallets)
	}
	w.issuer.SetBlocked(blocked)
}

func sameHead(a, b *subscriptions.Subscription) bool {
	ha, hb := a.Delivery.Head, b.Delivery.Head
	if ha == nil || hb == nil {
		return ha == nil && hb == nil
	}
	return ha.McSeqno == hb.McSeqno
}

// Poll returns the last answer of the subscription resource.
func (w *Worker) Poll() status.Poll {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.poll
}

// Report builds the status report.
func (w *Worker) Report(ctx context.Context) (*status.Report, error) {
	w.mu.Lock()
	poll, blocked := w.poll, w.sendBlocked
	w.mu.Unlock()
	return status.Build(ctx, w.db, status.Inputs{
		SubscriptionID: w.cfg.SubscriptionID,
		Poll:           poll,
		Now:            w.now(),
		Limits:         w.limits(),
		QuotaExceeded:  w.issuer.QuotaExceeded(),
		SendingEnabled: w.cfg.SendingEnabled,
		SendBlocked:    blocked,
	})
}

// Run ticks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	t := time.NewTicker(w.cfg.PollInterval)
	defer t.Stop()
	for {
		w.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// pollSubscription reads the working subscription. An answer that does not
// come within one poll interval is a failed poll: waiting for it longer would
// delay the next polls until the status is stale.
func (w *Worker) pollSubscription(ctx context.Context) {
	pollCtx, cancel := context.WithTimeout(ctx, w.cfg.PollInterval)
	poll, err := status.ReadSubscription(pollCtx, w.db, w.cfg.SubscriptionID, w.subs.Get)
	cancel()
	if err != nil {
		w.metrics.pollErrors.Inc()
		w.log.Warn("subscription poll failed", "err", err)
		return
	}
	w.accept(ctx, poll)
}

// Tick is one pass of the loop.
func (w *Worker) Tick(ctx context.Context) {
	w.pollSubscription(ctx)

	// after the subscription was replaced, and after a failed
	// address change.
	if n, err := w.issuer.Sync(ctx); err != nil {
		w.log.Warn("addresses not added to the subscription", "added", n, "err", err)
	} else if n > 0 {
		w.log.Info("addresses added to the subscription", "added", n)
	}

	now := w.now()
	w.mu.Lock()
	poll, blocked := w.poll, w.sendBlocked
	hotDue := w.lastHot.IsZero() || now.Sub(w.lastHot) >= w.cfg.HotCheckInterval
	if hotDue {
		w.lastHot = now
	}
	w.mu.Unlock()

	canSend := w.cfg.SendingEnabled && blocked == "" && len(status.SubscriptionReasons(poll, now, w.limits())) == 0
	if canSend {
		sweepCtx, cancel := context.WithTimeout(ctx, w.cfg.PollInterval)
		w.sweepDeposits(sweepCtx)
		cancel()
	}
	if hotDue {
		w.checkHot(ctx, canSend)
		w.observeUncollected(ctx)
	}
	w.observe(ctx)
}

// sweepDeposits sends a sweep from every deposit whose payments after
// deleted_lt reach the threshold and that has no message in flight.
// The sum comes from payments, so repeats and overlapping subscriptions do
// not distort it. The state of a deposit is not read.
func (w *Worker) sweepDeposits(ctx context.Context) {
	rows, err := w.db.Query(ctx, `select w.address, w.subwallet_id, w.send_attempts
		from wallets w
		where w.role = 'deposit'
			and (w.send_until is null or w.send_until <= $1)
			and (select coalesce(sum(p.amount), 0) from payments p
				where p.deposit_address = w.address and p.lt > w.deleted_lt) >= $2::numeric
		order by w.address
		limit $3`, w.now(), fmt.Sprint(w.cfg.SweepMinBalance), sweepBatch)
	if err != nil {
		w.log.Warn("sweep candidates not read", "err", err)
		return
	}
	type candidate struct {
		addr      tonaddr.Address
		subwallet uint32
		attempts  int
	}
	var candidates []candidate
	for rows.Next() {
		var raw []byte
		var id int64
		var c candidate
		if err = rows.Scan(&raw, &id, &c.attempts); err != nil {
			break
		}
		if c.addr, err = tonaddr.FromBytes(raw); err != nil {
			break
		}
		c.subwallet = uint32(id)
		candidates = append(candidates, c)
	}
	rows.Close()
	if err := errors.Join(err, rows.Err()); err != nil {
		w.log.Warn("sweep candidates not read", "err", err)
		return
	}
	for _, c := range candidates {
		if ctx.Err() != nil {
			return
		}
		w.send(ctx, "sweep", c.addr, c.attempts, func(validUntil time.Time) (*wallet.Message, error) {
			return w.wallets.Sweep(c.subwallet, validUntil)
		})
	}
}

// checkHot reads the hot wallet and withdraws the surplus to cold.
// A stale state from the API is safe: a repeated withdrawal can only go to
// cold.
func (w *Worker) checkHot(ctx context.Context, canSend bool) {
	hot := w.wallets.Hot()
	info, err := w.indexer.Wallet(ctx, hot)
	if err != nil {
		w.log.Warn("hot wallet state not read", "err", err)
		return
	}
	w.metrics.hotBalance.Set(float64(info.Balance))
	w.metrics.hotBelowMin.Set(boolGauge(info.Balance < w.cfg.HotWalletMinBalance))
	if !canSend || info.Balance <= w.cfg.HotWalletMaxBalance {
		return
	}
	amount := info.Balance - w.cfg.HotWalletResidualBalance
	if amount < w.cfg.ColdMinAmount {
		return
	}
	// A hot wallet that is not deployed yet is deployed by its first
	// withdrawal: seqno 0 and state_init.
	deploy := info.Status != indexer.StatusActive
	var seqno uint32
	if !deploy {
		if info.Seqno == nil {
			w.log.Error("the API reports an active hot wallet without seqno")
			return
		}
		seqno = *info.Seqno
	}
	var attempts int
	var until *time.Time
	if err := w.db.QueryRow(ctx, "select send_attempts, send_until from wallets where address = $1", hot.Bytes()).
		Scan(&attempts, &until); err != nil {
		w.log.Warn("hot wallet row not read", "err", err)
		return
	}
	if until != nil && until.After(w.now()) {
		return
	}
	w.send(ctx, "withdrawal", hot, attempts, func(validUntil time.Time) (*wallet.Message, error) {
		return w.wallets.Withdraw(amount, seqno, deploy, validUntil)
	})
}

// send  for one wallet. It chooses the absolute valid_until,
// reserves the wallet until send_until with a conditional update, signs a
// message with exactly that valid_until and sends it. attempts is the
// counter the caller saw; the reservation fails if it changed or another
// message is still in flight, also in another instance.
func (w *Worker) send(ctx context.Context, kind string, addr tonaddr.Address, attempts int,
	build func(validUntil time.Time) (*wallet.Message, error)) {
	now := w.now()
	validUntil := now.Add(MessageLifetime).Truncate(time.Second)
	sendUntil := validUntil.Add(w.cfg.SendUntilMargin + backoff(attempts))
	reserved, err := store.ReserveSend(ctx, w.db, addr.Bytes(), attempts, now, sendUntil)
	if err != nil {
		w.log.Warn("send_until not recorded", "kind", kind, "address", addr.Raw(), "err", err)
		return
	}
	if !reserved {
		return
	}
	if attempts+1 >= status.SendFailingAttempts {
		w.log.Warn("transfers from the wallet keep having no effect", "kind", kind, "address", addr.Raw(),
			"attempt", attempts+1, "next_not_before", sendUntil)
	}
	msg, err := build(validUntil)
	if err != nil {
		w.metrics.sends.WithLabelValues(kind, "error").Inc()
		w.log.Error("message not built", "kind", kind, "address", addr.Raw(), "err", err)
		return
	}
	// The process may have been delayed since the reservation: a message
	// that can no longer be executed is not sent, and no message with a
	// later valid_until is signed before send_until.
	if !w.now().Before(validUntil) {
		w.metrics.sends.WithLabelValues(kind, "expired").Inc()
		w.log.Warn("message dropped: valid_until passed before sending", "kind", kind, "address", addr.Raw())
		return
	}
	if err := w.indexer.SendMessage(ctx, msg.BOC); err != nil {
		// The message may still have reached the network; send_until stands.
		w.metrics.sends.WithLabelValues(kind, "error").Inc()
		w.log.Warn("message not accepted by the API", "kind", kind, "address", addr.Raw(), "err", err)
		return
	}
	w.metrics.sends.WithLabelValues(kind, "sent").Inc()
	w.log.Info("message sent", "kind", kind, "address", addr.Raw(), "attempt", attempts+1, "valid_until", validUntil.Unix())
}

// backoff is the pause added to send_until after attempts earlier attempts
// in a row without effect: none, then 1, 2, 4… minutes up to an hour.
func backoff(attempts int) time.Duration {
	if attempts <= 0 {
		return 0
	}
	if attempts > 7 {
		return maxBackoff
	}
	return min(time.Minute<<(attempts-1), maxBackoff)
}

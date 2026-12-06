// Package status computes is_synced and the report of GET /v1/status and of
// the status subcommand.
//
// The report has two sources: the last answer of the subscription resource,
// kept by the worker, and the database. The same rules about the
// subscription decide whether sending is deferred.
package status

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

const (
	// HeadStallAfter is how long head may stay unchanged.
	HeadStallAfter = time.Minute
	// RestoreTolerance is how much later than the last batch of the
	// database the last successful delivery of the subscription may be at
	// start; more means the database was restored from a backup.
	// It covers the clocks of two servers and a retried acknowledgement.
	RestoreTolerance = time.Minute
	// SendFailingAttempts is the number of attempts in a row reported as repeated failures.
	SendFailingAttempts = 3
	// sampleSize bounds the lists of addresses in the report.
	sampleSize = 20
)

// Reasons of is_synced=false.
const (
	ReasonPollStale   = "subscription_poll_stale"
	ReasonPaused      = "subscription_paused"
	ReasonExpired     = "subscription_expired"
	ReasonSuspended   = "subscription_suspended"
	ReasonLagging     = "subscription_lagging"
	ReasonHeadStalled = "head_stalled"
	ReasonChainBroken = "chain_broken"
	ReasonSkipped     = "events_skipped"
	// ReasonAddressesMissing: the subscription holds fewer addresses than
	// this service added to it.
	ReasonAddressesMissing = "addresses_missing_in_subscription"
)

// Poll is the last successful answer of the subscription resource.
type Poll struct {
	// Sub is nil until the first answer.
	Sub *subscriptions.Subscription
	// At is when the answer was received.
	At time.Time
	// HeadChangedAt is when head last differed from the previous answer.
	HeadChangedAt time.Time
	// MissingAddresses is how many addresses this service had added to the
	// subscription before the poll that the answer does not count.
	MissingAddresses int64
}

// Limits are the thresholds of the configuration.
type Limits struct {
	PollInterval time.Duration
	MaxLagBlocks uint32
}

// SubscriptionReasons returns why the subscription cannot be relied on right
// now; empty when it is healthy. While it is not empty sending is deferred:
// executed transfers would not come back before send_until.
func SubscriptionReasons(p Poll, now time.Time, l Limits) []string {
	if p.Sub == nil || now.Sub(p.At) > 3*l.PollInterval {
		return []string{ReasonPollStale}
	}
	var out []string
	switch p.Sub.Status {
	case subscriptions.StatusActive:
	case subscriptions.StatusExpired:
		out = append(out, ReasonExpired)
	default:
		out = append(out, ReasonPaused)
	}
	if p.Sub.Suspended {
		out = append(out, ReasonSuspended)
	}
	head := p.Sub.Delivery.Head
	if head == nil {
		return append(out, ReasonHeadStalled)
	}
	if int64(head.McSeqno)-int64(p.Sub.Delivery.Position.McSeqno) > int64(l.MaxLagBlocks) {
		out = append(out, ReasonLagging)
	}
	if now.Sub(p.HeadChangedAt) > HeadStallAfter {
		out = append(out, ReasonHeadStalled)
	}
	return out
}

// Progress is the progress row: what this database holds of the working
// subscription.
type Progress struct {
	SubscriptionID string `json:"subscription_id"`
	// McSeqno is the last block of the last applied batch.
	McSeqno            int32  `json:"mc_seqno"`
	SkippedMcSeqno     *int32 `json:"skipped_mc_seqno"`
	MissingFromMcSeqno *int32 `json:"missing_from_mc_seqno,omitempty"`
	// LastBatchAt is nil until the first batch of the subscription.
	LastBatchAt *time.Time `json:"last_batch_at"`
	// Network the database belongs to; nil in a database that has not been
	// started since the column exists.
	Network *string `json:"network"`
}

// Querier is a pool or a transaction.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// LoadProgress reads the progress row; nil when there is none yet.
func LoadProgress(ctx context.Context, q Querier) (*Progress, error) {
	var p Progress
	err := q.QueryRow(ctx, "select subscription_id::text, mc_seqno, skipped_mc_seqno, missing_from_mc_seqno, last_batch_at, network from progress").
		Scan(&p.SubscriptionID, &p.McSeqno, &p.SkippedMcSeqno, &p.MissingFromMcSeqno, &p.LastBatchAt, &p.Network)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read progress: %w", err)
	}
	return &p, nil
}

// Chains describes wallets with a broken transaction chain.
type Chains struct {
	Count int64 `json:"count"`
	// MinVerifiedMcSeqno is the earliest verified block among them.
	MinVerifiedMcSeqno *int32 `json:"min_verified_mc_seqno"`
	// WithoutPosition counts broken wallets that have no verified
	// transaction at all; their missing history starts after
	// EarliestCreatedAt, which the recovery position must cover.
	WithoutPosition   int64      `json:"without_position"`
	EarliestCreatedAt *time.Time `json:"earliest_created_at"`
	Addresses         []string   `json:"addresses"`
}

func loadChains(ctx context.Context, q Querier) (Chains, error) {
	c := Chains{Addresses: []string{}}
	err := q.QueryRow(ctx, `select count(*), min(verified_mc_seqno),
			count(*) filter (where verified_lt is null),
			min(created_at) filter (where verified_lt is null)
		from wallets where greatest(last_lt, replay_until_lt) > coalesce(verified_lt, 0)`).
		Scan(&c.Count, &c.MinVerifiedMcSeqno, &c.WithoutPosition, &c.EarliestCreatedAt)
	if err != nil {
		return c, fmt.Errorf("read broken chains: %w", err)
	}
	if c.Count == 0 {
		return c, nil
	}
	rows, err := q.Query(ctx, `select address from wallets where greatest(last_lt, replay_until_lt) > coalesce(verified_lt, 0)
		order by address limit $1`, sampleSize)
	if err != nil {
		return c, fmt.Errorf("read broken chains: %w", err)
	}
	if c.Addresses, err = rawAddresses(rows); err != nil {
		return c, fmt.Errorf("read broken chains: %w", err)
	}
	return c, nil
}

func rawAddresses(rows pgx.Rows) ([]string, error) {
	raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(raws))
	for _, raw := range raws {
		a, err := tonaddr.FromBytes(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, a.Raw())
	}
	return out, nil
}

// RecoveryPosition is the block a new working subscription must start at or
// before, including skipped events, missing addresses and broken wallets.
// nil without a progress row.
func RecoveryPosition(p *Progress, c Chains) *int32 {
	if p == nil {
		return nil
	}
	pos := p.McSeqno
	if p.SkippedMcSeqno != nil {
		pos = min(pos, *p.SkippedMcSeqno)
	}
	if p.MissingFromMcSeqno != nil {
		pos = min(pos, *p.MissingFromMcSeqno)
	}
	if c.MinVerifiedMcSeqno != nil {
		pos = min(pos, *c.MinVerifiedMcSeqno)
	}
	return &pos
}

// LoadRecoveryPosition reads the recovery position.
func LoadRecoveryPosition(ctx context.Context, q Querier) (*int32, error) {
	p, err := LoadProgress(ctx, q)
	if err != nil {
		return nil, err
	}
	c, err := loadChains(ctx, q)
	if err != nil {
		return nil, err
	}
	return RecoveryPosition(p, c), nil
}

// SendFailing lists wallets whose transfers keep having no effect.
type SendFailing struct {
	Count   int64           `json:"count"`
	Wallets []FailingWallet `json:"wallets"`
}

// FailingWallet is one wallet with attempts in a row.
type FailingWallet struct {
	Address  string `json:"address"`
	Role     string `json:"role"`
	Attempts int    `json:"attempts"`
}

// Addresses compares the wallets with the working subscription.
type Addresses struct {
	Total int64 `json:"total"`
	// NotInSubscription must be 0 before the subscription is resumed
	// ( step 4).
	NotInSubscription int64 `json:"not_in_subscription"`
	// IssuanceBlocked: no new address is issued, because the subscription
	// has more addresses than the database or a start-up check failed
	// (Sending.Blocked).
	IssuanceBlocked bool `json:"issuance_blocked"`
	// QuotaExceeded: the address quota of the account is exhausted.
	QuotaExceeded bool `json:"quota_exceeded"`
	// MissingInSubscription: addresses this service added that the
	// subscription no longer counts. Their payments are not delivered.
	MissingInSubscription int64 `json:"missing_in_subscription"`
}

// Subscription is the state of the working subscription in the report.
type Subscription struct {
	ID              string    `json:"id"`
	Status          string    `json:"status"`
	StatusReason    *string   `json:"status_reason"`
	Suspended       bool      `json:"suspended"`
	StartMcSeqno    int32     `json:"start_mc_seqno"`
	PositionMcSeqno int32     `json:"position_mc_seqno"`
	HeadMcSeqno     *int32    `json:"head_mc_seqno"`
	LagBlocks       *int64    `json:"lag_blocks"`
	AddressCount    int64     `json:"address_count"`
	PolledAt        time.Time `json:"polled_at"`
}

// Sending is the state of the sending path.
type Sending struct {
	Enabled bool `json:"enabled"`
	// Blocked is a start-up check that failed; empty when none. It also
	// blocks the issuance of new addresses.
	Blocked string `json:"blocked"`
	// Deferred lists the subscription conditions that defer sending.
	Deferred []string `json:"deferred"`
}

// Report is the answer of GET /v1/status and of the status subcommand.
type Report struct {
	IsSynced     bool          `json:"is_synced"`
	Reasons      []string      `json:"reasons"`
	Subscription *Subscription `json:"subscription"`
	Progress     *Progress     `json:"progress"`
	// RecoveryMcSeqno is start_mc_seqno for a new working subscription.
	RecoveryMcSeqno *int32 `json:"recovery_mc_seqno"`
	// MaxSeq is the largest seq of the feed.
	MaxSeq       int64       `json:"max_seq"`
	BrokenChains Chains      `json:"broken_chains"`
	SendFailing  SendFailing `json:"send_failing"`
	Addresses    Addresses   `json:"addresses"`
	Sending      Sending     `json:"sending"`
}

// Inputs are the parts of the report that do not come from the database.
type Inputs struct {
	SubscriptionID string
	Poll           Poll
	Now            time.Time
	Limits         Limits
	// SkipHeadCheck is set by the status subcommand: one request cannot tell
	// whether head moves.
	SkipHeadCheck  bool
	QuotaExceeded  bool
	SendingEnabled bool
	SendBlocked    string
}

// Build reads the database and assembles the report.
func Build(ctx context.Context, q Querier, in Inputs) (*Report, error) {
	r := &Report{Reasons: []string{}}
	var err error
	if r.Progress, err = LoadProgress(ctx, q); err != nil {
		return nil, err
	}
	if r.BrokenChains, err = loadChains(ctx, q); err != nil {
		return nil, err
	}
	r.RecoveryMcSeqno = RecoveryPosition(r.Progress, r.BrokenChains)
	if err := q.QueryRow(ctx, "select coalesce(max(seq), 0) from payments").Scan(&r.MaxSeq); err != nil {
		return nil, fmt.Errorf("read max seq: %w", err)
	}
	if err := q.QueryRow(ctx, `select count(*), count(*) filter (where subscribed_to is distinct from $1::uuid)
		from wallets`, in.SubscriptionID).Scan(&r.Addresses.Total, &r.Addresses.NotInSubscription); err != nil {
		return nil, fmt.Errorf("read addresses: %w", err)
	}
	if r.SendFailing, err = loadSendFailing(ctx, q); err != nil {
		return nil, err
	}

	subReasons := SubscriptionReasons(in.Poll, in.Now, in.Limits)
	if in.SkipHeadCheck {
		subReasons = without(subReasons, ReasonHeadStalled)
	}
	r.Reasons = append(r.Reasons, subReasons...)
	if s := in.Poll.Sub; s != nil {
		r.Subscription = &Subscription{
			ID: s.ID, Status: s.Status, StatusReason: s.StatusReason, Suspended: s.Suspended,
			StartMcSeqno: s.StartMcSeqno, PositionMcSeqno: s.Delivery.Position.McSeqno,
			AddressCount: s.AddressCount, PolledAt: in.Poll.At,
		}
		if h := s.Delivery.Head; h != nil {
			lag := int64(h.McSeqno) - int64(s.Delivery.Position.McSeqno)
			r.Subscription.HeadMcSeqno, r.Subscription.LagBlocks = &h.McSeqno, &lag
		}
		r.Addresses.IssuanceBlocked = IssuanceBlocked(s.AddressCount, r.Addresses.Total)
	}
	if r.BrokenChains.Count > 0 {
		r.Reasons = append(r.Reasons, ReasonChainBroken)
	}
	if in.Poll.MissingAddresses > 0 || (r.Progress != nil && r.Progress.MissingFromMcSeqno != nil) {
		r.Addresses.MissingInSubscription = in.Poll.MissingAddresses
		r.Reasons = append(r.Reasons, ReasonAddressesMissing)
	}
	if r.Progress != nil && r.Progress.SkippedMcSeqno != nil {
		r.Reasons = append(r.Reasons, ReasonSkipped)
	}
	r.IsSynced = len(r.Reasons) == 0
	r.Addresses.IssuanceBlocked = r.Addresses.IssuanceBlocked || in.SendBlocked != ""
	r.Addresses.QuotaExceeded = in.QuotaExceeded
	r.Sending = Sending{Enabled: in.SendingEnabled, Blocked: in.SendBlocked, Deferred: subReasons}
	if r.Sending.Deferred == nil {
		r.Sending.Deferred = []string{}
	}
	return r, nil
}

// IssuanceBlocked is the check of a subscription with more addresses
// than the database means the database was restored from a backup and
// recover-addresses has not run.
func IssuanceBlocked(subscriptionAddresses, wallets int64) bool {
	return subscriptionAddresses > wallets
}

func without(in []string, drop string) []string {
	var out []string
	for _, s := range in {
		if s != drop {
			out = append(out, s)
		}
	}
	return out
}

func loadSendFailing(ctx context.Context, q Querier) (SendFailing, error) {
	f := SendFailing{Wallets: []FailingWallet{}}
	if err := q.QueryRow(ctx, "select count(*) from wallets where send_attempts >= $1", SendFailingAttempts).Scan(&f.Count); err != nil {
		return f, fmt.Errorf("read failing wallets: %w", err)
	}
	if f.Count == 0 {
		return f, nil
	}
	rows, err := q.Query(ctx, `select address, role, send_attempts from wallets where send_attempts >= $1
		order by send_attempts desc, address limit $2`, SendFailingAttempts, sampleSize)
	if err != nil {
		return f, fmt.Errorf("read failing wallets: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var w FailingWallet
		if err := rows.Scan(&raw, &w.Role, &w.Attempts); err != nil {
			return f, err
		}
		a, err := tonaddr.FromBytes(raw)
		if err != nil {
			return f, err
		}
		w.Address = a.Raw()
		f.Wallets = append(f.Wallets, w)
	}
	return f, rows.Err()
}

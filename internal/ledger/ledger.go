// Package ledger holds all accounting logic: ledger.Apply classifies a
// transaction of a managed wallet, records an incoming payment in the feed,
// moves the wallet state and checks the transaction chain.
//
// Apply runs inside a SQL transaction that holds the ledger advisory lock,
// so seq in payments grows in commit order. It is idempotent:
// payments are unique by transaction hash, last_lt and deleted_lt only grow,
// and transactions at or below the verified position do not take part in the
// chain check.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// Kind is the classification of a transaction.
type Kind string

const (
	// KindPayment is an incoming payment to a deposit; it goes to the feed.
	KindPayment Kind = "payment"
	// KindRejected is an incoming message to a deposit that bounced.
	KindRejected Kind = "rejected"
	// KindIgnored is an incoming message without effect on accounting:
	// a zero-value message to a deposit or any incoming message to hot.
	KindIgnored Kind = "ignored"
	// KindSweep is a deposit sweep to hot, executed or not.
	KindSweep Kind = "sweep"
	// KindWithdrawal is a hot withdrawal to cold, executed or not.
	KindWithdrawal Kind = "withdrawal"
	// KindAnomaly is everything else, including transfers outside the configured
	// deposit-to-hot and hot-to-cold paths. It is logged at ERROR level.
	KindAnomaly Kind = "anomaly"
)

// Role of a managed wallet.
type Role string

const (
	RoleDeposit Role = "deposit"
	RoleHot     Role = "hot"
)

// ErrUnknownWallet means the transaction account is not in wallets. The
// event is skipped.
var ErrUnknownWallet = errors.New("account is not a managed wallet")

// Ledger applies transactions. Hot and cold are the only allowed
// destinations of outgoing transfers.
type Ledger struct {
	Hot  tonaddr.Address
	Cold tonaddr.Address
}

// Result describes what Apply did with a transaction.
type Result struct {
	Wallet Role
	Kind   Kind
	// Reason explains an anomaly.
	Reason string
	// Recorded is true when a new payment entered the feed.
	Recorded bool
	// Broken is true when the wallet chain is broken after this transaction.
	// BrokeNow is true when this transaction first broke the chain.
	Broken   bool
	BrokeNow bool
}

// Lock takes the ledger advisory lock for the rest of the SQL transaction.
func Lock(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", store.LockLedger)
	return err
}

type walletRow struct {
	role           Role
	userID         *string
	asset          string
	lastLT         int64
	replayUntilLT  int64
	deletedLT      int64
	verifiedLT     *int64
	verifiedHash   []byte
	verifiedMc     *int32
	verifiedDelete bool
	fromFirst      bool
}

// Apply applies one transaction. The caller holds the lock (Lock) and owns
// the SQL transaction. An error other than ErrUnknownWallet is an
// infrastructure error: the whole batch must be retried.
func (l *Ledger) Apply(ctx context.Context, db pgx.Tx, t *Tx) (Result, error) {
	var w walletRow
	err := db.QueryRow(ctx, `select role, user_id, asset, last_lt, coalesce(replay_until_lt, 0), deleted_lt,
			verified_lt, verified_hash, verified_mc_seqno, verified_deleted, chain_from_first
		from wallets where address = $1`, t.Account.Bytes()).
		Scan(&w.role, &w.userID, &w.asset, &w.lastLT, &w.replayUntilLT, &w.deletedLT,
			&w.verifiedLT, &w.verifiedHash, &w.verifiedMc, &w.verifiedDelete, &w.fromFirst)
	if errors.Is(err, pgx.ErrNoRows) {
		return Result{}, ErrUnknownWallet
	}
	if err != nil {
		return Result{}, fmt.Errorf("load wallet: %w", err)
	}

	var res Result
	res.Wallet = w.role
	switch w.role {
	case RoleDeposit:
		managed := false
		if t.In != nil && !t.In.External && t.In.Source != nil {
			if managed, err = isManaged(ctx, db, *t.In.Source); err != nil {
				return Result{}, err
			}
		}
		res.Kind, res.Reason = classifyDeposit(t, l.Hot, managed)
	case RoleHot:
		res.Kind, res.Reason = classifyHot(t, l.Cold)
	default:
		return Result{}, fmt.Errorf("wallet %s has unknown role %q", t.Account, w.role)
	}

	if res.Kind == KindPayment {
		var source []byte
		if t.In.Source != nil {
			source = t.In.Source.Bytes()
		}
		tag, err := db.Exec(ctx, `insert into payments
				(tx_hash, user_id, asset, deposit_address, amount, source, tx_time, lt)
			values ($1, $2, $3, $4, $5::numeric, $6, $7, $8)
			on conflict (tx_hash) do nothing`,
			t.Hash[:], w.userID, w.asset, t.Account.Bytes(), t.In.Value.String(), source,
			time.Unix(t.Now, 0).UTC(), t.LT)
		if err != nil {
			return Result{}, fmt.Errorf("insert payment: %w", err)
		}
		res.Recorded = tag.RowsAffected() == 1
	}

	// Replaying an old transfer must not reset a newer send attempt.
	newer := t.LT > max(w.lastLT, w.replayUntilLT)
	lastLT := max(w.lastLT, t.LT)
	deletedLT := w.deletedLT
	if t.EndStatus == StatusNonexist && t.LT > deletedLT {
		deletedLT = t.LT
	}
	// an executed transfer resets the attempt counter.
	resetAttempts := newer && ((w.role == RoleDeposit && t.EndStatus == StatusNonexist) ||
		(w.role == RoleHot && res.Kind == KindWithdrawal && len(t.Out) > 0))

	// a transaction newer than the verified position that
	// continues the chain becomes the verified position.
	verifiedLT, verifiedHash, verifiedMc := w.verifiedLT, w.verifiedHash, w.verifiedMc
	verifiedDelete, fromFirst := w.verifiedDelete, w.fromFirst
	if (w.verifiedLT == nil || t.LT > *w.verifiedLT) && continuesChain(t, w) {
		lt, mc := t.LT, t.McSeqno
		verifiedLT, verifiedHash, verifiedMc = &lt, t.Hash[:], &mc
		verifiedDelete = t.EndStatus == StatusNonexist
		fromFirst = false
	}
	wasBroken := max(w.lastLT, w.replayUntilLT) > deref(w.verifiedLT)
	res.Broken = max(lastLT, w.replayUntilLT) > deref(verifiedLT)
	res.BrokeNow = res.Broken && !wasBroken

	// Only Apply writes the LT and chain columns, and it runs under the
	// ledger lock, so the values read above are written back as they are.
	// send_attempts is also written by the worker and is only reset here.
	_, err = db.Exec(ctx, `update wallets set
			last_lt = $2,
			deleted_lt = $3,
			send_attempts = case when $4 then 0 else send_attempts end,
			verified_lt = $5,
			replay_until_lt = case when replay_until_lt <= $5 then null else replay_until_lt end,
			verified_hash = $6,
			verified_mc_seqno = $7,
			verified_deleted = $8,
			chain_from_first = $9
		where address = $1`,
		t.Account.Bytes(), lastLT, deletedLT, resetAttempts,
		verifiedLT, verifiedHash, verifiedMc, verifiedDelete, fromFirst)
	if err != nil {
		return Result{}, fmt.Errorf("update wallet: %w", err)
	}
	return res, nil
}

func deref(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

var zeroHash [32]byte

// continuesChain checks a transaction newer than the
// verified position.
func continuesChain(t *Tx, w walletRow) bool {
	if w.fromFirst {
		return true
	}
	if w.verifiedLT != nil && t.PrevLT == *w.verifiedLT && string(t.PrevHash[:]) == string(w.verifiedHash) {
		return true
	}
	// Re-created in a later block: references are reset. An empty chain of
	// a new address counts as "after deletion". This holds only while every
	// applied transaction is verified: with a gap behind the verified
	// position, reset references say nothing about what is missing, and the
	// gap stays reported until the wallet is read again (ForgetUnverified).
	return w.verifiedDelete && w.lastLT <= deref(w.verifiedLT) && t.PrevLT == 0 && t.PrevHash == zeroHash
}

// ForgetUnverified prepares the wallets with a broken chain for a new
// subscription that reads them again from their verified position: last_lt
// returns to it, and the transactions after it are checked in order as they
// arrive. Recorded payments stay; they are unique by transaction hash. The
// caller holds the lock (Lock).
func ForgetUnverified(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `update wallets set replay_until_lt = greatest(replay_until_lt, last_lt),
		last_lt = coalesce(verified_lt, 0)
		where last_lt > coalesce(verified_lt, 0)`)
	if err != nil {
		return fmt.Errorf("reset unverified transactions: %w", err)
	}
	return nil
}

func isManaged(ctx context.Context, db pgx.Tx, a tonaddr.Address) (bool, error) {
	var ok bool
	err := db.QueryRow(ctx, "select exists (select 1 from wallets where address = $1)", a.Bytes()).Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("check sender: %w", err)
	}
	return ok, nil
}

// classifyDeposit classifies deposit transactions. The account state after the
// transaction does not matter: anyone may deploy a deposit.
func classifyDeposit(t *Tx, hot tonaddr.Address, fromManaged bool) (Kind, string) {
	in := t.In
	switch {
	case in == nil:
		return KindAnomaly, "deposit transaction without an inbound message"
	case in.External:
		if bad := firstNotTo(t.Out, hot); bad != "" {
			return KindAnomaly, "deposit sent a transfer not to hot: " + bad
		}
		return KindSweep, ""
	case in.Bounced:
		return KindAnomaly, "bounced message returned to a deposit"
	case len(t.Out) > 0:
		if allBounces(t.Out) {
			return KindRejected, ""
		}
		return KindAnomaly, "deposit sent a message on an internal message"
	case fromManaged:
		return KindAnomaly, "transfer to a deposit from a managed wallet"
	case in.Value.Sign() == 0:
		return KindIgnored, ""
	default:
		return KindPayment, ""
	}
}

// classifyHot classifies hot wallet transactions.
func classifyHot(t *Tx, cold tonaddr.Address) (Kind, string) {
	in := t.In
	switch {
	case in == nil:
		return KindAnomaly, "hot transaction without an inbound message"
	case in.External:
		if bad := firstNotTo(t.Out, cold); bad != "" {
			return KindAnomaly, "hot sent a transfer not to cold: " + bad
		}
		return KindWithdrawal, ""
	case len(t.Out) == 0 || allBounces(t.Out):
		return KindIgnored, ""
	default:
		return KindAnomaly, "hot sent a message on an internal message"
	}
}

func firstNotTo(out []Msg, dst tonaddr.Address) string {
	for _, m := range out {
		if m.Destination == nil {
			return "external out message"
		}
		if *m.Destination != dst {
			return m.Destination.Raw()
		}
	}
	return ""
}

func allBounces(out []Msg) bool {
	for _, m := range out {
		if !m.Bounced {
			return false
		}
	}
	return true
}

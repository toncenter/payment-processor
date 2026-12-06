// Package issue gives out deposit addresses and keeps the working
// subscription of ton-webhooks in step with them.
//
// An address is a row of wallets with the next subwallet_id. It is returned
// to the consumer only after ton-webhooks accepted it into the working
// subscription, so every transaction after that moment is delivered.
// The subscription is therefore the second copy of the list of
// issued addresses, which Recover uses after a database restore.
package issue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
)

// AssetTON is the only asset of V1.
const AssetTON = "TON"

// RecoverSearchLimit is how many subwallet_id after the largest stored one
// Recover tries.
const RecoverSearchLimit = 100_000

var (
	// ErrUnsupportedAsset is a request for an asset other than TON.
	ErrUnsupportedAsset = errors.New("unsupported asset")
	// ErrBlocked means new addresses must not be issued: the subscription
	// has more addresses than the database (it was restored from a backup and
	// recover-addresses has not run yet), or a start-up check found that the
	// seed does not match the database.
	ErrBlocked = errors.New("issuance of new addresses is blocked, see /v1/status")
)

// UnavailableError means the address could not be added to the subscription;
// a retry returns the same address.
type UnavailableError struct{ Err error }

func (e *UnavailableError) Error() string { return "subscription unavailable: " + e.Err.Error() }
func (e *UnavailableError) Unwrap() error { return e.Err }

// Subscriptions is the part of the ton-webhooks client the issuer uses.
type Subscriptions interface {
	AddAddresses(ctx context.Context, id string, addrs []tonaddr.Address) error
}

// Issuer issues addresses for one working subscription.
type Issuer struct {
	db             *pgxpool.Pool
	wallets        *wallet.Wallets
	subs           Subscriptions
	subscriptionID string
	log            *slog.Logger

	blocked       atomic.Bool
	stopped       atomic.Bool
	quotaExceeded atomic.Bool
}

// New returns the issuer of the working subscription.
func New(db *pgxpool.Pool, w *wallet.Wallets, subs Subscriptions, subscriptionID string, log *slog.Logger) *Issuer {
	return &Issuer{db: db, wallets: w, subs: subs, subscriptionID: subscriptionID, log: log}
}

// SetBlocked blocks or allows issuance because of the subscription address
// count. The worker calls it after every poll of the subscription.
func (i *Issuer) SetBlocked(v bool) { i.blocked.Store(v) }

// Blocked reports whether SetBlocked blocks issuance.
func (i *Issuer) Blocked() bool { return i.blocked.Load() }

// Stop blocks issuance of new addresses for the life of the process: a
// start-up check failed, so an address derived now may not be the
// deployment's.
func (i *Issuer) Stop() { i.stopped.Store(true) }

// QuotaExceeded reports whether the last address change was refused with
// limit_exceeded.
func (i *Issuer) QuotaExceeded() bool { return i.quotaExceeded.Load() }

// Issue returns the primary deposit address of the user, creating it and
// adding it to the working subscription when needed.
func (i *Issuer) Issue(ctx context.Context, userID, asset string) (tonaddr.Address, error) {
	if asset != AssetTON {
		return tonaddr.Address{}, ErrUnsupportedAsset
	}
	if userID == "" {
		return tonaddr.Address{}, errors.New("empty user_id")
	}
	addr, subscribed, found, err := i.primary(ctx, i.db, userID)
	if err != nil {
		return tonaddr.Address{}, err
	}
	if found && subscribed {
		return addr, nil
	}
	// Only new work is blocked: an address that is already in the working
	// subscription stays available to its user.
	if i.blocked.Load() || i.stopped.Load() {
		return tonaddr.Address{}, ErrBlocked
	}
	if !found {
		if addr, subscribed, err = i.create(ctx, userID); err != nil {
			return tonaddr.Address{}, err
		}
	}
	if !subscribed {
		if err := i.subscribe(ctx, []tonaddr.Address{addr}); err != nil {
			return tonaddr.Address{}, &UnavailableError{Err: err}
		}
	}
	return addr, nil
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// primary returns the earliest address of the user  and whether
// it is in the working subscription.
func (i *Issuer) primary(ctx context.Context, q querier, userID string) (addr tonaddr.Address, subscribed, found bool, err error) {
	var raw []byte
	err = q.QueryRow(ctx, `select address, subscribed_to is not distinct from $2::uuid
		from wallets where role = 'deposit' and user_id = $1 and asset = $3
		order by created_at, subwallet_id limit 1`, userID, i.subscriptionID, AssetTON).Scan(&raw, &subscribed)
	if errors.Is(err, pgx.ErrNoRows) {
		return tonaddr.Address{}, false, false, nil
	}
	if err != nil {
		return tonaddr.Address{}, false, false, fmt.Errorf("read deposit address: %w", err)
	}
	if addr, err = tonaddr.FromBytes(raw); err != nil {
		return tonaddr.Address{}, false, false, err
	}
	return addr, subscribed, true, nil
}

// create inserts the address of the user with the next subwallet_id. The
// issue lock makes concurrent requests of one user agree on one address.
func (i *Issuer) create(ctx context.Context, userID string) (addr tonaddr.Address, subscribed bool, err error) {
	err = pgx.BeginFunc(ctx, i.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", store.LockIssue); err != nil {
			return err
		}
		a, sub, found, err := i.primary(ctx, tx, userID)
		if err != nil {
			return err
		}
		if found {
			addr, subscribed = a, sub
			return nil
		}
		id, err := nextSubwalletID(ctx, tx)
		if err != nil {
			return err
		}
		if a, err = i.wallets.Deposit(id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `insert into wallets (address, role, subwallet_id, user_id, asset)
			values ($1, 'deposit', $2, $3, $4)`, a.Bytes(), int64(id), userID, AssetTON); err != nil {
			return err
		}
		addr = a
		return nil
	})
	if err != nil {
		return tonaddr.Address{}, false, fmt.Errorf("create deposit address: %w", err)
	}
	return addr, subscribed, nil
}

// nextSubwalletID reserves the next number in this transaction. The caller
// holds the issue lock. The persisted floor also protects numbers without rows.
func nextSubwalletID(ctx context.Context, tx pgx.Tx) (uint32, error) {
	var next int64
	if err := tx.QueryRow(ctx, `select greatest(
		(select coalesce(max(subwallet_id), 0) from wallets where role = 'deposit'),
		last_subwallet_id
	) + 1 from wallet_allocator where singleton`).Scan(&next); err != nil {
		return 0, err
	}
	if next > math.MaxUint32 {
		return 0, errors.New("subwallet_id space is exhausted")
	}
	if _, err := tx.Exec(ctx, "update wallet_allocator set last_subwallet_id=$1 where singleton", next); err != nil {
		return 0, err
	}
	return uint32(next), nil
}

// subscribe adds addresses to the working subscription and records it.
func (i *Issuer) subscribe(ctx context.Context, addrs []tonaddr.Address) error {
	if err := i.subs.AddAddresses(ctx, i.subscriptionID, addrs); err != nil {
		if subscriptions.IsLimitExceeded(err) {
			if !i.quotaExceeded.Swap(true) {
				i.log.Error("address quota of the ton-webhooks account is exhausted", "err", err)
			}
		}
		return err
	}
	i.quotaExceeded.Store(false)
	raw := make([][]byte, len(addrs))
	for n, a := range addrs {
		raw[n] = a.Bytes()
	}
	if _, err := i.db.Exec(ctx, "update wallets set subscribed_to = $1 where address = any($2)", i.subscriptionID, raw); err != nil {
		// The addresses are in the subscription; the next Sync or request
		// adds them again, which is not an error, and records it.
		return fmt.Errorf("record subscribed addresses: %w", err)
	}
	return nil
}

// Sync adds to the working subscription every address that is not in it yet:
// all of them after the subscription was replaced, none on a usual restart.
// It returns the number of addresses added.
func (i *Issuer) Sync(ctx context.Context) (int, error) {
	added := 0
	for {
		rows, err := i.db.Query(ctx, `select address from wallets
			where subscribed_to is distinct from $1::uuid order by address limit $2`,
			i.subscriptionID, subscriptions.MaxAddressesPerRequest)
		if err != nil {
			return added, fmt.Errorf("read addresses to subscribe: %w", err)
		}
		raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		if err != nil {
			return added, fmt.Errorf("read addresses to subscribe: %w", err)
		}
		if len(raws) == 0 {
			return added, nil
		}
		addrs := make([]tonaddr.Address, len(raws))
		for n, raw := range raws {
			if addrs[n], err = tonaddr.FromBytes(raw); err != nil {
				return added, err
			}
		}
		if err := i.subscribe(ctx, addrs); err != nil {
			return added, err
		}
		added += len(addrs)
	}
}

// Lister is the part of the ton-webhooks client Recover uses.
type Lister interface {
	ListAddresses(ctx context.Context, id string) ([]tonaddr.Address, error)
}

// Recover restores addresses lost by a database restore. It reads
// the addresses of the subscription that was the working one before the
// restore and, for each address missing in wallets, finds its subwallet_id
// among the limit numbers after the largest stored one. The rows get an
// empty user_id and chain_from_first. If any address is not found, nothing
// is written.
func Recover(ctx context.Context, db *pgxpool.Pool, w *wallet.Wallets, subs Lister, subscriptionID string, limit int) (int, error) {
	listed, err := subs.ListAddresses(ctx, subscriptionID)
	if err != nil {
		return 0, err
	}
	recovered := 0
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", store.LockIssue); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "select address from wallets")
		if err != nil {
			return err
		}
		known, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		if err != nil {
			return err
		}
		missing := map[tonaddr.Address]bool{}
		for _, a := range listed {
			missing[a] = true
		}
		for _, raw := range known {
			a, err := tonaddr.FromBytes(raw)
			if err != nil {
				return err
			}
			delete(missing, a)
		}
		// The hot wallet is in the subscription but is not a deposit.
		delete(missing, w.Hot())
		if len(missing) == 0 {
			return nil
		}
		first, err := nextSubwalletID(ctx, tx)
		if err != nil {
			return err
		}
		for n := 0; n < limit && len(missing) > 0; n++ {
			id := uint64(first) + uint64(n)
			if id > math.MaxUint32 {
				break
			}
			addr, err := w.Deposit(uint32(id))
			if err != nil {
				return err
			}
			if !missing[addr] {
				continue
			}
			delete(missing, addr)
			if _, err := tx.Exec(ctx, `insert into wallets
					(address, role, subwallet_id, asset, subscribed_to, chain_from_first)
				values ($1, 'deposit', $2, $3, $4, true)`,
				addr.Bytes(), int64(id), AssetTON, subscriptionID); err != nil {
				return err
			}
			recovered++
		}
		if len(missing) > 0 {
			for a := range missing {
				return fmt.Errorf("%d addresses of subscription %s are not among %d subwallet_id after %d, for example %s; nothing is written",
					len(missing), subscriptionID, limit, first-1, a.Raw())
			}
		}
		_, err = tx.Exec(ctx, `update wallet_allocator set last_subwallet_id=greatest(last_subwallet_id,
			(select coalesce(max(subwallet_id), 0) from wallets where role='deposit')) where singleton`)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("recover addresses: %w", err)
	}
	return recovered, nil
}

package status

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/subscriptions"
)

// ReadSubscription samples local membership before the remote request and
// saves the recovery bound. The issuer adds an address remotely before marking
// it subscribed in the database.
func ReadSubscription(ctx context.Context, db *pgxpool.Pool, id string,
	get func(context.Context, string) (*subscriptions.Subscription, error)) (Poll, error) {
	var p Poll
	var wallets, subscribed int64
	var coverage *int32
	err := db.QueryRow(ctx, `select count(*), count(*) filter (where subscribed_to = $1::uuid),
		(select coverage_mc_seqno from progress where subscription_id = $1)
		from wallets`, id).Scan(&wallets, &subscribed, &coverage)
	if err != nil {
		return p, fmt.Errorf("read subscription coverage: %w", err)
	}
	s, err := get(ctx, id)
	if err != nil {
		return p, err
	}
	p.Sub, p.MissingAddresses = s, max(subscribed-s.AddressCount, 0)
	switch {
	case p.MissingAddresses > 0:
		// Freeze the checkpoint sampled before GET, even if a concurrent
		// poll completed first. A legacy DB can record a gap before its
		// first verified start binds its network.
		from := s.StartMcSeqno
		if coverage != nil {
			from = *coverage
		}
		_, err = db.Exec(ctx, `update progress set missing_from_mc_seqno = $3
			where subscription_id = $1 and (network = $2 or network is null)
			and (missing_from_mc_seqno is null or missing_from_mc_seqno > $3)`, s.ID, s.Network, from)
	case subscribed == wallets && subscribed == s.AddressCount:
		// Replay the checkpoint block inclusively, even if it was partial.
		// A newly issued address may have masked a loss during the GET.
		block := max(s.StartMcSeqno, s.Delivery.Position.McSeqno)
		// A subscription that has acknowledged a batch absent from a
		// restored database cannot establish a new checkpoint for it.
		_, err = db.Exec(ctx, `update progress set coverage_mc_seqno = $3
			where subscription_id = $1 and network = $2 and missing_from_mc_seqno is null
			and (coverage_mc_seqno is null or coverage_mc_seqno < $3)
			and (select count(*) from wallets) = $4
			and ($5::timestamptz is null or last_batch_at >= $5 - $6::interval)`,
			s.ID, s.Network, block, wallets, s.Delivery.LastSuccessAt, RestoreTolerance)
	}
	if err != nil {
		return p, fmt.Errorf("save subscription coverage: %w", err)
	}
	return p, nil
}

package store_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/testdb"
)

func TestSendReservationSurvivesRestartAndHasOneWinner(t *testing.T) {
	ctx := context.Background()
	db := testdb.Pool(t)
	if _, err := store.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	address := make([]byte, 33)
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := db.Exec(ctx, `insert into wallets (address, role, subwallet_id, asset, send_until, send_attempts)
		values ($1, 'deposit', 1, 'TON', $2, 2)`, address, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.ReserveSend(ctx, db, address, 2, now, now.Add(2*time.Minute)); err != nil || ok {
		t.Fatalf("unexpired reservation released: %v, %v", ok, err)
	}
	var winners atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			ok, err := store.ReserveSend(ctx, db, address, 2, now.Add(time.Minute), now.Add(2*time.Minute))
			if err != nil {
				t.Error(err)
			}
			if ok {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("%d workers reserved the same attempt", winners.Load())
	}
	if ok, err := store.ReserveSend(ctx, db, address, 2, now.Add(3*time.Minute), now.Add(4*time.Minute)); err != nil || ok {
		t.Fatalf("stale attempt reused: %v, %v", ok, err)
	}
}

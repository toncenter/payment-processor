package issue_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"encoding/json"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/issue"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/testdb"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
)

const subID = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10"

func setup(t *testing.T) (*pgxpool.Pool, *wallet.Wallets, *testsub.Server, *subscriptions.Client) {
	t.Helper()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../wallet/testdata/deposit_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Seed string `json:"seed"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	var cold tonaddr.Address
	cold.Account[0] = 0xC0
	w, err := wallet.New(v.Seed, false, cold)
	if err != nil {
		t.Fatal(err)
	}
	srv := testsub.New(t)
	srv.Create(subID, 1000)
	return pool, w, srv, subscriptions.New(srv.URL(), testsub.APIKey)
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// Reserved numbers must remain unavailable even when no wallet row uses them.
func TestIssuancePreservesReservedSubwalletFloor(t *testing.T) {
	ctx := context.Background()
	pool, w, srv, client := setup(t)
	if _, err := pool.Exec(ctx, "update wallet_allocator set last_subwallet_id=1000"); err != nil {
		t.Fatal(err)
	}
	// Opening an initialized database must preserve the allocation floor.
	if applied, err := store.Migrate(ctx, pool); err != nil || len(applied) != 0 {
		t.Fatalf("reopen applied %v: %v", applied, err)
	}
	iss := issue.New(pool, w, client, subID, discard)
	got, err := iss.Issue(ctx, "new-user", "TON")
	if err != nil {
		t.Fatal(err)
	}
	want, err := w.Deposit(1001)
	if err != nil || got != want {
		t.Fatalf("address %v, want %v: %v", got, want, err)
	}
	if again, err := iss.Issue(ctx, "new-user", "TON"); err != nil || again != got || len(srv.Addresses(subID)) != 1 {
		t.Fatalf("repeated issue changed address or subscription: %v", err)
	}
	if _, err := pool.Exec(ctx, "delete from wallets where address=$1", got.Bytes()); err != nil {
		t.Fatal(err)
	}
	next, err := iss.Issue(ctx, "another-user", "TON")
	if err != nil {
		t.Fatal(err)
	}
	want, err = w.Deposit(1002)
	if err != nil || next != want {
		t.Fatalf("reserved number reused after deleting a row: %v", err)
	}
}

func TestExhaustedAllocatorDoesNotWrap(t *testing.T) {
	ctx := context.Background()
	pool, w, srv, client := setup(t)
	if _, err := pool.Exec(ctx, "update wallet_allocator set last_subwallet_id=4294967295"); err != nil {
		t.Fatal(err)
	}
	if _, err := issue.New(pool, w, client, subID, discard).Issue(ctx, "new-user", "TON"); err == nil || !strings.Contains(err.Error(), "exhausted") {
		t.Fatalf("exhausted counter accepted: %v", err)
	}
	if len(srv.Addresses(subID)) != 0 {
		t.Fatal("address registered despite exhausted allocator")
	}
}

// A start with 25 000 addresses and an empty subscription adds
// all of them in requests of at most 10 000 addresses.
func TestSyncAddsEveryAddressInBoundedRequests(t *testing.T) {
	ctx := context.Background()
	pool, w, srv, client := setup(t)
	const n = 25000
	if _, err := pool.Exec(ctx, `insert into wallets (address, role, subwallet_id, user_id, asset)
		select '\x00'::bytea || sha256(i::text::bytea), 'deposit', i, 'user-' || i, 'TON'
		from generate_series(1, $1) i`, n); err != nil {
		t.Fatal(err)
	}
	iss := issue.New(pool, w, client, subID, discard)

	// A failure in the middle leaves the rest for the next pass.
	srv.FailNextPatches(1)
	if _, err := iss.Sync(ctx); err == nil {
		t.Fatal("Sync succeeded although the API failed")
	}
	added, err := iss.Sync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if added != n || len(srv.Addresses(subID)) != n {
		t.Fatalf("added %d, subscription has %d, want %d", added, len(srv.Addresses(subID)), n)
	}
	for _, size := range srv.PatchSizes() {
		if size > subscriptions.MaxAddressesPerRequest {
			t.Fatalf("a request with %d addresses", size)
		}
	}
	if len(srv.PatchSizes()) != 3 {
		t.Fatalf("requests %v, want three", srv.PatchSizes())
	}
	var left int
	if err := pool.QueryRow(ctx, "select count(*) from wallets where subscribed_to is distinct from $1::uuid", subID).Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d addresses not recorded as subscribed: %v", left, err)
	}
	// A usual restart adds nothing.
	if added, err := iss.Sync(ctx); err != nil || added != 0 || len(srv.PatchSizes()) != 3 {
		t.Fatalf("second Sync added %d: %v", added, err)
	}

	// After the subscription is replaced all addresses go to the new one.
	const other = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a11"
	srv.Create(other, 2000)
	if added, err := issue.New(pool, w, client, other, discard).Sync(ctx); err != nil || added != n || len(srv.Addresses(other)) != n {
		t.Fatalf("Sync to a new subscription added %d: %v", added, err)
	}
}

// recover-addresses fails and writes nothing if an
// address of the subscription is not within the given number of subwallet_id.
func TestRecoverSearchLimit(t *testing.T) {
	ctx := context.Background()
	pool, w, srv, client := setup(t)
	iss := issue.New(pool, w, client, subID, discard)
	if _, err := iss.Issue(ctx, "user-1", issue.AssetTON); err != nil {
		t.Fatal(err)
	}
	// Issued after the backup: subwallet_id 2, 3 and 9.
	var lost []tonaddr.Address
	for _, id := range []uint32{2, 3, 9} {
		a, err := w.Deposit(id)
		if err != nil {
			t.Fatal(err)
		}
		srv.AddAddress(subID, a)
		lost = append(lost, a)
	}
	srv.AddAddress(subID, w.Hot())

	count := func() (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, "select count(*) from wallets").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	n, err := issue.Recover(ctx, pool, w, client, subID, 5)
	if err == nil || !strings.Contains(err.Error(), lost[2].Raw()) {
		t.Fatalf("Recover with a short limit = %d, %v; want an error naming the address", n, err)
	}
	if count() != 1 {
		t.Fatalf("%d wallets after a failed Recover, want 1", count())
	}

	if n, err = issue.Recover(ctx, pool, w, client, subID, 100); err != nil || n != 3 {
		t.Fatalf("Recover = %d, %v; want 3", n, err)
	}
	rows, err := pool.Query(ctx, `select subwallet_id from wallets
		where user_id is null and chain_from_first and subscribed_to = $1::uuid order by subwallet_id`, subID)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if len(ids) != 3 || ids[0] != 2 || ids[1] != 3 || ids[2] != 9 {
		t.Fatalf("recovered subwallet_id %v, want [2 3 9]", ids)
	}
	// Idempotent, and the next address continues after the recovered ones.
	if n, err = issue.Recover(ctx, pool, w, client, subID, 100); err != nil || n != 0 {
		t.Fatalf("second Recover = %d, %v", n, err)
	}
	next, err := iss.Issue(ctx, "user-2", issue.AssetTON)
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := w.Deposit(10); next != want {
		t.Fatalf("the next address is not subwallet_id 10")
	}
}

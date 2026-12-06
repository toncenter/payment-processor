package store_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/testdb"
)

func TestMigrateEmptyDatabase(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)

	applied, err := store.Migrate(ctx, pool)
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if len(applied) == 0 || applied[0] != "0001_initial.sql" {
		t.Fatalf("applied = %v", applied)
	}
	for _, table := range []string{"wallets", "payments", "progress", "wallet_allocator"} {
		var ok bool
		if err := pool.QueryRow(ctx, "select to_regclass($1) is not null", table).Scan(&ok); err != nil || !ok {
			t.Errorf("table %s missing (err %v)", table, err)
		}
	}

	again, err := store.Migrate(ctx, pool)
	if err != nil || len(again) != 0 {
		t.Fatalf("second Migrate = %v, %v; want nothing applied", again, err)
	}
}

func TestConcurrentMigrate(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)

	var wg sync.WaitGroup
	results := make([][]string, 4)
	errs := make([]error, 4)
	for i := range results {
		wg.Go(func() { results[i], errs[i] = store.Migrate(ctx, pool) })
	}
	wg.Wait()
	total := 0
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("Migrate %d: %v", i, errs[i])
		}
		total += len(results[i])
	}
	var n int
	if err := pool.QueryRow(ctx, "select count(*) from schema_migrations").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if total != n {
		t.Errorf("migrations applied %d times in total, %d recorded", total, n)
	}
}

func TestRefusesUnknownMigration(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "insert into schema_migrations (version, name) values (9999, '9999_future.sql')"); err != nil {
		t.Fatal(err)
	}
	_, err := store.Migrate(ctx, pool)
	if err == nil || !strings.Contains(err.Error(), "9999") {
		t.Fatalf("Migrate error = %v, want refusal mentioning 9999", err)
	}
}

func TestRefusesDifferentSchemaWithSameVersion(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "update schema_migrations set name='0001_other.sql' where version=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx, pool); err == nil || !strings.Contains(err.Error(), "incompatible") {
		t.Fatalf("different schema accepted: %v", err)
	}
}

func TestSchemaConstraints(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	deposit := "'\\x00" + strings.Repeat("11", 32) + "'::bytea"
	hot := "'\\x00" + strings.Repeat("22", 32) + "'::bytea"
	mustExec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	mustFail := func(what, sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Errorf("%s: statement succeeded: %s", what, sql)
		}
	}

	mustExec("insert into wallets (address, role, subwallet_id, user_id, asset) values (" + deposit + ", 'deposit', 1, 'u1', 'TON')")
	mustExec("insert into wallets (address, role, asset) values (" + hot + ", 'hot', 'TON')")

	mustFail("reused subwallet_id",
		"insert into wallets (address, role, subwallet_id, user_id, asset) values ('\\x00"+strings.Repeat("33", 32)+"', 'deposit', 1, 'u2', 'TON')")
	mustFail("second hot wallet",
		"insert into wallets (address, role, asset) values ('\\x00"+strings.Repeat("44", 32)+"', 'hot', 'TON')")
	mustFail("deposit without subwallet_id",
		"insert into wallets (address, role, user_id, asset) values ('\\x00"+strings.Repeat("55", 32)+"', 'deposit', 'u3', 'TON')")
	mustFail("short address",
		"insert into wallets (address, role, subwallet_id, asset) values ('\\x00', 'deposit', 7, 'TON')")

	payment := "insert into payments (tx_hash, user_id, asset, deposit_address, amount, tx_time, lt) values ('\\x" +
		strings.Repeat("aa", 32) + "', 'u1', 'TON', " + deposit + ", %s, now(), 100)"
	mustFail("zero amount", strings.Replace(payment, "%s", "0", 1))
	mustExec(strings.Replace(payment, "%s", "1000000000", 1))
	mustFail("duplicate tx_hash", strings.Replace(payment, "%s", "5", 1))

	// feed entries are never changed or deleted.
	mustFail("update payment", "update payments set amount = 1")
	mustFail("delete payment", "delete from payments")
	mustFail("truncate payments", "truncate payments cascade")

	mustExec("insert into progress (subscription_id, mc_seqno) values (gen_random_uuid(), 1)")
	mustFail("second progress row", "insert into progress (subscription_id, mc_seqno, last_batch_at) values (gen_random_uuid(), 2, now())")
}

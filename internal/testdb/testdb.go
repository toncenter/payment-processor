// Package testdb gives integration tests a fresh PostgreSQL database.
//
// Tests run against the server in PP_TEST_DATABASE_URL (a role allowed to
// create databases). Without it they are skipped, unless
// PP_TEST_REQUIRE_DB=1 is set, as in CI, where they fail instead.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// URL creates an empty database, drops it when the test ends and returns its
// connection string.
func URL(t testing.TB) string {
	t.Helper()
	admin := os.Getenv("PP_TEST_DATABASE_URL")
	if admin == "" {
		if os.Getenv("PP_TEST_REQUIRE_DB") == "1" {
			t.Fatal("PP_TEST_DATABASE_URL is not set")
		}
		t.Skip("PP_TEST_DATABASE_URL is not set; skipping integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect to test server: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "pp_test_" + hex.EncodeToString(b)
	if _, err := conn.Exec(ctx, "create database "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, admin)
		if err != nil {
			t.Errorf("drop database %s: %v", name, err)
			return
		}
		defer func() { _ = conn.Close(ctx) }()
		if _, err := conn.Exec(ctx, "drop database if exists "+name+" with (force)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})

	u, err := url.Parse(admin)
	if err != nil {
		t.Fatalf("parse PP_TEST_DATABASE_URL: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

// Pool returns a pool connected to a fresh empty database.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), URL(t))
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

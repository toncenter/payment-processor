// Package store owns the PostgreSQL connection pool and the schema.
package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Advisory lock keys. Every key used by the service is declared here so that
// two parts of the service never share one by accident.
const (
	// LockMigrations serializes schema migrations between instances.
	LockMigrations int64 = 0x70700001
	// LockLedger serializes ledger.Apply.
	LockLedger int64 = 0x70700002
	// LockIssue serializes the assignment of subwallet_id.
	LockIssue int64 = 0x70700003
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Open creates a connection pool and checks that the database answers.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		// The error text of ParseConfig may contain the password.
		return nil, fmt.Errorf("parse database URL: invalid connection string")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	return pool, nil
}

type migration struct {
	version int
	name    string
	sql     string
}

func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, err
	}
	var ms []migration
	seen := map[int]string{}
	for _, e := range entries {
		name := e.Name()
		num, _, ok := strings.Cut(name, "_")
		v, err := strconv.Atoi(num)
		if !ok || err != nil || v <= 0 {
			return nil, fmt.Errorf("migration %s: name must be NNNN_description.sql", name)
		}
		if prev, dup := seen[v]; dup {
			return nil, fmt.Errorf("migrations %s and %s have the same version", prev, name)
		}
		seen[v] = name
		b, err := migrationsFS.ReadFile(path.Join("migrations", name))
		if err != nil {
			return nil, err
		}
		ms = append(ms, migration{version: v, name: name, sql: string(b)})
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].version < ms[j].version })
	return ms, nil
}

// Migrate applies pending migrations in one transaction under an advisory
// lock, so concurrently starting instances do not race. It returns the names
// of the applied migrations.
func Migrate(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	ms, err := loadMigrations()
	if err != nil {
		return nil, err
	}
	var applied []string
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", LockMigrations); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `create table if not exists schema_migrations (
			version    integer primary key,
			name       text not null,
			applied_at timestamptz not null default now()
		)`); err != nil {
			return err
		}
		done := map[int]string{}
		rows, err := tx.Query(ctx, "select version, name from schema_migrations order by version")
		if err != nil {
			return err
		}
		type recorded struct {
			Version int
			Name    string
		}
		versions, err := pgx.CollectRows(rows, pgx.RowToStructByPos[recorded])
		if err != nil {
			return err
		}
		for i, v := range versions {
			if i >= len(ms) || v.Version != ms[i].version || v.Name != ms[i].name {
				return fmt.Errorf("incompatible database migration %d (%s): this binary did not create it; run the binary version that matches the database", v.Version, v.Name)
			}
			done[v.Version] = v.Name
		}
		for _, m := range ms {
			if _, ok := done[m.version]; ok {
				continue
			}
			if _, err := tx.Exec(ctx, m.sql); err != nil {
				return fmt.Errorf("migration %s: %w", m.name, err)
			}
			if _, err := tx.Exec(ctx, "insert into schema_migrations (version, name) values ($1, $2)", m.version, m.name); err != nil {
				return err
			}
			applied = append(applied, m.name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return applied, nil
}

// EnsureHotWallet records the hot wallet derived from the seed if the
// deployment has none yet and returns the stored hot address. A stored
// address different from hot means the seed or the hot wallet parameters
// changed.
func EnsureHotWallet(ctx context.Context, pool *pgxpool.Pool, hot []byte) ([]byte, error) {
	if _, err := pool.Exec(ctx, `insert into wallets (address, role, asset) values ($1, 'hot', 'TON')
		on conflict do nothing`, hot); err != nil {
		return nil, fmt.Errorf("record hot wallet: %w", err)
	}
	var stored []byte
	if err := pool.QueryRow(ctx, "select address from wallets where role = 'hot'").Scan(&stored); err != nil {
		return nil, fmt.Errorf("read hot wallet: %w", err)
	}
	return stored, nil
}

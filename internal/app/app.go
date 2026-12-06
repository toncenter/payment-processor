// Package app wires the service from its configuration and implements the
// operator subcommands. The tests of this package
// run the same wiring against test doubles of ton-webhooks and the v3 API.
package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/toncenter/payment-processor/internal/api"
	"github.com/toncenter/payment-processor/internal/config"
	"github.com/toncenter/payment-processor/internal/httpserver"
	"github.com/toncenter/payment-processor/internal/indexer"
	"github.com/toncenter/payment-processor/internal/issue"
	"github.com/toncenter/payment-processor/internal/ledger"
	"github.com/toncenter/payment-processor/internal/metrics"
	"github.com/toncenter/payment-processor/internal/status"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/tonaddr"
	"github.com/toncenter/payment-processor/internal/wallet"
	"github.com/toncenter/payment-processor/internal/webhook"
	"github.com/toncenter/payment-processor/internal/worker"
)

// Options are the parts of the service that tests replace.
type Options struct {
	// Now is the clock; time.Now by default.
	Now func() time.Time
	// Registry collects the metrics; a new one by default.
	Registry *prometheus.Registry
	// Version is the build version for the metrics.
	Version string
}

// App is the started service: its two HTTP handlers and the worker.
type App struct {
	cfg *config.Config
	log *slog.Logger

	// Public serves POST /webhook, Private the consumer API and the
	// service methods.
	Public  http.Handler
	Private http.Handler
	Worker  *worker.Worker
	Wallets *wallet.Wallets
}

// New applies migrations, runs the start-up checks, reads the
// working subscription and brings progress in line with it. It returns a
// *worker.ConfigError when the configured subscription must not be used.
func New(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, log *slog.Logger, opts Options) (*App, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Registry == nil {
		opts.Registry = metrics.NewRegistry(opts.Version)
	}
	applied, err := store.Migrate(ctx, pool)
	if err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	if len(applied) > 0 {
		log.Info("migrations applied", "applied", applied)
	}

	testnet := cfg.Network == config.Testnet
	wallets, err := wallet.New(cfg.Seed.Value(), testnet, cfg.ColdWallet)
	if err != nil {
		return nil, err
	}
	sendBlocked, err := checkWallets(ctx, pool, wallets)
	if err != nil {
		return nil, err
	}
	if sendBlocked != "" {
		log.Error("sending and new addresses are blocked", "reason", sendBlocked)
	}
	flags := tonaddr.Flags{Testnet: testnet}
	log.Info("wallets", "hot", wallets.Hot().Friendly(flags), "cold", cfg.ColdWallet.Friendly(flags))

	subs := subscriptions.New(cfg.WebhooksAPIURL, cfg.WebhooksAPIToken.Value())
	issuer := issue.New(pool, wallets, subs, cfg.SubscriptionID, log)
	w := worker.New(worker.Config{
		SubscriptionID:           cfg.SubscriptionID,
		Network:                  string(cfg.Network),
		PollInterval:             cfg.SubscriptionPollInterval,
		HotCheckInterval:         cfg.HotCheckInterval,
		SendUntilMargin:          cfg.SendUntilMargin,
		MaxLagBlocks:             cfg.SubscriptionMaxLagBlocks,
		SweepMinBalance:          cfg.SweepMinBalance,
		HotWalletMinBalance:      cfg.HotWalletMinBalance,
		HotWalletResidualBalance: cfg.HotWalletResidualBalance,
		HotWalletMaxBalance:      cfg.HotWalletMaxBalance,
		ColdMinAmount:            cfg.ColdMinAmount,
		SendingEnabled:           cfg.SendingEnabled,
	}, pool, subs, indexer.New(cfg.IndexerAPIURL, cfg.IndexerAPIKey.Value()), wallets, issuer,
		worker.NewMetrics(opts.Registry), log, opts.Now, sendBlocked)
	// Before the webhook listener exists: see worker.Start.
	if err := w.Start(ctx); err != nil {
		return nil, err
	}

	receiver, err := webhook.New(webhook.Config{
		SubscriptionID: cfg.SubscriptionID,
		Network:        string(cfg.Network),
		Secret:         cfg.SubscriptionSecret.Value(),
		Tolerance:      cfg.WebhookTolerance,
		MaxBodyBytes:   cfg.WebhookMaxBodyBytes,
	}, pool, &ledger.Ledger{Hot: wallets.Hot(), Cold: cfg.ColdWallet}, webhook.NewMetrics(opts.Registry), log)
	if err != nil {
		return nil, err
	}
	consumer := api.New(pool, cfg.ConsumerToken.Value(), testnet, issuer, log)
	return &App{
		cfg: cfg, log: log, Worker: w, Wallets: wallets,
		Public: httpserver.Public(receiver),
		Private: httpserver.Private(pool, metrics.Handler(opts.Registry), consumer.Handler(),
			api.Status(w.Report, log), log),
	}, nil
}

// Run serves both listeners and runs the worker until ctx is cancelled or
// a listener fails; then it stops the worker and returns the error.
func (a *App) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.Worker.Run(ctx)
	}()
	err := httpserver.Run(ctx, a.log,
		httpserver.Listener{Name: "public", Addr: a.cfg.PublicListen, Handler: a.Public},
		httpserver.Listener{Name: "private", Addr: a.cfg.PrivateListen, Handler: a.Private},
	)
	cancel()
	<-done
	return err
}

// checkWallets checks that the hot wallet and every stored deposit address
// follow from the seed. A failure does not stop the service: it returns the
// reason that blocks sending and the issuance of new addresses.
func checkWallets(ctx context.Context, pool *pgxpool.Pool, w *wallet.Wallets) (string, error) {
	stored, err := store.EnsureHotWallet(ctx, pool, w.Hot().Bytes())
	if err != nil {
		return "", err
	}
	if !bytes.Equal(stored, w.Hot().Bytes()) {
		return "the hot wallet in the database does not match the seed", nil
	}
	rows, err := pool.Query(ctx, "select address, subwallet_id from wallets where role = 'deposit' order by subwallet_id")
	if err != nil {
		return "", fmt.Errorf("read deposit addresses: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var id int64
		if err := rows.Scan(&raw, &id); err != nil {
			return "", fmt.Errorf("read deposit addresses: %w", err)
		}
		derived, err := w.Deposit(uint32(id))
		if err != nil {
			return "", err
		}
		if !bytes.Equal(raw, derived.Bytes()) {
			return fmt.Sprintf("the deposit address with subwallet_id %d does not match the seed", id), nil
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("read deposit addresses: %w", err)
	}
	return "", nil
}

// Status implements the status subcommand: the report of GET /v1/status
// computed from the database and one request of the subscription resource.
// One request cannot tell whether head moves, so that check is left to the
// running service. If the subscriptions API does not answer, the database
// part is still printed: it holds the recovery position and max_seq needed
// after a database restore.
func Status(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, out io.Writer) error {
	now := time.Now()
	in := status.Inputs{
		SubscriptionID: cfg.SubscriptionID,
		Now:            now,
		Limits:         status.Limits{PollInterval: cfg.SubscriptionPollInterval, MaxLagBlocks: cfg.SubscriptionMaxLagBlocks},
		SkipHeadCheck:  true,
		SendingEnabled: cfg.SendingEnabled,
	}
	client := subscriptions.New(cfg.WebhooksAPIURL, cfg.WebhooksAPIToken.Value())
	poll, pollErr := status.ReadSubscription(ctx, pool, cfg.SubscriptionID, client.Get)
	if pollErr == nil {
		poll.At, poll.HeadChangedAt = now, now
		in.Poll = poll
	}
	report, err := status.Build(ctx, pool, in)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		return err
	}
	if pollErr != nil {
		return fmt.Errorf("the subscription was not read, the report has only the database part: %w", pollErr)
	}
	return nil
}

// RecoverAddresses implements the recover-addresses subcommand
// for the subscription that was the working one before the restore.
func RecoverAddresses(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, subscriptionID string) (int, error) {
	w, err := wallet.New(cfg.Seed.Value(), cfg.Network == config.Testnet, cfg.ColdWallet)
	if err != nil {
		return 0, err
	}
	subs := subscriptions.New(cfg.WebhooksAPIURL, cfg.WebhooksAPIToken.Value())
	return issue.Recover(ctx, pool, w, subs, subscriptionID, issue.RecoverSearchLimit)
}

// Command payment-processor is the service binary. Operator operations are
// subcommands of the same binary.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/app"
	"github.com/toncenter/payment-processor/internal/config"
	"github.com/toncenter/payment-processor/internal/store"
	"github.com/toncenter/payment-processor/internal/worker"
)

// version is set at build time with -ldflags "-X main.version=…".
var version = ""

const usage = `Usage: payment-processor <command>

Commands:
  serve               run the service; applies pending migrations first
  migrate             apply pending migrations and exit
  status              print the status report, the recovery position and max_seq
  recover-addresses [subscription-id]
                      restore addresses lost by a database restore from the
                      previous working subscription (PP_SUBSCRIPTION_ID by default)
  version             print the build version

Configuration is read from PP_* environment variables, see README.md.
Recovery procedures are in docs/operations.md.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd, rest := args[0], args[1:]

	switch cmd {
	case "version":
		fmt.Fprintln(stdout, buildVersion())
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	case "serve", "migrate", "status":
		if len(rest) != 0 {
			fmt.Fprintf(stderr, "%s takes no arguments\n\n%s", cmd, usage)
			return 2
		}
	case "recover-addresses":
		if len(rest) > 1 {
			fmt.Fprintf(stderr, "recover-addresses takes at most one argument\n\n%s", usage)
			return 2
		}
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", cmd, usage)
		return 2
	}

	cfg, err := config.FromEnv()
	if err != nil {
		fmt.Fprintf(stderr, "invalid configuration:\n")
		for _, e := range flatten(err) {
			fmt.Fprintf(stderr, "  %v\n", e)
		}
		return 2
	}
	log := newLogger(stderr, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL.Value())
	if err != nil {
		log.Error("exiting", "err", err)
		return 1
	}
	defer pool.Close()

	switch cmd {
	case "serve":
		err = serve(ctx, cfg, pool, log)
	default:
		err = operate(ctx, cmd, rest, cfg, pool, stdout)
	}
	var cfgErr *worker.ConfigError
	switch {
	case errors.As(err, &cfgErr):
		log.Error("exiting", "err", err)
		return 2
	case err != nil:
		log.Error("exiting", "err", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, log *slog.Logger) error {
	v := buildVersion()
	log.Info("starting", "version", v, "network", cfg.Network, "sending_enabled", cfg.SendingEnabled)
	a, err := app.New(ctx, cfg, pool, log, app.Options{Version: v})
	if err != nil {
		return err
	}
	return a.Run(ctx)
}

// operate runs an operator subcommand. Each one works with the
// database and the subscriptions API directly, so it is usable while the
// service is stopped.
func operate(ctx context.Context, cmd string, args []string, cfg *config.Config, pool *pgxpool.Pool, stdout io.Writer) error {
	applied, err := store.Migrate(ctx, pool)
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	switch cmd {
	case "migrate":
		fmt.Fprintf(stdout, "migrations applied: %v\n", applied)
	case "status":
		return app.Status(ctx, cfg, pool, stdout)
	case "recover-addresses":
		id := cfg.SubscriptionID
		if len(args) == 1 {
			id = args[0]
		}
		n, err := app.RecoverAddresses(ctx, cfg, pool, id)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "addresses recovered from subscription %s: %d\n", id, n)
	}
	return nil
}

func newLogger(w io.Writer, level string) *slog.Logger {
	var l slog.Level
	_ = l.UnmarshalText([]byte(level)) // validated by config
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: l}))
}

func buildVersion() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
	}
	return "dev"
}

func flatten(err error) []error {
	var j interface{ Unwrap() []error }
	if errors.As(err, &j) {
		return j.Unwrap()
	}
	return []error{err}
}

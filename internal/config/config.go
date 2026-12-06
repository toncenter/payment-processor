// Package config loads and validates the service configuration.
//
// Configuration comes from environment variables with the PP_ prefix.
// Every secret can be given either inline (PP_X) or as a path to a file
// (PP_X_FILE), for example a mounted secret; setting both is an error.
// Every error names the variable it is about.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// Network is the TON network of a deployment.
type Network string

const (
	Mainnet Network = "mainnet"
	Testnet Network = "testnet"
)

// Secret is a string that is never printed.
type Secret string

func (Secret) String() string   { return "[redacted]" }
func (Secret) GoString() string { return "[redacted]" }

// Value returns the secret itself.
func (s Secret) Value() string { return string(s) }

// Config is the validated configuration.
type Config struct {
	Network Network

	DatabaseURL Secret
	Seed        Secret

	// ColdWallet is the only destination of hot wallet withdrawals.
	ColdWallet tonaddr.Address

	WebhooksAPIURL      *url.URL
	WebhooksAPIToken    Secret
	SubscriptionID      string
	SubscriptionSecret  Secret // "whsec_…" as returned by ton-webhooks
	IndexerAPIURL       *url.URL
	IndexerAPIKey       Secret
	ConsumerToken       Secret
	PublicListen        string
	PrivateListen       string
	WebhookTolerance    time.Duration
	WebhookMaxBodyBytes int64

	// Amounts in nanoTON.
	SweepMinBalance          uint64
	HotWalletMinBalance      uint64
	HotWalletResidualBalance uint64
	HotWalletMaxBalance      uint64
	ColdMinAmount            uint64

	SendUntilMargin          time.Duration
	SubscriptionMaxLagBlocks uint32
	SubscriptionPollInterval time.Duration
	HotCheckInterval         time.Duration
	SendingEnabled           bool

	LogLevel string
}

// FromEnv loads the configuration from the process environment.
func FromEnv() (*Config, error) {
	return Load(os.LookupEnv, os.ReadFile)
}

// Load reads the configuration through lookup and readFile so that tests
// can supply their own environment.
func Load(lookup func(string) (string, bool), readFile func(string) ([]byte, error)) (*Config, error) {
	l := &loader{lookup: lookup, readFile: readFile}
	c := &Config{}

	c.Network = Network(l.required("PP_NETWORK"))
	if c.Network != "" && c.Network != Mainnet && c.Network != Testnet {
		l.fail("PP_NETWORK", "must be %q or %q", Mainnet, Testnet)
	}

	c.DatabaseURL = l.secret("PP_DATABASE_URL")
	c.Seed = l.secret("PP_SEED")

	if s := l.required("PP_COLD_WALLET_ADDRESS"); s != "" {
		c.ColdWallet = l.coldAddress("PP_COLD_WALLET_ADDRESS", s, c.Network)
	}

	c.WebhooksAPIURL = l.apiRoot("PP_WEBHOOKS_API_URL", "https://toncenter.com/api/webhooks/v1")
	c.WebhooksAPIToken = l.secret("PP_WEBHOOKS_API_TOKEN")
	// Lower case, as ton-webhooks and PostgreSQL print a UUID.
	c.SubscriptionID = strings.ToLower(l.required("PP_SUBSCRIPTION_ID"))
	if c.SubscriptionID != "" && !uuidRe.MatchString(c.SubscriptionID) {
		l.fail("PP_SUBSCRIPTION_ID", "must be a UUID")
	}
	c.SubscriptionSecret = l.secret("PP_SUBSCRIPTION_SECRET")
	if s := c.SubscriptionSecret.Value(); s != "" {
		// An empty or short key would let anyone sign a delivery.
		encoded, ok := strings.CutPrefix(s, "whsec_")
		key, err := base64.StdEncoding.DecodeString(encoded)
		if !ok || err != nil || len(key) < minSecretBytes {
			l.fail("PP_SUBSCRIPTION_SECRET", "must be whsec_ followed by a base64 key of at least %d bytes", minSecretBytes)
		}
	}
	c.IndexerAPIURL = l.apiRoot("PP_INDEXER_API_URL", "https://toncenter.com/api/v3")
	c.IndexerAPIKey = l.secret("PP_INDEXER_API_KEY")
	c.ConsumerToken = l.secret("PP_CONSUMER_TOKEN")
	if s := c.ConsumerToken.Value(); s != "" && len(s) < 32 {
		l.fail("PP_CONSUMER_TOKEN", "must be at least 32 characters")
	}

	c.PublicListen = l.optional("PP_PUBLIC_LISTEN", ":8080")
	c.PrivateListen = l.optional("PP_PRIVATE_LISTEN", "127.0.0.1:8081")
	if c.PublicListen == c.PrivateListen {
		l.fail("PP_PRIVATE_LISTEN", "must differ from PP_PUBLIC_LISTEN")
	}
	c.WebhookTolerance = l.duration("PP_WEBHOOK_TIMESTAMP_TOLERANCE", 5*time.Minute)
	c.WebhookMaxBodyBytes = int64(l.uint("PP_WEBHOOK_MAX_BODY_BYTES", 64<<20))

	// Default collection and withdrawal thresholds.
	c.SweepMinBalance = l.nano("PP_SWEEP_MIN_BALANCE_NANO", 100_000_000)
	c.HotWalletMinBalance = l.nano("PP_HOT_WALLET_MIN_BALANCE_NANO", 1_000_000_000)
	c.HotWalletResidualBalance = l.nano("PP_HOT_WALLET_RESIDUAL_BALANCE_NANO", 5_000_000_000)
	c.HotWalletMaxBalance = l.nano("PP_HOT_WALLET_MAX_BALANCE_NANO", 50_000_000_000)
	c.ColdMinAmount = l.nano("PP_COLD_MIN_AMOUNT_NANO", 10_000_000_000)
	l.checkThresholds(c)

	c.SendUntilMargin = l.duration("PP_SEND_UNTIL_MARGIN", 60*time.Second)
	// About two minutes of masterchain blocks at 0.4 s per block.
	c.SubscriptionMaxLagBlocks = uint32(l.uint("PP_SUBSCRIPTION_MAX_LAG_BLOCKS", 300))
	c.SubscriptionPollInterval = l.duration("PP_SUBSCRIPTION_POLL_INTERVAL", 10*time.Second)
	c.HotCheckInterval = l.duration("PP_HOT_CHECK_INTERVAL", time.Minute)
	c.SendingEnabled = l.bool("PP_SENDING_ENABLED", false)

	c.LogLevel = l.optional("PP_LOG_LEVEL", "info")
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		l.fail("PP_LOG_LEVEL", "must be one of debug, info, warn, error")
	}

	if err := errors.Join(l.errs...); err != nil {
		return nil, err
	}
	return c, nil
}

// minSecretBytes is the shortest signing key of the Standard Webhooks
// specification, as webhook.MinSecretBytes.
const minSecretBytes = 24

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// FieldError is a configuration error about one variable.
type FieldError struct {
	Field string
	Msg   string
}

func (e *FieldError) Error() string { return e.Field + ": " + e.Msg }

type loader struct {
	lookup   func(string) (string, bool)
	readFile func(string) ([]byte, error)
	errs     []error
}

func (l *loader) fail(field, format string, args ...any) {
	l.errs = append(l.errs, &FieldError{Field: field, Msg: fmt.Sprintf(format, args...)})
}

func (l *loader) get(name string) string {
	v, _ := l.lookup(name)
	return strings.TrimSpace(v)
}

func (l *loader) required(name string) string {
	v := l.get(name)
	if v == "" {
		l.fail(name, "is required")
	}
	return v
}

func (l *loader) optional(name, def string) string {
	if v := l.get(name); v != "" {
		return v
	}
	return def
}

// secret reads NAME or the file named by NAME_FILE.
func (l *loader) secret(name string) Secret {
	inline := l.get(name)
	path := l.get(name + "_FILE")
	switch {
	case inline != "" && path != "":
		l.fail(name, "set either %s or %s_FILE, not both", name, name)
		return ""
	case path != "":
		b, err := l.readFile(path)
		if err != nil {
			l.fail(name+"_FILE", "cannot read file: %v", err)
			return ""
		}
		v := strings.TrimSpace(string(b))
		if v == "" {
			l.fail(name+"_FILE", "file is empty")
		}
		return Secret(v)
	case inline != "":
		return Secret(inline)
	default:
		l.fail(name, "is required (or set %s_FILE)", name)
		return ""
	}
}

func (l *loader) url(name string) *url.URL {
	v := l.required(name)
	if v == "" {
		return nil
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		l.fail(name, "must be an absolute http(s) URL")
		return nil
	}
	return u
}

// apiRoot is the root of an API: the client appends method paths to it, so a
// URL of the host alone is always a mistake.
func (l *loader) apiRoot(name, example string) *url.URL {
	u := l.url(name)
	if u != nil && strings.Trim(u.Path, "/") == "" {
		l.fail(name, "must be the root of the API with its path, for example %s", example)
		return nil
	}
	return u
}

func (l *loader) duration(name string, def time.Duration) time.Duration {
	v := l.get(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		l.fail(name, "must be a positive duration such as 30s or 5m")
		return def
	}
	return d
}

func (l *loader) bool(name string, def bool) bool {
	v := l.get(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(name, "must be true or false")
		return def
	}
	return b
}

func (l *loader) uint(name string, def uint64) uint64 {
	v := l.get(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 63)
	if err != nil || n == 0 {
		l.fail(name, "must be a positive integer")
		return def
	}
	return n
}

// nano parses a positive amount in nanoTON. Amounts are integers in minimal
// units; decimal fractions are rejected rather than rounded.
func (l *loader) nano(name string, def uint64) uint64 {
	v := l.get(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 63)
	if err != nil || n == 0 {
		l.fail(name, "must be a positive integer amount in nanoTON")
		return 0
	}
	return n
}

// coldAddress enforces only the non-bounceable user-friendly form,
// with the testnet flag matching the network, in workchain 0.
func (l *loader) coldAddress(name, s string, network Network) tonaddr.Address {
	if strings.Contains(s, ":") {
		l.fail(name, "must be in user-friendly non-bounceable form (UQ… or 0Q…), not raw")
		return tonaddr.Address{}
	}
	a, f, err := tonaddr.ParseFriendly(s)
	if err != nil {
		l.fail(name, "%v", err)
		return tonaddr.Address{}
	}
	if f.Bounceable {
		l.fail(name, "bounceable form is not allowed, use the non-bounceable form (UQ… or 0Q…)")
	}
	switch {
	case network == Mainnet && f.Testnet:
		l.fail(name, "has the testnet flag in a mainnet deployment")
	case network == Testnet && !f.Testnet:
		l.fail(name, "has no testnet flag in a testnet deployment")
	}
	if a.Workchain != 0 {
		l.fail(name, "must be in workchain 0")
	}
	return a
}

// checkThresholds enforces min < residual < max, and a withdrawal
// triggered just above max is not below cold_min_amount. Only relations
// between values that were parsed successfully are checked.
func (l *loader) checkThresholds(c *Config) {
	min, res, max := c.HotWalletMinBalance, c.HotWalletResidualBalance, c.HotWalletMaxBalance
	if min != 0 && res != 0 && min >= res {
		l.fail("PP_HOT_WALLET_MIN_BALANCE_NANO", "must be less than PP_HOT_WALLET_RESIDUAL_BALANCE_NANO (%d >= %d)", min, res)
	}
	if res != 0 && max != 0 && res >= max {
		l.fail("PP_HOT_WALLET_RESIDUAL_BALANCE_NANO", "must be less than PP_HOT_WALLET_MAX_BALANCE_NANO (%d >= %d)", res, max)
	}
	if cold := c.ColdMinAmount; res != 0 && max != 0 && cold != 0 && res < max && cold > max-res {
		l.fail("PP_COLD_MIN_AMOUNT_NANO", "must not exceed PP_HOT_WALLET_MAX_BALANCE_NANO - PP_HOT_WALLET_RESIDUAL_BALANCE_NANO (%d > %d)", cold, max-res)
	}
}

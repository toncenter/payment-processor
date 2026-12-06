package config

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"
)

const (
	coldMainnet           = "UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEBI"
	coldMainnetBounceable = "EQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqB2N"
	coldTestnet           = "0QCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqPvC"
)

func validEnv() map[string]string {
	return map[string]string{
		"PP_NETWORK":             "mainnet",
		"PP_DATABASE_URL":        "postgres://pp:pp@localhost:5432/pp",
		"PP_SEED":                "word1 word2 word3",
		"PP_COLD_WALLET_ADDRESS": coldMainnet,
		"PP_WEBHOOKS_API_URL":    "https://webhooks.example/api/webhooks/v1",
		"PP_WEBHOOKS_API_TOKEN":  "token",
		"PP_SUBSCRIPTION_ID":     "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10",
		"PP_SUBSCRIPTION_SECRET": "whsec_Y29uZmlnLXRlc3Qtd2ViaG9vay1zZWNyZXQtMDAwMSE=",
		"PP_INDEXER_API_URL":     "https://indexer.example/api/v3",
		"PP_INDEXER_API_KEY":     "key",
		"PP_CONSUMER_TOKEN":      strings.Repeat("c", 32),
	}
}

func load(env map[string]string, files map[string]string) (*Config, error) {
	return Load(
		func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		func(p string) ([]byte, error) {
			if v, ok := files[p]; ok {
				return []byte(v), nil
			}
			return nil, fs.ErrNotExist
		},
	)
}

func TestValidConfigAndDefaults(t *testing.T) {
	c, err := load(validEnv(), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Network != Mainnet || c.ColdWallet.Raw() != "0:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8" {
		t.Errorf("unexpected config: %+v", c)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"PublicListen", c.PublicListen, ":8080"},
		{"PrivateListen", c.PrivateListen, "127.0.0.1:8081"},
		{"WebhookTolerance", c.WebhookTolerance, 5 * time.Minute},
		{"WebhookMaxBodyBytes", c.WebhookMaxBodyBytes, int64(64 << 20)},
		{"SendUntilMargin", c.SendUntilMargin, 60 * time.Second},
		{"SubscriptionPollInterval", c.SubscriptionPollInterval, 10 * time.Second},
		{"HotCheckInterval", c.HotCheckInterval, time.Minute},
		{"SendingEnabled", c.SendingEnabled, false},
		{"SubscriptionMaxLagBlocks", c.SubscriptionMaxLagBlocks, uint32(300)},
		{"SweepMinBalance", c.SweepMinBalance, uint64(100_000_000)},
		{"HotWalletMinBalance", c.HotWalletMinBalance, uint64(1_000_000_000)},
		{"HotWalletResidualBalance", c.HotWalletResidualBalance, uint64(5_000_000_000)},
		{"HotWalletMaxBalance", c.HotWalletMaxBalance, uint64(50_000_000_000)},
		{"ColdMinAmount", c.ColdMinAmount, uint64(10_000_000_000)},
	}
	for _, ch := range checks {
		if ch.got != ch.want {
			t.Errorf("%s = %v, want %v", ch.name, ch.got, ch.want)
		}
	}
}

func TestTestnetColdAddress(t *testing.T) {
	env := validEnv()
	env["PP_NETWORK"] = "testnet"
	env["PP_COLD_WALLET_ADDRESS"] = coldTestnet
	if _, err := load(env, nil); err != nil {
		t.Fatalf("Load: %v", err)
	}
	env["PP_COLD_WALLET_ADDRESS"] = coldMainnet
	expectFieldError(t, env, nil, "PP_COLD_WALLET_ADDRESS", "no testnet flag")
}

func TestRejected(t *testing.T) {
	cases := []struct {
		name  string
		edit  map[string]string
		field string
		msg   string
	}{
		{"min not below residual", map[string]string{"PP_HOT_WALLET_MIN_BALANCE_NANO": "5000000000"},
			"PP_HOT_WALLET_MIN_BALANCE_NANO", "less than PP_HOT_WALLET_RESIDUAL_BALANCE_NANO"},
		{"residual not below max", map[string]string{"PP_HOT_WALLET_RESIDUAL_BALANCE_NANO": "50000000000"},
			"PP_HOT_WALLET_RESIDUAL_BALANCE_NANO", "less than PP_HOT_WALLET_MAX_BALANCE_NANO"},
		{"cold minimum above max minus residual", map[string]string{"PP_COLD_MIN_AMOUNT_NANO": "45000000001"},
			"PP_COLD_MIN_AMOUNT_NANO", "must not exceed"},
		{"fractional amount", map[string]string{"PP_SWEEP_MIN_BALANCE_NANO": "0.5"},
			"PP_SWEEP_MIN_BALANCE_NANO", "integer"},
		{"zero amount", map[string]string{"PP_COLD_MIN_AMOUNT_NANO": "0"},
			"PP_COLD_MIN_AMOUNT_NANO", "positive"},
		{"bounceable cold", map[string]string{"PP_COLD_WALLET_ADDRESS": coldMainnetBounceable},
			"PP_COLD_WALLET_ADDRESS", "bounceable"},
		{"testnet cold in mainnet", map[string]string{"PP_COLD_WALLET_ADDRESS": coldTestnet},
			"PP_COLD_WALLET_ADDRESS", "testnet flag in a mainnet"},
		{"raw cold", map[string]string{"PP_COLD_WALLET_ADDRESS": "0:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8"},
			"PP_COLD_WALLET_ADDRESS", "user-friendly"},
		{"cold bad checksum", map[string]string{"PP_COLD_WALLET_ADDRESS": "UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEBJ"},
			"PP_COLD_WALLET_ADDRESS", "checksum"},
		{"empty seed", map[string]string{"PP_SEED": "   "},
			"PP_SEED", "required"},
		{"bad network", map[string]string{"PP_NETWORK": "devnet"},
			"PP_NETWORK", "mainnet"},
		{"bad subscription id", map[string]string{"PP_SUBSCRIPTION_ID": "sub-1"},
			"PP_SUBSCRIPTION_ID", "UUID"},
		{"bad subscription secret", map[string]string{"PP_SUBSCRIPTION_SECRET": "secret"},
			"PP_SUBSCRIPTION_SECRET", "whsec_"},
		// An empty key would let anyone sign a delivery.
		{"empty subscription key", map[string]string{"PP_SUBSCRIPTION_SECRET": "whsec_"},
			"PP_SUBSCRIPTION_SECRET", "at least 24 bytes"},
		{"short subscription key", map[string]string{"PP_SUBSCRIPTION_SECRET": "whsec_c2VjcmV0"},
			"PP_SUBSCRIPTION_SECRET", "at least 24 bytes"},
		{"subscription key not base64", map[string]string{"PP_SUBSCRIPTION_SECRET": "whsec_not base64!"},
			"PP_SUBSCRIPTION_SECRET", "base64"},
		{"short consumer token", map[string]string{"PP_CONSUMER_TOKEN": "short"},
			"PP_CONSUMER_TOKEN", "32"},
		{"bad url", map[string]string{"PP_INDEXER_API_URL": "indexer.example"},
			"PP_INDEXER_API_URL", "URL"},
		// The clients append method paths: the host alone is not an API root.
		{"v3 API URL without a path", map[string]string{"PP_INDEXER_API_URL": "https://toncenter.com"},
			"PP_INDEXER_API_URL", "https://toncenter.com/api/v3"},
		{"v3 API URL with an empty path", map[string]string{"PP_INDEXER_API_URL": "https://toncenter.com/"},
			"PP_INDEXER_API_URL", "root of the API"},
		{"webhooks API URL without a path", map[string]string{"PP_WEBHOOKS_API_URL": "https://toncenter.com"},
			"PP_WEBHOOKS_API_URL", "https://toncenter.com/api/webhooks/v1"},
		{"bad duration", map[string]string{"PP_SEND_UNTIL_MARGIN": "60"},
			"PP_SEND_UNTIL_MARGIN", "duration"},
		{"bad bool", map[string]string{"PP_SENDING_ENABLED": "yes please"},
			"PP_SENDING_ENABLED", "true or false"},
		{"same listeners", map[string]string{"PP_PUBLIC_LISTEN": ":9000", "PP_PRIVATE_LISTEN": ":9000"},
			"PP_PRIVATE_LISTEN", "differ"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := validEnv()
			for k, v := range c.edit {
				env[k] = v
			}
			expectFieldError(t, env, nil, c.field, c.msg)
		})
	}
}

func TestMissingRequired(t *testing.T) {
	for name := range validEnv() {
		t.Run(name, func(t *testing.T) {
			env := validEnv()
			delete(env, name)
			expectFieldError(t, env, nil, name, "required")
		})
	}
}

func TestSecretFromFile(t *testing.T) {
	env := validEnv()
	delete(env, "PP_SEED")
	env["PP_SEED_FILE"] = "/run/secrets/seed"
	c, err := load(env, map[string]string{"/run/secrets/seed": "alpha beta\n"})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Seed.Value() != "alpha beta" {
		t.Errorf("Seed = %q", c.Seed.Value())
	}

	expectFieldError(t, env, map[string]string{"/run/secrets/seed": "\n"}, "PP_SEED_FILE", "empty")
	expectFieldError(t, env, nil, "PP_SEED_FILE", "cannot read")

	env["PP_SEED"] = "inline"
	expectFieldError(t, env, map[string]string{"/run/secrets/seed": "x"}, "PP_SEED", "not both")
}

func TestSecretsAreNotPrinted(t *testing.T) {
	c, err := load(validEnv(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		out := fmt.Sprintf(format, c)
		for _, secret := range []string{"word1", "whsec_", "pp:pp@", strings.Repeat("c", 32)} {
			if strings.Contains(out, secret) {
				t.Errorf("%s output contains secret %q", format, secret)
			}
		}
	}
}

func expectFieldError(t *testing.T, env, files map[string]string, field, msg string) {
	t.Helper()
	_, err := load(env, files)
	if err == nil {
		t.Fatalf("Load succeeded, want error for %s", field)
	}
	var found bool
	for _, e := range unwrapAll(err) {
		var fe *FieldError
		if errors.As(e, &fe) && fe.Field == field && strings.Contains(fe.Msg, msg) {
			found = true
		}
	}
	if !found {
		t.Errorf("error %q does not contain %s: …%s…", err, field, msg)
	}
	if !strings.Contains(err.Error(), field+": ") {
		t.Errorf("error text %q does not name %s", err, field)
	}
}

func unwrapAll(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return j.Unwrap()
	}
	return []error{err}
}

// Package webhook receives ton-webhooks deliveries on POST /webhook.
//
// A delivery is verified with the Standard Webhooks library over the raw
// body, checked against the configured subscription, network and stream and
// applied in one SQL transaction under the ledger lock. 2xx is returned only
// after the commit. 5xx means an infrastructure error that a retry
// fixes; an event a retry would not fix is skipped, logged and remembered in
// progress.skipped_mc_seqno.
package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/toncenter/payment-processor/internal/ledger"
)

// Stream is the only event stream of the working subscription.
const Stream = "transactions"

// processTimeout bounds the work on one delivery; ton-webhooks gives up
// after 15 seconds.
const processTimeout = 12 * time.Second

// MaxConcurrent is the number of deliveries processed at once. The body is
// read before the signature can be checked, so this bounds the memory an
// unauthenticated sender can take. ton-webhooks delivers one batch at a time;
// the second slot leaves room for a retry that overlaps a slow attempt.
const MaxConcurrent = 2

// MinSecretBytes is the shortest accepted signing key, as in the Standard
// Webhooks specification. ton-webhooks issues 32-byte keys.
const MinSecretBytes = 24

// Config is the part of the service configuration the receiver needs.
type Config struct {
	SubscriptionID string
	Network        string
	// Secret is the "whsec_…" signing secret of the working subscription.
	Secret       string
	Tolerance    time.Duration
	MaxBodyBytes int64
}

// Handler serves POST /webhook.
type Handler struct {
	cfg     Config
	verify  *standardwebhooks.Webhook
	db      *pgxpool.Pool
	ledger  *ledger.Ledger
	log     *slog.Logger
	metrics *Metrics
	now     func() time.Time
	slots   chan struct{}
}

// New returns the receiver. The secret is validated here so that a bad
// configuration fails at start: an empty or short key would let anyone sign
// a delivery.
func New(cfg Config, db *pgxpool.Pool, l *ledger.Ledger, m *Metrics, log *slog.Logger) (*Handler, error) {
	key, err := secretKey(cfg.Secret)
	if err != nil {
		return nil, err
	}
	v, err := standardwebhooks.NewWebhookRaw(key)
	if err != nil {
		return nil, errors.New("invalid subscription secret")
	}
	return &Handler{cfg: cfg, verify: v, db: db, ledger: l, log: log, metrics: m, now: time.Now,
		slots: make(chan struct{}, MaxConcurrent)}, nil
}

// secretKey decodes a "whsec_…" secret into its signing key of at least
// MinSecretBytes.
func secretKey(secret string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(secret, "whsec_")
	if !ok {
		return nil, errors.New("subscription secret must start with whsec_")
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) < MinSecretBytes {
		return nil, fmt.Errorf("subscription secret must be whsec_ followed by a base64 key of at least %d bytes", MinSecretBytes)
	}
	return key, nil
}

// envelope is the part of a delivery body the receiver uses. webhook.test
// has neither range nor events.
type envelope struct {
	Type string `json:"type"`
	Data struct {
		SubscriptionID string `json:"subscription_id"`
		Network        string `json:"network"`
		Stream         string `json:"stream"`
		Range          struct {
			FromMcSeqno *int32 `json:"from_mc_seqno"`
			ToMcSeqno   *int32 `json:"to_mc_seqno"`
		} `json:"range"`
		Events []json.RawMessage `json:"events"`
	} `json:"data"`
}

type event struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Transaction json.RawMessage `json:"transaction"`
}

// applied is a transaction applied by the ledger.
type applied struct {
	ledger.Result
	account string
	eventID string
}

// skip is an event that is acknowledged without being applied.
type skip struct {
	reason string
	raw    json.RawMessage
	err    error
}

// Skip reasons (metric label values).
const (
	reasonUnknownWallet = "unknown_wallet"
	reasonUnparsable    = "unparsable"
	reasonNotFinal      = "not_final"
	reasonEnvelope      = "envelope"
)

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		// The body is not read; ton-webhooks retries a 5xx.
		h.metrics.batches.WithLabelValues("busy").Inc()
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	start := h.now()
	result := h.serve(w, r)
	h.metrics.batches.WithLabelValues(result).Inc()
	h.metrics.duration.Observe(time.Since(start).Seconds())
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request) string {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			h.log.Error("webhook body exceeds the limit", "limit", h.cfg.MaxBodyBytes, "webhook_id", r.Header.Get("webhook-id"))
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return "too_large"
		}
		http.Error(w, "read body", http.StatusBadRequest)
		return "read_error"
	}
	if err := h.authenticate(body, r.Header); err != nil {
		h.log.Warn("webhook rejected", "err", err, "webhook_id", r.Header.Get("webhook-id"))
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "unauthorized"
	}

	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return h.envelopeFailure(w, r, body, fmt.Errorf("envelope: %w", err))
	}
	if env.Type != "events.batch" && env.Type != "webhook.test" {
		return h.envelopeFailure(w, r, body, fmt.Errorf("envelope: unknown type %q", env.Type))
	}
	if env.Data.SubscriptionID != h.cfg.SubscriptionID || env.Data.Network != h.cfg.Network || env.Data.Stream != Stream {
		h.log.Warn("webhook for another subscription, network or stream",
			"subscription_id", env.Data.SubscriptionID, "network", env.Data.Network, "stream", env.Data.Stream)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "unauthorized"
	}
	if env.Type == "webhook.test" {
		w.WriteHeader(http.StatusNoContent)
		return "test"
	}
	if len(env.Data.Events) == 0 {
		return h.envelopeFailure(w, r, body, errors.New("envelope: no events"))
	}

	ctx, cancel := context.WithTimeout(r.Context(), processTimeout)
	defer cancel()
	from := env.Data.Range.FromMcSeqno
	results, skips, err := h.apply(ctx, env.Data.Events, from, env.Data.Range.ToMcSeqno)
	if err != nil {
		h.log.Error("webhook batch not applied", "err", err, "webhook_id", r.Header.Get("webhook-id"))
		http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
		return "error"
	}
	h.report(results, skips, from)
	w.WriteHeader(http.StatusNoContent)
	return "applied"
}

// authenticate checks the signature over the raw body and the
// timestamp tolerance of the configuration.
func (h *Handler) authenticate(body []byte, hdr http.Header) error {
	if err := h.verify.VerifyIgnoringTimestamp(body, hdr); err != nil {
		return fmt.Errorf("signature: %w", err)
	}
	ts, err := strconv.ParseInt(hdr.Get("webhook-timestamp"), 10, 64)
	if err != nil {
		return errors.New("invalid webhook-timestamp")
	}
	now := h.now()
	sent := time.Unix(ts, 0)
	if now.Sub(sent) > h.cfg.Tolerance || sent.Sub(now) > h.cfg.Tolerance {
		return fmt.Errorf("webhook-timestamp %d outside the tolerance %s", ts, h.cfg.Tolerance)
	}
	return nil
}

// envelopeFailure acknowledges a signed delivery whose envelope cannot be
// parsed. Its range is unknown, so the current progress.mc_seqno becomes the
// skipped block and does not move.
func (h *Handler) envelopeFailure(w http.ResponseWriter, r *http.Request, body []byte, cause error) string {
	prefix := body
	if len(prefix) > 512 {
		prefix = prefix[:512]
	}
	h.log.Error("webhook envelope skipped", "err", cause, "webhook_id", r.Header.Get("webhook-id"), "body_prefix", string(prefix))
	h.metrics.skipped.WithLabelValues(reasonEnvelope).Inc()
	ctx, cancel := context.WithTimeout(r.Context(), processTimeout)
	defer cancel()
	err := pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		if err := ledger.Lock(ctx, tx); err != nil {
			return err
		}
		return h.recordBatch(ctx, tx, nil, nil, true)
	})
	if err != nil {
		h.log.Error("webhook envelope skip not recorded", "err", err)
		http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
		return "error"
	}
	w.WriteHeader(http.StatusNoContent)
	return "envelope_skipped"
}

// apply applies the events of one batch and moves progress in one SQL
// transaction. from and to are the first and the last block of the batch
// (range.from_mc_seqno, range.to_mc_seqno).
func (h *Handler) apply(ctx context.Context, events []json.RawMessage, from, to *int32) ([]applied, []skip, error) {
	var results []applied
	var skips []skip
	err := pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		if err := ledger.Lock(ctx, tx); err != nil {
			return err
		}
		for _, raw := range events {
			res, sk, err := h.applyEvent(ctx, tx, raw)
			if err != nil {
				return err
			}
			if sk != nil {
				skips = append(skips, *sk)
				continue
			}
			results = append(results, res)
		}
		return h.recordBatch(ctx, tx, from, to, len(skips) > 0)
	})
	return results, skips, err
}

func (h *Handler) applyEvent(ctx context.Context, tx pgx.Tx, raw json.RawMessage) (applied, *skip, error) {
	var ev event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return applied{}, &skip{reason: reasonUnparsable, raw: raw, err: err}, nil //nolint:nilerr // skipped, not a batch error
	}
	if ev.Type != "transaction" || len(ev.Transaction) == 0 {
		return applied{}, &skip{reason: reasonUnparsable, raw: raw, err: fmt.Errorf("event type %q", ev.Type)}, nil
	}
	t, err := ledger.ParseTx(ev.Transaction)
	if err != nil {
		return applied{}, &skip{reason: reasonUnparsable, raw: raw, err: err}, nil //nolint:nilerr // skipped, not a batch error
	}
	if t.Emulated || t.Finality != ledger.Finalized {
		return applied{}, &skip{reason: reasonNotFinal, raw: raw,
			err: fmt.Errorf("emulated=%v finality=%q", t.Emulated, t.Finality)}, nil
	}
	res, err := h.ledger.Apply(ctx, tx, t)
	if errors.Is(err, ledger.ErrUnknownWallet) {
		return applied{}, &skip{reason: reasonUnknownWallet, raw: raw, err: err}, nil
	}
	if err != nil {
		return applied{}, nil, err
	}
	return applied{Result: res, account: t.Account.Raw(), eventID: ev.ID}, nil, nil
}

// recordBatch moves progress with an acknowledged delivery, in the SQL
// transaction of that delivery, so progress always describes what this
// database holds:
//
//   - mc_seqno rises to to, the last block of the batch. The block may be
//     incomplete, so reading again starts from it inclusive.
//   - last_batch_at becomes now; at start it is compared with the last
//     successful delivery ton-webhooks reports.
//   - with a skipped event, skipped_mc_seqno falls to from, the first block
//     of the batch: no event of the batch is earlier. When the range
//     is unknown (an unparsable envelope), the previous mc_seqno is used:
//     the batch is not before it.
//
// The worker creates the progress row of the working subscription before
// the listener opens; without it the delivery is not acknowledged.
func (h *Handler) recordBatch(ctx context.Context, tx pgx.Tx, from, to *int32, skipped bool) error {
	tag, err := tx.Exec(ctx, `update progress set
			mc_seqno = greatest(mc_seqno, coalesce($3::integer, mc_seqno)),
			last_batch_at = clock_timestamp(),
			skipped_mc_seqno = case when $4 then least(skipped_mc_seqno, coalesce($2::integer, mc_seqno))
				else skipped_mc_seqno end
		where subscription_id = $1`, h.cfg.SubscriptionID, from, to, skipped)
	if err != nil {
		return fmt.Errorf("record batch in progress: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("record batch in progress: no row of the working subscription")
	}
	return nil
}

func (h *Handler) report(results []applied, skips []skip, from *int32) {
	for _, s := range skips {
		h.metrics.skipped.WithLabelValues(s.reason).Inc()
		h.log.Error("webhook event skipped", "reason", s.reason, "err", s.err, "batch_from_mc_seqno", from, "event", string(s.raw))
	}
	for _, r := range results {
		h.metrics.transactions.WithLabelValues(string(r.Wallet), string(r.Kind)).Inc()
		if r.Recorded {
			h.metrics.payments.Inc()
		}
		if r.Kind == ledger.KindAnomaly {
			h.metrics.anomalies.Inc()
			h.metrics.lastAnomaly.SetToCurrentTime()
			h.log.Error("anomaly", "reason", r.Reason, "wallet", r.Wallet, "account", r.account, "event_id", r.eventID)
		}
		if r.BrokeNow {
			h.metrics.chainBreaks.Inc()
			h.log.Error("transaction chain broken", "wallet", r.Wallet, "account", r.account, "event_id", r.eventID)
		}
	}
}

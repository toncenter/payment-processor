// Package api serves the authenticated consumer API and the operational
// status report on the private listener.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/issue"
	"github.com/toncenter/payment-processor/internal/status"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// MaxLimit is the largest page of the feed.
const MaxLimit = 1000

// DefaultLimit is the page size when limit is not given.
const DefaultLimit = 100

// MaxUserIDBytes is the longest user_id.
const MaxUserIDBytes = 256

const userIDRule = "user_id must be 1 to 256 bytes of UTF-8 without control characters"

// validUserID rejects what PostgreSQL or its indexes cannot store, so that a
// bad user_id is a 400 and not a 503 retried forever.
func validUserID(s string) bool {
	return s != "" && len(s) <= MaxUserIDBytes && utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

// Issuer gives out deposit addresses.
type Issuer interface {
	Issue(ctx context.Context, userID, asset string) (tonaddr.Address, error)
}

// API is the consumer API.
type API struct {
	db      *pgxpool.Pool
	token   []byte
	testnet bool
	issuer  Issuer
	log     *slog.Logger
}

// New returns the API. token is the consumer Bearer token.
func New(db *pgxpool.Pool, token string, testnet bool, issuer Issuer, log *slog.Logger) *API {
	return &API{db: db, token: []byte(token), testnet: testnet, issuer: issuer, log: log}
}

// Handler returns the routes of the API under /v1/.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/payments", a.payments)
	mux.HandleFunc("POST /v1/deposit-addresses", a.depositAddress)
	return a.auth(mux)
}

// Retry-After values of 503 answers, in seconds.
const (
	retryAfterUnavailable = "5"
	retryAfterBlocked     = "60"
)

// depositAddress implements POST /v1/deposit-addresses.
func (a *API) depositAddress(w http.ResponseWriter, r *http.Request) {
	var req struct {
		UserID *string `json:"user_id"`
		Asset  *string `json:"asset"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil || json.Unmarshal(body, &req) != nil {
		writeError(w, http.StatusBadRequest, "body must be a JSON object {\"user_id\": string, \"asset\": string}")
		return
	}
	if req.UserID == nil || !validUserID(*req.UserID) {
		writeError(w, http.StatusBadRequest, userIDRule)
		return
	}
	if req.Asset == nil {
		writeError(w, http.StatusBadRequest, "asset is required")
		return
	}
	addr, err := a.issuer.Issue(r.Context(), *req.UserID, *req.Asset)
	var unavailable *issue.UnavailableError
	switch {
	case errors.Is(err, issue.ErrUnsupportedAsset):
		writeError(w, http.StatusBadRequest, "unsupported asset")
		return
	case errors.Is(err, issue.ErrBlocked):
		w.Header().Set("Retry-After", retryAfterBlocked)
		writeError(w, http.StatusServiceUnavailable, "address issuance is blocked, see /v1/status")
		return
	case errors.As(err, &unavailable):
		a.log.Warn("deposit address not added to the subscription", "err", err)
		w.Header().Set("Retry-After", retryAfterUnavailable)
		writeError(w, http.StatusServiceUnavailable, "subscription unavailable, retry returns the same address")
		return
	case err != nil:
		a.log.Error("deposit address not issued", "err", err)
		w.Header().Set("Retry-After", retryAfterUnavailable)
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"address": addr.Friendly(tonaddr.Flags{Bounceable: false, Testnet: a.testnet}),
		"asset":   issue.AssetTON,
	})
}

// Status returns the handler of GET /v1/status. It is a service
// method of the private listener and takes no token.
func Status(report func(context.Context) (*status.Report, error), log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rep, err := report(r.Context())
		if err != nil {
			log.Error("status report failed", "err", err)
			writeError(w, http.StatusServiceUnavailable, "database unavailable")
			return
		}
		writeJSON(w, http.StatusOK, rep)
	})
}

func (a *API) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), a.token) != 1 {
			writeError(w, http.StatusUnauthorized, "invalid or missing bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Payment is one feed entry.
type Payment struct {
	Seq            int64  `json:"seq"`
	TxHash         string `json:"tx_hash"`
	UserID         string `json:"user_id"`
	Asset          string `json:"asset"`
	DepositAddress string `json:"deposit_address"`
	Amount         string `json:"amount"`
	Source         string `json:"source"`
	Time           int64  `json:"time"`
	LT             string `json:"lt"`
}

// Page is the response of GET /v1/payments.
type Page struct {
	Payments []Payment `json:"payments"`
	Next     int64     `json:"next"`
}

var decimalRe = regexp.MustCompile(`^[0-9]{1,78}$`)

func (a *API) payments(w http.ResponseWriter, r *http.Request) {
	// r.URL.Query() drops a malformed pair without a word, and a dropped
	// user_id would turn a query of one user into a query of all.
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "malformed query string")
		return
	}
	after, err := intParam(q.Get("after"), 0)
	if err != nil || after < 0 {
		writeError(w, http.StatusBadRequest, "after must be a non-negative integer")
		return
	}
	limit, err := intParam(q.Get("limit"), DefaultLimit)
	if err != nil || limit < 1 || limit > MaxLimit {
		writeError(w, http.StatusBadRequest, "limit must be an integer from 1 to 1000")
		return
	}
	var userID, minAmount *string
	if q.Has("user_id") {
		v := q.Get("user_id")
		if !validUserID(v) {
			writeError(w, http.StatusBadRequest, userIDRule)
			return
		}
		userID = &v
	}
	if q.Has("min_amount") {
		v := q.Get("min_amount")
		if !decimalRe.MatchString(v) {
			writeError(w, http.StatusBadRequest, "min_amount must be a non-negative integer in minimal units")
			return
		}
		minAmount = &v
	}

	// Only the given filters enter the query, so that a user query can use
	// the (user_id, seq) index.
	query := `select seq, tx_hash, coalesce(user_id, ''), asset, deposit_address,
			amount::text, source, extract(epoch from tx_time)::bigint, lt
		from payments where seq > $1`
	args := []any{after}
	if userID != nil {
		args = append(args, *userID)
		query += fmt.Sprintf(" and user_id = $%d", len(args))
	}
	if minAmount != nil {
		args = append(args, *minAmount)
		query += fmt.Sprintf(" and amount >= $%d::numeric", len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(" order by seq limit $%d", len(args))
	rows, err := a.db.Query(r.Context(), query, args...)
	if err != nil {
		a.unavailable(w, err)
		return
	}
	page := Page{Payments: []Payment{}, Next: after}
	for rows.Next() {
		var p Payment
		var hash, deposit, source []byte
		var lt int64
		if err := rows.Scan(&p.Seq, &hash, &p.UserID, &p.Asset, &deposit, &p.Amount, &source, &p.Time, &lt); err != nil {
			rows.Close()
			a.unavailable(w, err)
			return
		}
		p.TxHash = hex.EncodeToString(hash)
		p.LT = strconv.FormatInt(lt, 10)
		if p.DepositAddress, err = a.friendly(deposit); err != nil {
			rows.Close()
			a.unavailable(w, err)
			return
		}
		if source != nil {
			src, err := tonaddr.FromBytes(source)
			if err != nil {
				rows.Close()
				a.unavailable(w, err)
				return
			}
			p.Source = src.Raw()
		}
		page.Payments = append(page.Payments, p)
		page.Next = p.Seq
	}
	if err := rows.Err(); err != nil {
		a.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// friendly formats a deposit address for the consumer.
func (a *API) friendly(b []byte) (string, error) {
	addr, err := tonaddr.FromBytes(b)
	if err != nil {
		return "", err
	}
	return addr.Friendly(tonaddr.Flags{Bounceable: false, Testnet: a.testnet}), nil
}

func (a *API) unavailable(w http.ResponseWriter, err error) {
	a.log.Error("payments feed query failed", "err", err)
	writeError(w, http.StatusServiceUnavailable, "database unavailable")
}

func intParam(s string, def int64) (int64, error) {
	if s == "" {
		return def, nil
	}
	return strconv.ParseInt(s, 10, 64)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

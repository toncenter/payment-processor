// Package indexer is the client of the v3 API of the indexer. The service
// uses it only on the sending path: the state of the hot
// wallet before a withdrawal and the delivery of signed messages.
package indexer

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// StatusActive is the account status of a deployed wallet.
const StatusActive = "active"

// Wallet is the answer of GET …/wallet.
type Wallet struct {
	// Status is the account status: active, uninit, frozen or nonexist.
	Status string
	// Balance in nanoTON.
	Balance uint64
	// Seqno is nil when the account is not a deployed wallet.
	Seqno *uint32
}

// Client calls the v3 API with the service key.
type Client struct {
	base string
	key  string
	http *http.Client
}

// New returns a client. base is the root of the v3 API, for example
// https://host/api/v3.
func New(base *url.URL, apiKey string) *Client {
	// One request per connection. The service sends a request every few
	// seconds at most, so reuse saves nothing, while a kept connection that
	// something on the way dropped silently hangs the next request until its
	// timeout.
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, DisableKeepAlives: true}
	return &Client{
		base: strings.TrimRight(base.String(), "/"),
		key:  apiKey,
		http: &http.Client{Timeout: 10 * time.Second, Transport: transport, CheckRedirect: noRedirect},
	}
}

func (c *Client) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("X-Api-Key", c.key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("v3 API: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("v3 API: read response: %w", err)
	}
	return resp.StatusCode, raw, nil
}

func apiError(status int, raw []byte) error {
	var e struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(raw, &e)
	if e.Error == "" {
		e.Error = strings.TrimSpace(string(raw[:min(len(raw), 200)]))
	}
	return fmt.Errorf("v3 API: %d: %s", status, e.Error)
}

// Wallet reads the state, balance and seqno of a wallet. An account that the
// indexer does not know yet is reported as uninit with a zero balance.
func (c *Client) Wallet(ctx context.Context, a tonaddr.Address) (Wallet, error) {
	status, raw, err := c.do(ctx, http.MethodGet, "/wallet?address="+url.QueryEscape(a.Raw()), nil)
	if err != nil {
		return Wallet{}, err
	}
	if status != http.StatusOK {
		return Wallet{}, apiError(status, raw)
	}
	var w struct {
		Status  string  `json:"status"`
		Balance string  `json:"balance"`
		Seqno   *uint32 `json:"seqno"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return Wallet{}, fmt.Errorf("v3 API: decode wallet: %w", err)
	}
	balance, err := strconv.ParseUint(w.Balance, 10, 64)
	if err != nil || w.Status == "" {
		return Wallet{}, fmt.Errorf("v3 API: wallet with status %q and balance %q", w.Status, w.Balance)
	}
	return Wallet{Status: w.Status, Balance: balance, Seqno: w.Seqno}, nil
}

// SendMessage delivers a serialized external message to the network. A nil
// error means the API accepted the message, not that it was executed.
func (c *Client) SendMessage(ctx context.Context, boc []byte) error {
	body, err := json.Marshal(map[string]string{"boc": base64.StdEncoding.EncodeToString(boc)})
	if err != nil {
		return err
	}
	status, raw, err := c.do(ctx, http.MethodPost, "/message", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return apiError(status, raw)
	}
	return nil
}

// noRedirect returns a redirect to the caller as the answer. Following it
// would send the API key to whatever host the redirect names.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

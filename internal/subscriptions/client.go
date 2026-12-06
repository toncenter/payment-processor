// Package subscriptions is the client of the ton-webhooks subscriptions API
// (subscriptions-api.md of ton-webhooks). The service reads the state of its
// working subscription and adds addresses to it; subscriptions are created,
// resumed and deleted by the operator.
package subscriptions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// MaxAddressesPerRequest is the limit of one PATCH …/addresses and of one
// page of GET …/addresses.
const MaxAddressesPerRequest = 10000

// Subscription statuses.
const (
	StatusActive  = "active"
	StatusPaused  = "paused"
	StatusExpired = "expired"
)

// CodeLimitExceeded is the error code of an exhausted address quota.
const CodeLimitExceeded = "limit_exceeded"

// Subscription is the part of the subscription resource the service uses.
type Subscription struct {
	ID           string  `json:"id"`
	Network      string  `json:"network"`
	EventType    string  `json:"event_type"`
	StartMcSeqno int32   `json:"start_mc_seqno"`
	Status       string  `json:"status"`
	StatusReason *string `json:"status_reason"`
	Suspended    bool    `json:"suspended"`
	AddressCount int64   `json:"address_count"`
	Delivery     struct {
		// Pending is the batch prepared and not yet acknowledged, if any.
		Pending *struct{} `json:"pending"`
		// Position is the saved position: every batch up to it is
		// acknowledged. mc_seqno is the block before start_mc_seqno until
		// the first batch.
		Position struct {
			McSeqno int32 `json:"mc_seqno"`
		} `json:"position"`
		// Head is nil when the source border cannot be read.
		Head *struct {
			McSeqno int32 `json:"mc_seqno"`
		} `json:"head"`
		// LastSuccessAt is when a batch was last acknowledged; nil before
		// the first one.
		LastSuccessAt *time.Time `json:"last_success_at"`
	} `json:"delivery"`
}

// Error is an error response of the API.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("ton-webhooks API: %d %s: %s", e.Status, e.Code, e.Message)
}

// IsLimitExceeded reports whether err is the 422 limit_exceeded response:
// the address quota of the account is exhausted.
func IsLimitExceeded(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == CodeLimitExceeded
}

// Client calls the API with the service key.
type Client struct {
	base string
	key  string
	http *http.Client
}

// New returns a client. base is the API root, for example
// https://host/api/webhooks/v1.
func New(base *url.URL, apiKey string) *Client {
	// One request per connection. The service sends a request every few
	// seconds at most, so reuse saves nothing, while a kept connection that
	// something on the way dropped silently hangs the next request until its
	// timeout.
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, DisableKeepAlives: true}
	return &Client{
		base: strings.TrimRight(base.String(), "/"),
		key:  apiKey,
		http: &http.Client{Timeout: 30 * time.Second, Transport: transport, CheckRedirect: noRedirect},
	}
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.key)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// The URL in the error has no credentials: the key is a header.
		return fmt.Errorf("ton-webhooks API: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return fmt.Errorf("ton-webhooks API: read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		e := &Error{Status: resp.StatusCode, Code: "unknown"}
		var er struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &er) == nil && er.Error.Code != "" {
			e.Code, e.Message = er.Error.Code, er.Error.Message
		}
		return e
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("ton-webhooks API: decode response: %w", err)
	}
	return nil
}

// Get reads the subscription resource.
func (c *Client) Get(ctx context.Context, id string) (*Subscription, error) {
	var s Subscription
	if err := c.do(ctx, http.MethodGet, "/subscriptions/"+url.PathEscape(id), nil, &s); err != nil {
		return nil, err
	}
	if s.ID != id {
		return nil, fmt.Errorf("ton-webhooks API: subscription %q returned for %q", s.ID, id)
	}
	return &s, nil
}

// AddAddresses adds at most MaxAddressesPerRequest addresses in one atomic
// request. Adding an address that is already there is not an error, so a
// retry is safe.
func (c *Client) AddAddresses(ctx context.Context, id string, addrs []tonaddr.Address) error {
	if len(addrs) == 0 {
		return nil
	}
	if len(addrs) > MaxAddressesPerRequest {
		return fmt.Errorf("ton-webhooks API: %d addresses in one request, limit %d", len(addrs), MaxAddressesPerRequest)
	}
	add := make([]string, len(addrs))
	for i, a := range addrs {
		add[i] = a.Raw()
	}
	req := struct {
		Add    []string `json:"add"`
		Remove []string `json:"remove"`
	}{Add: add, Remove: []string{}}
	return c.do(ctx, http.MethodPatch, "/subscriptions/"+url.PathEscape(id)+"/addresses", req, nil)
}

// ListAddresses returns every address of the subscription. The set is read
// at one config_version; if it changes between pages the read starts again.
func (c *Client) ListAddresses(ctx context.Context, id string) ([]tonaddr.Address, error) {
	const attempts = 3
	for range attempts {
		addrs, stable, err := c.listOnce(ctx, id)
		if err != nil {
			return nil, err
		}
		if stable {
			return addrs, nil
		}
	}
	return nil, fmt.Errorf("ton-webhooks API: addresses of %s kept changing during %d reads", id, attempts)
}

func (c *Client) listOnce(ctx context.Context, id string) (addrs []tonaddr.Address, stable bool, err error) {
	var version int64
	after := ""
	for page := 0; ; page++ {
		q := url.Values{"limit": {strconv.Itoa(MaxAddressesPerRequest)}}
		if after != "" {
			q.Set("after", after)
		}
		var resp struct {
			Addresses     []string `json:"addresses"`
			ConfigVersion int64    `json:"config_version"`
			Next          *string  `json:"next"`
		}
		if err := c.do(ctx, http.MethodGet, "/subscriptions/"+url.PathEscape(id)+"/addresses?"+q.Encode(), nil, &resp); err != nil {
			return nil, false, err
		}
		if page == 0 {
			version = resp.ConfigVersion
		} else if resp.ConfigVersion != version {
			return nil, false, nil
		}
		for _, s := range resp.Addresses {
			a, err := tonaddr.ParseRaw(s)
			if err != nil {
				return nil, false, fmt.Errorf("ton-webhooks API: address %q: %w", s, err)
			}
			addrs = append(addrs, a)
		}
		if resp.Next == nil || *resp.Next == "" {
			return addrs, true, nil
		}
		after = *resp.Next
	}
}

// noRedirect returns a redirect to the caller as the answer. Following it
// would send the API key to whatever host the redirect names.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

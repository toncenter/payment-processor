// Package testsub is a test double of the ton-webhooks subscriptions API and
// the copy of its contract. Every request body it accepts and every response
// it returns is validated against the OpenAPI schema of ton-webhooks, so the
// double cannot drift from the contract unnoticed.
//
// Only tests import this package.
package testsub

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

//go:embed ton-webhooks-openapi.yaml
var openAPI []byte

const schemaURL = "https://schemas.example/ton-webhooks/openapi.json"

var schemas struct {
	sync.Mutex
	compiler *jsonschema.Compiler
	byName   map[string]*jsonschema.Schema
}

// Schema returns the compiled schema components/schemas/<name> of the
// ton-webhooks contract.
func Schema(t testing.TB, name string) *jsonschema.Schema {
	t.Helper()
	schemas.Lock()
	defer schemas.Unlock()
	if schemas.compiler == nil {
		var doc map[string]any
		if err := yaml.Unmarshal(openAPI, &doc); err != nil {
			t.Fatal(err)
		}
		c := jsonschema.NewCompiler()
		c.DefaultDraft(jsonschema.Draft2020)
		c.AssertFormat()
		if err := c.AddResource(schemaURL, doc); err != nil {
			t.Fatal(err)
		}
		schemas.compiler, schemas.byName = c, map[string]*jsonschema.Schema{}
	}
	if s, ok := schemas.byName[name]; ok {
		return s
	}
	s, err := schemas.compiler.Compile(schemaURL + "#/components/schemas/" + name)
	if err != nil {
		t.Fatal(err)
	}
	schemas.byName[name] = s
	return s
}

// Validate checks a JSON document against a schema of the contract.
func Validate(t testing.TB, schema string, doc []byte) error {
	t.Helper()
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		return err
	}
	return Schema(t, schema).Validate(v)
}

// APIKey is the key the double accepts in X-API-Key.
const APIKey = "test-webhooks-api-key"

// Subscription is the state of one subscription of the double.
type Subscription struct {
	ID           string
	Network      string
	Status       string
	StatusReason string
	Suspended    bool
	Start        int32
	// Position is delivery.position.mc_seqno.
	Position int32
	// Head is delivery.head.mc_seqno; nil gives "head": null.
	Head *int32
	// LastSuccess is delivery.last_success_at.
	LastSuccess   *time.Time
	Pending       bool
	ConfigVersion int64
	addresses     map[string]bool
}

// Server is the double.
type Server struct {
	t   testing.TB
	srv *httptest.Server

	mu   sync.Mutex
	subs map[string]*Subscription
	// quota is the largest number of addresses of the account; 0 is no quota.
	quota      int
	failPatch  int
	patchSizes []int
	pageSize   int
}

// New starts the double; it stops when the test ends.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{t: t, subs: map[string]*Subscription{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/webhooks/v1/subscriptions/{id}", s.auth(s.get))
	mux.HandleFunc("PATCH /api/webhooks/v1/subscriptions/{id}/addresses", s.auth(s.patchAddresses))
	mux.HandleFunc("GET /api/webhooks/v1/subscriptions/{id}/addresses", s.auth(s.listAddresses))
	s.srv = httptest.NewServer(mux)
	t.Cleanup(s.srv.Close)
	return s
}

// URL is the API root for the client.
func (s *Server) URL() *url.URL {
	u, err := url.Parse(s.srv.URL + "/api/webhooks/v1")
	if err != nil {
		s.t.Fatal(err)
	}
	return u
}

// Create adds a mainnet subscription as ton-webhooks creates it: paused,
// positioned at the block before start, with head a few blocks later.
func (s *Server) Create(id string, start int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	head := start + 2
	s.subs[id] = &Subscription{
		ID: id, Network: "mainnet", Status: "paused", StatusReason: "manual",
		Start: start, Position: start - 1, Head: &head, ConfigVersion: 1,
		addresses: map[string]bool{},
	}
}

// Edit changes a subscription under the lock of the double.
func (s *Server) Edit(id string, fn func(*Subscription)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[id]
	if !ok {
		s.t.Fatalf("testsub: no subscription %s", id)
	}
	fn(sub)
}

// Advance marks the subscription active with the given position and head.
func (s *Server) Advance(id string, position, head int32) {
	s.Edit(id, func(sub *Subscription) {
		sub.Status, sub.StatusReason = "active", ""
		sub.Position, sub.Head = position, &head
	})
}

// AddAddress puts an address into a subscription without the service.
func (s *Server) AddAddress(id string, a tonaddr.Address) {
	s.Edit(id, func(sub *Subscription) {
		sub.addresses[a.Raw()] = true
		sub.ConfigVersion++
	})
}

// RemoveAddress takes an address out of a subscription without the service,
// as a restore of the ton-webhooks database from a backup does.
func (s *Server) RemoveAddress(id string, a tonaddr.Address) {
	s.Edit(id, func(sub *Subscription) {
		delete(sub.addresses, a.Raw())
		sub.ConfigVersion++
	})
}

// Addresses returns the sorted raw addresses of a subscription.
func (s *Server) Addresses(id string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[id]
	if !ok {
		s.t.Fatalf("testsub: no subscription %s", id)
	}
	return sorted(sub.addresses)
}

// Has reports whether the subscription has the address.
func (s *Server) Has(id string, a tonaddr.Address) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subs[id] != nil && s.subs[id].addresses[a.Raw()]
}

// SetQuota limits the total number of addresses; 0 removes the limit.
func (s *Server) SetQuota(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quota = n
}

// FailNextPatches makes the next n address changes answer 503.
func (s *Server) FailNextPatches(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failPatch = n
}

// SetPageSize caps a page of GET …/addresses below the requested limit.
func (s *Server) SetPageSize(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pageSize = n
}

// PatchSizes returns the number of addresses of every accepted address change.
func (s *Server) PatchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.patchSizes...)
}

func sorted(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for a := range set {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != APIKey {
			s.fail(w, http.StatusUnauthorized, "unauthorized", "no owner")
			return
		}
		next(w, r)
	}
}

// respond validates the response against the contract before sending it.
func (s *Server) respond(w http.ResponseWriter, status int, schema string, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		s.t.Errorf("testsub: %v", err)
	}
	if err := Validate(s.t, schema, body); err != nil {
		s.t.Errorf("testsub: %s response does not match the contract: %v\n%s", schema, err, body)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *Server) fail(w http.ResponseWriter, status int, code, msg string) {
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "5")
	}
	s.respond(w, status, "ErrorResponse", map[string]any{
		"error": map[string]any{"code": code, "message": msg, "details": nil},
	})
}

func (s *Server) resource(sub *Subscription) map[string]any {
	const ts = "2026-11-10T12:00:00Z"
	var head any
	if sub.Head != nil {
		head = map[string]any{"mc_seqno": *sub.Head}
	}
	var reason any
	if sub.StatusReason != "" {
		reason = sub.StatusReason
	}
	var lastSuccess any
	if sub.LastSuccess != nil {
		lastSuccess = sub.LastSuccess.UTC().Format(time.RFC3339Nano)
	}
	cursor := "cursor-" + strconv.Itoa(int(sub.Position))
	prepared := cursor
	var pending any
	if sub.Pending {
		prepared = "next-cursor"
		pending = map[string]any{"webhook_id": "pending", "from_cursor": cursor,
			"cursor": prepared, "events": 1, "bytes": 1, "attempt": 0}
	}
	return map[string]any{
		"id": sub.ID, "network": sub.Network, "event_type": "transactions",
		"url": "https://processor.example/webhook", "description": "payment-processor",
		"filters":         map[string]any{"in_msg_opcodes": []string{}},
		"delivery_limits": map[string]any{"max_events": 500, "max_bytes": 1048576},
		"start_mc_seqno":  sub.Start, "config_version": sub.ConfigVersion,
		"status": sub.Status, "status_reason": reason, "status_changed_at": ts,
		"suspended": sub.Suspended, "address_count": len(sub.addresses),
		"created_at": ts, "updated_at": ts,
		"delivery": map[string]any{
			"cursor":   cursor,
			"position": map[string]any{"mc_seqno": sub.Position, "block_complete": true, "lt": nil, "hash": nil},
			"head":     head, "earliest_mc_seqno": 0,
			"prepared_through_cursor": prepared,
			"pending":                 pending, "blocked_reason": nil, "failing_since": nil,
			"next_attempt_at": nil, "last_success_at": lastSuccess, "last_error": nil,
		},
	}
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[r.PathValue("id")]
	if !ok {
		s.fail(w, http.StatusNotFound, "not_found", "no such subscription")
		return
	}
	s.respond(w, http.StatusOK, "Subscription", s.resource(sub))
}

func (s *Server) patchAddresses(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[r.PathValue("id")]
	if !ok {
		s.fail(w, http.StatusNotFound, "not_found", "no such subscription")
		return
	}
	var raw json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		s.fail(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}
	if err := Validate(s.t, "ChangeAddressesRequest", raw); err != nil {
		s.t.Errorf("testsub: address change request does not match the contract: %v", err)
		s.fail(w, http.StatusBadRequest, "invalid_argument", "request does not match the contract")
		return
	}
	var req struct {
		Add    []string `json:"add"`
		Remove []string `json:"remove"`
	}
	_ = json.Unmarshal(raw, &req)
	if len(req.Remove) != 0 {
		s.t.Errorf("testsub: the service must not remove addresses, got %d", len(req.Remove))
	}
	if s.failPatch > 0 {
		s.failPatch--
		s.fail(w, http.StatusServiceUnavailable, "storage_pressure", "injected failure")
		return
	}
	if sub.Status == "expired" {
		s.fail(w, http.StatusConflict, "conflict", "subscription is expired")
		return
	}
	var add []string
	for _, a := range req.Add {
		parsed, err := tonaddr.Parse(a)
		if err != nil {
			s.fail(w, http.StatusBadRequest, "invalid_argument", err.Error())
			return
		}
		if !sub.addresses[parsed.Raw()] {
			add = append(add, parsed.Raw())
		}
	}
	total := 0
	for _, other := range s.subs {
		total += len(other.addresses)
	}
	if s.quota > 0 && total+len(add) > s.quota {
		s.fail(w, http.StatusUnprocessableEntity, "limit_exceeded", "address quota exceeded")
		return
	}
	for _, a := range add {
		sub.addresses[a] = true
	}
	if len(add) > 0 {
		sub.ConfigVersion++
	}
	s.patchSizes = append(s.patchSizes, len(req.Add))
	s.respond(w, http.StatusOK, "ChangeAddressesResponse", map[string]any{
		"address_count": len(sub.addresses), "added": len(add), "removed": 0,
		"config_version":         sub.ConfigVersion,
		"effective_after_cursor": "cursor-" + strconv.Itoa(int(sub.Position)),
	})
}

func (s *Server) listAddresses(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[r.PathValue("id")]
	if !ok {
		s.fail(w, http.StatusNotFound, "not_found", "no such subscription")
		return
	}
	limit := 1000
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 10000 {
			s.fail(w, http.StatusBadRequest, "invalid_argument", "limit")
			return
		}
		limit = n
	}
	if s.pageSize > 0 && s.pageSize < limit {
		limit = s.pageSize
	}
	all := sorted(sub.addresses)
	after := r.URL.Query().Get("after")
	start := sort.SearchStrings(all, after)
	if after != "" && start < len(all) && all[start] == after {
		start++
	}
	page := all[start:]
	var next any
	if len(page) > limit {
		page = page[:limit]
		next = page[len(page)-1]
	}
	s.respond(w, http.StatusOK, "ListAddressesResponse", map[string]any{
		"addresses": append([]string{}, page...), "config_version": sub.ConfigVersion, "next": next,
	})
}

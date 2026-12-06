package httpserver_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toncenter/payment-processor/internal/httpserver"
	"github.com/toncenter/payment-processor/internal/metrics"
	"github.com/toncenter/payment-processor/internal/testdb"
)

// /readyz fails while PostgreSQL is unreachable and recovers when it returns.
// The outage is simulated by a TCP proxy between the pool and the server.
func TestReadyzFollowsDatabase(t *testing.T) {
	dbURL, err := url.Parse(testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	p := newProxy(t, dbURL.Host)
	viaProxy := *dbURL
	viaProxy.Host = p.addr
	pool, err := pgxpool.New(context.Background(), viaProxy.String())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	h := httpserver.Private(pool, metrics.Handler(metrics.NewRegistry("test")), nil, nil, discard)
	ready := func() int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
		return rec.Code
	}
	eventually := func(want int) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			code := ready()
			if code == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("/readyz = %d, want %d", code, want)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	eventually(http.StatusOK)
	p.down()
	eventually(http.StatusServiceUnavailable)
	p.up()
	eventually(http.StatusOK)
}

type proxy struct {
	t      *testing.T
	target string
	addr   string

	mu    sync.Mutex
	ln    net.Listener
	conns []net.Conn
}

func newProxy(t *testing.T, target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{t: t, target: target, addr: ln.Addr().String()}
	p.serve(ln)
	t.Cleanup(p.down)
	return p
}

func (p *proxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, s)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(s, c); _ = s.Close() }()
			go func() { _, _ = io.Copy(c, s); _ = c.Close() }()
		}
	}()
}

// down closes the listener and every proxied connection.
func (p *proxy) down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// up listens again on the same address.
func (p *proxy) up() {
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		p.t.Fatalf("proxy listen again: %v", err)
	}
	p.serve(ln)
}

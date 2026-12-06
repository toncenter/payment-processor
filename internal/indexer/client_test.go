package indexer_test

import (
	"context"
	"testing"
	"time"

	"github.com/toncenter/payment-processor/internal/indexer"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// a connection kept from the previous request may have been dropped on the
// way without a word. Every request uses its own connection, so the next
// one does not hang on it.
func TestClientDoesNotReuseConnections(t *testing.T) {
	c := indexer.New(testsub.StaleConnServer(t, `{"status":"active","balance":"5","seqno":7}`), "key")
	for n := range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		w, err := c.Wallet(ctx, tonaddr.Address{})
		cancel()
		if err != nil {
			t.Fatalf("request %d: %v", n+1, err)
		}
		if w.Balance != 5 || w.Seqno == nil || *w.Seqno != 7 {
			t.Fatalf("request %d: %+v", n+1, w)
		}
	}
}

// a redirect is an error, not a place to send the API key to.
func TestClientDoesNotFollowRedirects(t *testing.T) {
	u, followed := testsub.RedirectServer(t)
	c := indexer.New(u, "key")
	if _, err := c.Wallet(context.Background(), tonaddr.Address{}); err == nil {
		t.Fatal("a redirect was accepted as an answer")
	}
	if err := c.SendMessage(context.Background(), []byte{1}); err == nil {
		t.Fatal("a redirect was accepted as an answer")
	}
	if n := followed(); n != 0 {
		t.Fatalf("%d requests followed the redirect with the API key", n)
	}
}

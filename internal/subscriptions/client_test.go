package subscriptions_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"net/url"
	"testing"
	"time"

	"github.com/toncenter/payment-processor/internal/subscriptions"
	"github.com/toncenter/payment-processor/internal/testsub"
	"github.com/toncenter/payment-processor/internal/tonaddr"
)

const subID = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10"

func addr(n int) tonaddr.Address {
	var a tonaddr.Address
	a.Account = sha256.Sum256(binary.BigEndian.AppendUint64(nil, uint64(n)))
	return a
}

// the client and the test double speak the contract of
// ton-webhooks; the double validates every body against openapi.yaml.
func TestClientAgainstContract(t *testing.T) {
	ctx := context.Background()
	srv := testsub.New(t)
	srv.Create(subID, 1000)
	c := subscriptions.New(srv.URL(), testsub.APIKey)

	sub, err := c.Get(ctx, subID)
	if err != nil {
		t.Fatal(err)
	}
	if sub.Status != subscriptions.StatusPaused || sub.StartMcSeqno != 1000 || sub.Delivery.Position.McSeqno != 999 ||
		sub.Delivery.Head == nil || sub.Network != "mainnet" || sub.EventType != "transactions" || sub.AddressCount != 0 {
		t.Fatalf("subscription %+v", sub)
	}
	srv.Edit(subID, func(s *testsub.Subscription) { s.Head = nil })
	if sub, err = c.Get(ctx, subID); err != nil || sub.Delivery.Head != nil {
		t.Fatalf("null head: %v %+v", err, sub)
	}

	var all []tonaddr.Address
	for i := range 25 {
		all = append(all, addr(i))
	}
	if err := c.AddAddresses(ctx, subID, all[:20]); err != nil {
		t.Fatal(err)
	}
	// A repeat with an overlap is not an error.
	if err := c.AddAddresses(ctx, subID, all[10:]); err != nil {
		t.Fatal(err)
	}
	srv.SetPageSize(7)
	listed, err := c.ListAddresses(ctx, subID)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 25 {
		t.Fatalf("listed %d addresses over pages, want 25", len(listed))
	}
	seen := map[tonaddr.Address]bool{}
	for _, a := range listed {
		seen[a] = true
	}
	for _, a := range all {
		if !seen[a] {
			t.Fatalf("address %s not listed", a)
		}
	}

	srv.SetQuota(25)
	err = c.AddAddresses(ctx, subID, []tonaddr.Address{addr(100)})
	if !subscriptions.IsLimitExceeded(err) {
		t.Fatalf("over quota: %v, want limit_exceeded", err)
	}
	srv.SetQuota(0)
	srv.FailNextPatches(1)
	if err := c.AddAddresses(ctx, subID, []tonaddr.Address{addr(100)}); err == nil || subscriptions.IsLimitExceeded(err) {
		t.Fatalf("injected failure: %v", err)
	}
	if err := c.AddAddresses(ctx, subID, make([]tonaddr.Address, subscriptions.MaxAddressesPerRequest+1)); err == nil {
		t.Fatal("a request over the limit was sent")
	}

	if _, err := c.Get(ctx, "0192f0c4-7d3e-7c4b-9a51-000000000000"); err == nil {
		t.Fatal("unknown subscription read")
	}
	u, _ := url.Parse(srv.URL().String())
	if _, err := subscriptions.New(u, "wrong-key").Get(ctx, subID); err == nil {
		t.Fatal("wrong key accepted")
	}
}

// a connection kept from the previous request may have been dropped on the
// way without a word. Every request uses its own connection, so the next
// poll does not hang on it.
func TestClientDoesNotReuseConnections(t *testing.T) {
	c := subscriptions.New(testsub.StaleConnServer(t, `{"id":"`+subID+`"}`), testsub.APIKey)
	for n := range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.Get(ctx, subID)
		cancel()
		if err != nil {
			t.Fatalf("request %d: %v", n+1, err)
		}
	}
}

// a redirect is an error, not a place to send the API key to.
func TestClientDoesNotFollowRedirects(t *testing.T) {
	u, followed := testsub.RedirectServer(t)
	c := subscriptions.New(u, testsub.APIKey)
	if _, err := c.Get(context.Background(), subID); err == nil {
		t.Fatal("a redirect was accepted as an answer")
	}
	if err := c.AddAddresses(context.Background(), subID, []tonaddr.Address{addr(1)}); err == nil {
		t.Fatal("a redirect was accepted as an answer")
	}
	if n := followed(); n != 0 {
		t.Fatalf("%d requests followed the redirect with the API key", n)
	}
}

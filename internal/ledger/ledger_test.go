package ledger

import (
	"encoding/base64"
	"math/big"
	"strings"
	"testing"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

func addr(b byte) tonaddr.Address {
	var a tonaddr.Address
	a.Account[0] = b
	return a
}

var (
	depositA = addr(1)
	hotA     = addr(2)
	coldA    = addr(3)
	stranger = addr(4)
)

func internalIn(src tonaddr.Address, value int64) *Msg {
	s, d := src, depositA
	return &Msg{Source: &s, Destination: &d, Value: big.NewInt(value)}
}

func externalIn() *Msg {
	d := depositA
	return &Msg{External: true, Destination: &d, Value: new(big.Int)}
}

func out(dst tonaddr.Address, bounced bool) Msg {
	d := dst
	return Msg{Destination: &d, Value: big.NewInt(1), Bounced: bounced}
}

// decision table.
func TestClassifyDeposit(t *testing.T) {
	bouncedIn := internalIn(stranger, 5)
	bouncedIn.Bounced = true
	cases := []struct {
		name    string
		tx      Tx
		managed bool
		want    Kind
	}{
		{"payment", Tx{In: internalIn(stranger, 100)}, false, KindPayment},
		{"payment to an active deposit", Tx{In: internalIn(stranger, 100), EndStatus: StatusActive}, false, KindPayment},
		{"zero value", Tx{In: internalIn(stranger, 0)}, false, KindIgnored},
		{"rejected", Tx{In: internalIn(stranger, 100), Out: []Msg{out(stranger, true)}}, false, KindRejected},
		{"from a managed wallet", Tx{In: internalIn(hotA, 100)}, true, KindAnomaly},
		{"bounce returned to a deposit", Tx{In: bouncedIn}, false, KindAnomaly},
		{"sends on internal", Tx{In: internalIn(stranger, 100), Out: []Msg{out(stranger, false)}}, false, KindAnomaly},
		{"sweep", Tx{In: externalIn(), Out: []Msg{out(hotA, false)}}, false, KindSweep},
		{"failed sweep", Tx{In: externalIn()}, false, KindSweep},
		{"transfer not to hot", Tx{In: externalIn(), Out: []Msg{out(stranger, false)}}, false, KindAnomaly},
		{"hot and another", Tx{In: externalIn(), Out: []Msg{out(hotA, false), out(coldA, false)}}, false, KindAnomaly},
		{"external out message", Tx{In: externalIn(), Out: []Msg{{Value: new(big.Int)}}}, false, KindAnomaly},
		{"no inbound message", Tx{}, false, KindAnomaly},
	}
	for _, c := range cases {
		if got, reason := classifyDeposit(&c.tx, hotA, c.managed); got != c.want {
			t.Errorf("%s: %s (%s), want %s", c.name, got, reason, c.want)
		}
	}
}
func TestClassifyHot(t *testing.T) {
	cases := []struct {
		name string
		tx   Tx
		want Kind
	}{
		{"incoming sweep", Tx{In: internalIn(depositA, 100)}, KindIgnored},
		{"incoming bounced back", Tx{In: internalIn(stranger, 100), Out: []Msg{out(stranger, true)}}, KindIgnored},
		{"withdrawal", Tx{In: externalIn(), Out: []Msg{out(coldA, false)}}, KindWithdrawal},
		{"failed withdrawal", Tx{In: externalIn()}, KindWithdrawal},
		{"manual transfer", Tx{In: externalIn(), Out: []Msg{out(stranger, false)}}, KindAnomaly},
		{"sends on internal", Tx{In: internalIn(stranger, 100), Out: []Msg{out(coldA, false)}}, KindAnomaly},
	}
	for _, c := range cases {
		if got, reason := classifyHot(&c.tx, coldA); got != c.want {
			t.Errorf("%s: %s (%s), want %s", c.name, got, reason, c.want)
		}
	}
}
func TestContinuesChain(t *testing.T) {
	h := func(b byte) [32]byte { var x [32]byte; x[0] = b; return x }
	lt := int64(100)
	verified := walletRow{verifiedLT: &lt, verifiedHash: func() []byte { x := h(9); return x[:] }()}
	deleted := verified
	deleted.verifiedDelete = true
	// A later transaction was applied without continuing the chain.
	deletedWithGap := deleted
	deletedWithGap.lastLT = 300
	newWithGap := walletRow{verifiedDelete: true, lastLT: 300}
	cases := []struct {
		name string
		w    walletRow
		tx   Tx
		want bool
	}{
		{"next transaction", verified, Tx{PrevLT: 100, PrevHash: h(9)}, true},
		{"other prev hash", verified, Tx{PrevLT: 100, PrevHash: h(8)}, false},
		{"other prev lt", verified, Tx{PrevLT: 99, PrevHash: h(9)}, false},
		{"re-created in a later block", deleted, Tx{}, true},
		{"re-created in the same block", deleted, Tx{PrevLT: 100, PrevHash: h(9)}, true},
		{"reset refs without deletion", verified, Tx{}, false},
		{"first transaction of a new address", walletRow{verifiedDelete: true}, Tx{}, true},
		{"new address, transaction from the middle", walletRow{verifiedDelete: true}, Tx{PrevLT: 5, PrevHash: h(1)}, false},
		{"imported address", walletRow{fromFirst: true}, Tx{PrevLT: 5, PrevHash: h(1)}, true},
		// a gap behind the deletion: reset references do not close it,
		// whether the transaction is new, a repeat or an older one.
		{"re-created with a gap open", deletedWithGap, Tx{LT: 400}, false},
		{"repeat of the last transaction with a gap open", deletedWithGap, Tx{LT: 300}, false},
		{"older transaction with a gap open", deletedWithGap, Tx{LT: 200}, false},
		{"new address with a gap open", newWithGap, Tx{LT: 400}, false},
		{"next transaction with a gap open", deletedWithGap, Tx{LT: 200, PrevLT: 100, PrevHash: h(9)}, true},
	}
	for _, c := range cases {
		if got := continuesChain(&c.tx, c.w); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

const validTx = `{
	"account": "0:8603F249AADC2BC7887E844BF38E7762C618B0B1747EFA672A78B803BCACE937",
	"hash": "yoEp409QOfb7DYOfMrjs1iiqM/URrngvw061OxQlY+g=",
	"lt": "112233230000003", "now": 1792909945, "mc_block_seqno": 101214647,
	"prev_trans_hash": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", "prev_trans_lt": "0",
	"orig_status": "nonexist", "end_status": "uninit", "emulated": false, "finality": "finalized",
	"in_msg": {"source": "0:2FA8DD9F6D571F65C1156B2A86D49E55AB5A3C6AF29ECB31D51F26A611E12B51",
		"destination": "0:8603F249AADC2BC7887E844BF38E7762C618B0B1747EFA672A78B803BCACE937",
		"value": "1499000000000", "bounce": false, "bounced": false},
	"out_msgs": []
}`

func TestParseTx(t *testing.T) {
	tx, err := ParseTx([]byte(validTx))
	if err != nil {
		t.Fatal(err)
	}
	if tx.LT != 112233230000003 || tx.In.Value.String() != "1499000000000" || tx.In.External || tx.In.Source == nil {
		t.Fatalf("parsed %+v %+v", tx, tx.In)
	}
	if base64.StdEncoding.EncodeToString(tx.Hash[:]) != "yoEp409QOfb7DYOfMrjs1iiqM/URrngvw061OxQlY+g=" {
		t.Fatal("hash")
	}

	bad := map[string][2]string{
		"bad account":           {`"account": "0:8603`, `"account": "x:8603`},
		"url-safe hash":         {`yoEp409QOfb7DYOfMrjs1iiqM/URrngvw061OxQlY+g=`, `yoEp409QOfb7DYOfMrjs1iiqM_URrngvw061OxQlY-g=`},
		"fractional value":      {`"1499000000000"`, `"1499000000000.5"`},
		"negative value":        {`"1499000000000"`, `"-1"`},
		"missing finality":      {`, "finality": "finalized"`, ``},
		"in_msg to another":     {`"destination": "0:8603F249`, `"destination": "0:9603F249`},
		"unknown status":        {`"end_status": "uninit"`, `"end_status": "weird"`},
		"zero lt":               {`"lt": "112233230000003"`, `"lt": "0"`},
		"not json":              {`{`, `[`},
		"null out message":      {`"out_msgs": []`, `"out_msgs": [null]`},
		"out message no source": {`"out_msgs": []`, `"out_msgs": [{"destination": "0:8603F249AADC2BC7887E844BF38E7762C618B0B1747EFA672A78B803BCACE937", "value": "1"}]`},
	}
	for name, r := range bad {
		raw := strings.Replace(validTx, r[0], r[1], 1)
		if raw == validTx {
			t.Fatalf("%s: replacement not applied", name)
		}
		if _, err := ParseTx([]byte(raw)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	// A field that takes no part in a decision is not validated.
	if _, err := ParseTx([]byte(strings.Replace(validTx, `"orig_status": "nonexist"`, `"orig_status": "future"`, 1))); err != nil {
		t.Fatalf("unknown orig_status: %v", err)
	}

	// A non-std sender is kept as an absent source.
	tx, err = ParseTx([]byte(strings.Replace(validTx, `"source": "0:2FA8`, `"source": "ext:2FA8`, 1)))
	if err != nil || tx.In.Source != nil || tx.In.External {
		t.Fatalf("non-std source: %v %+v", err, tx.In)
	}
}

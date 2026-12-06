package wallet

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/tlb"
	tonwallet "github.com/xssnick/tonutils-go/ton/wallet"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

type vectors struct {
	Seed    string `json:"seed"`
	Vectors []struct {
		SubwalletID uint32 `json:"subwallet_id"`
		Address     string `json:"address"`
	} `json:"vectors"`
}

func loadVectors(t *testing.T) vectors {
	t.Helper()
	b, err := os.ReadFile("testdata/deposit_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

var testCold = mustParse("UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEBI")

func mustParse(s string) tonaddr.Address {
	a, err := tonaddr.Parse(s)
	if err != nil {
		panic(err)
	}
	return a
}

func newTest(t *testing.T, testnet bool) (*Wallets, vectors) {
	t.Helper()
	v := loadVectors(t)
	w, err := New(v.Seed, testnet, testCold)
	if err != nil {
		t.Fatal(err)
	}
	return w, v
}

// Fixed expected addresses for 1000 consecutive subwallet IDs.
func TestDepositAddressVectors(t *testing.T) {
	w, v := newTest(t, false)
	if len(v.Vectors) != 1000 {
		t.Fatalf("%d vectors", len(v.Vectors))
	}
	for i, vec := range v.Vectors {
		if i > 0 && vec.SubwalletID != v.Vectors[i-1].SubwalletID+1 {
			t.Fatalf("vectors are not consecutive at %d", i)
		}
		got, err := w.Deposit(vec.SubwalletID)
		if err != nil {
			t.Fatal(err)
		}
		want := mustParse(vec.Address)
		if got != want {
			t.Fatalf("subwallet_id %d: %s, expected %s", vec.SubwalletID, got, want)
		}
	}
}

func TestHotWallet(t *testing.T) {
	v := loadVectors(t)
	key, err := tonwallet.SeedToPrivateKeyWithOptions(strings.Split(v.Seed, " "))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		testnet  bool
		globalID int32
		walletID uint32
	}{{false, MainnetGlobalID, 2147483409}, {true, TestnetGlobalID, 2147483645}} {
		w, err := New(v.Seed, c.testnet, testCold)
		if err != nil {
			t.Fatal(err)
		}
		if w.HotWalletID() != c.walletID {
			t.Errorf("testnet=%v wallet_id %d, want %d", c.testnet, w.HotWalletID(), c.walletID)
		}
		ref, err := tonwallet.AddressFromPubKey(key.Public().(ed25519.PublicKey), tonwallet.ConfigV5R1Final{NetworkGlobalID: c.globalID}, HotSubwalletNumber)
		if err != nil {
			t.Fatal(err)
		}
		if w.Hot().Raw() != mustParse(ref.StringRaw()).Raw() {
			t.Errorf("testnet=%v hot %s, tonutils %s", c.testnet, w.Hot(), ref.StringRaw())
		}
	}
	code := mustNew(t).hotInit.Code.Hash()
	if got := base64.StdEncoding.EncodeToString(code); got != "IINLe3KxEhR+Gy+0V7hOdNGjDwT3N9T2KmaOlVLSty8=" {
		t.Errorf("hot code hash %s is not the V5R1 hash known to v3 API", got)
	}
}

func mustNew(t *testing.T) *Wallets {
	w, _ := newTest(t, false)
	return w
}

func TestInvalidSeed(t *testing.T) {
	for _, s := range []string{"", "word1 word2", "abandon  abandon"} {
		if _, err := New(s, false, testCold); err == nil || err.Error() != "invalid seed" {
			t.Errorf("seed %q: %v", s, err)
		}
	}
}

// parsedExternal is an external message decoded back from its BOC.
type parsedExternal struct {
	dst       tonaddr.Address
	stateInit *tlb.StateInit
	body      *cell.Slice
}

func parseExternal(t *testing.T, m *Message) parsedExternal {
	t.Helper()
	c, err := cell.FromBOC(m.BOC)
	if err != nil {
		t.Fatal(err)
	}
	if string(c.Hash()) != string(m.Hash) {
		t.Fatal("message hash does not match the BOC")
	}
	var ext tlb.ExternalMessage
	if err := tlb.LoadFromCell(&ext, c.MustBeginParse()); err != nil {
		t.Fatal(err)
	}
	return parsedExternal{dst: mustParse(ext.DstAddr.StringRaw()), stateInit: ext.StateInit, body: ext.Body.MustBeginParse()}
}

func parseInternal(t *testing.T, c *cell.Cell) *tlb.InternalMessage {
	t.Helper()
	var msg tlb.Message
	if err := tlb.LoadFromCell(&msg, c.MustBeginParse()); err != nil {
		t.Fatal(err)
	}
	if msg.MsgType != tlb.MsgTypeInternal {
		t.Fatalf("out message type %v", msg.MsgType)
	}
	return msg.AsInternal()
}

// the sweep decodes to hot, mode 160, bounce off, the given
// valid_until and a state_init whose hash is the deposit address.
func TestSweepMessage(t *testing.T) {
	w, v := newTest(t, false)
	id := v.Vectors[7].SubwalletID
	until := time.Unix(1794225660, 0)
	m, err := w.Sweep(id, until)
	if err != nil {
		t.Fatal(err)
	}
	p := parseExternal(t, m)
	deposit := mustParse(v.Vectors[7].Address)
	if p.dst != deposit {
		t.Fatalf("external destination %s, want deposit %s", p.dst, deposit)
	}
	if p.stateInit == nil {
		t.Fatal("no state_init")
	}
	si, _ := tlb.ToCell(p.stateInit)
	if string(si.Hash()) != string(deposit.Account[:]) {
		t.Fatal("state_init hash is not the deposit address")
	}

	sig := p.body.MustLoadSlice(512)
	signed := p.body.Copy()
	if got := uint32(p.body.MustLoadUInt(32)); got != id {
		t.Errorf("subwallet_id %d, want %d", got, id)
	}
	if got := p.body.MustLoadUInt(32); got != uint64(until.Unix()) {
		t.Errorf("valid_until %d, want %d", got, until.Unix())
	}
	if got := p.body.MustLoadUInt(32); got != 0 {
		t.Errorf("seqno %d, want 0", got)
	}
	if got := p.body.MustLoadUInt(8); got != 160 {
		t.Errorf("mode %d, want 160", got)
	}
	out := parseInternal(t, p.body.MustLoadRef().MustToCell())
	if p.body.BitsLeft() != 0 || p.body.RefsNum() != 0 {
		t.Error("more than one message in the sweep")
	}
	if mustParse(out.DstAddr.StringRaw()) != w.Hot() {
		t.Errorf("sweep destination %s, want hot %s", out.DstAddr.StringRaw(), w.Hot())
	}
	if out.Bounce {
		t.Error("sweep is bounceable")
	}
	if out.Amount.Nano().Sign() != 0 {
		t.Errorf("sweep value %s, want 0 with mode 128", out.Amount.Nano())
	}
	verifySignature(t, w, signed.MustToCell(), sig)
}

// the withdrawal goes to the configured cold with the given
// amount and separate fees; an undeployed hot gets state_init.
func TestWithdrawMessage(t *testing.T) {
	w, _ := newTest(t, false)
	until := time.Unix(1794225660, 0)
	for _, deploy := range []bool{false, true} {
		seqno := uint32(41)
		if deploy {
			seqno = 0
		}
		m, err := w.Withdraw(45_000_000_000, seqno, deploy, until)
		if err != nil {
			t.Fatal(err)
		}
		p := parseExternal(t, m)
		if p.dst != w.Hot() {
			t.Fatalf("external destination %s, want hot", p.dst)
		}
		if deploy != (p.stateInit != nil) {
			t.Fatalf("deploy=%v but state_init present=%v", deploy, p.stateInit != nil)
		}
		if deploy {
			si, _ := tlb.ToCell(p.stateInit)
			if hot := w.Hot(); string(si.Hash()) != string(hot.Account[:]) {
				t.Fatal("state_init hash is not the hot address")
			}
		}

		full := p.body
		payloadBits := full.BitsLeft() - 512
		if op := full.MustLoadUInt(32); op != opV5ExternalSigned {
			t.Fatalf("opcode %x", op)
		}
		if id := uint32(full.MustLoadUInt(32)); id != w.HotWalletID() {
			t.Errorf("wallet_id %d", id)
		}
		if got := full.MustLoadUInt(32); got != uint64(until.Unix()) {
			t.Errorf("valid_until %d", got)
		}
		if got := uint32(full.MustLoadUInt(32)); got != seqno {
			t.Errorf("seqno %d, want %d", got, seqno)
		}
		if !full.MustLoadBoolBit() {
			t.Fatal("no out actions")
		}
		list := full.MustLoadRef()
		if full.MustLoadBoolBit() {
			t.Error("extended actions present")
		}
		sig := full.MustLoadSlice(512)
		if list.MustLoadRef().MustToCell().BitsSize() != 0 {
			t.Error("more than one action")
		}
		if op := list.MustLoadUInt(32); op != opV5SendMsg {
			t.Fatalf("action %x", op)
		}
		if mode := list.MustLoadUInt(8); mode != 3 {
			t.Errorf("mode %d, want 3", mode)
		}
		out := parseInternal(t, list.MustLoadRef().MustToCell())
		if mustParse(out.DstAddr.StringRaw()) != testCold {
			t.Errorf("withdrawal destination %s, want cold", out.DstAddr.StringRaw())
		}
		if out.Bounce {
			t.Error("withdrawal is bounceable")
		}
		if out.Amount.Nano().Uint64() != 45_000_000_000 {
			t.Errorf("amount %s", out.Amount.Nano())
		}

		raw := parseExternal(t, m).body
		payload := cell.BeginCell().MustStoreSlice(raw.MustLoadSlice(payloadBits), payloadBits)
		for raw.RefsNum() > 0 {
			payload.MustStoreRef(raw.MustLoadRef().MustToCell())
		}
		verifySignature(t, w, payload.EndCell(), sig)
	}
	if _, err := w.Withdraw(0, 1, false, until); err == nil {
		t.Error("zero withdrawal accepted")
	}
}

func verifySignature(t *testing.T, w *Wallets, payload *cell.Cell, sig []byte) {
	t.Helper()
	if !ed25519.Verify(w.public(), payload.Hash(), sig) {
		t.Error("signature does not verify")
	}
}

func TestValidUntilRange(t *testing.T) {
	w := mustNew(t)
	if _, err := w.Sweep(1, time.Unix(0, 0)); err == nil {
		t.Error("zero valid_until accepted")
	}
	if _, err := w.Withdraw(1, 1, false, time.Unix(1<<32, 0)); err == nil {
		t.Error("valid_until beyond uint32 accepted")
	}
}

// a cold address equal to the hot wallet would make every withdrawal a
// transfer of the hot wallet to itself.
func TestColdMustNotBeHot(t *testing.T) {
	v := loadVectors(t)
	for _, testnet := range []bool{false, true} {
		w, err := New(v.Seed, testnet, testCold)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := New(v.Seed, testnet, w.Hot()); err == nil || !strings.Contains(err.Error(), "hot wallet") {
			t.Fatalf("testnet=%v: cold equal to hot accepted: %v", testnet, err)
		}
	}
}

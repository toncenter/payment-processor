// Package wallet derives the managed wallets from the seed and builds the
// two outgoing messages of a deposit sweep to hot and a hot
// withdrawal to cold.
//
// Destinations are fixed when the Wallets value is created: the sweep goes
// to the hot wallet derived from the same seed, the withdrawal to the cold
// address from the configuration. No method accepts a destination, so an
// address from an API request, a payment body or a webhook cannot reach a
// signed message.
//
// Keys and V3R2 state initialization use tonutils-go v1.18.0. Message bodies are built
// here rather than by tonutils-go because the service sets valid_until and
// seqno itself.
package wallet

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	tonwallet "github.com/xssnick/tonutils-go/ton/wallet"
	"github.com/xssnick/tonutils-go/tvm/cell"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// Send modes.
const (
	// SweepMode sends the whole balance and destroys the deposit: 128+32.
	SweepMode = 128 + 32
	// WithdrawMode pays fees separately and ignores action errors: 1+2.
	// Wallet V5R1 requires +2 for external messages.
	WithdrawMode = 1 + 2
)

// Network global IDs used in the V5R1 wallet_id.
const (
	MainnetGlobalID int32 = -239
	TestnetGlobalID int32 = -3
)

// HotSubwalletNumber is the V5R1 subwallet_number of the hot wallet.
const HotSubwalletNumber = 0

const (
	opV5ExternalSigned = 0x7369676e // "sign"
	opV5SendMsg        = 0x0ec3c86d // action_send_msg
)

// Wallets holds the key of the deployment and its fixed destinations.
type Wallets struct {
	key      ed25519.PrivateKey
	globalID int32
	hot      tonaddr.Address
	hotInit  *tlb.StateInit
	cold     tonaddr.Address
}

// New derives the key from a TON mnemonic: words separated by
// single spaces, no password. cold is the configured cold wallet.
func New(seed string, testnet bool, cold tonaddr.Address) (*Wallets, error) {
	key, err := tonwallet.SeedToPrivateKeyWithOptions(strings.Split(seed, " "))
	if err != nil {
		// The error text may quote a seed word.
		return nil, errors.New("invalid seed")
	}
	w := &Wallets{key: key, globalID: MainnetGlobalID, cold: cold}
	if testnet {
		w.globalID = TestnetGlobalID
	}
	w.hotInit, err = tonwallet.GetStateInit(w.public(), w.hotConfig(), HotSubwalletNumber)
	if err != nil {
		return nil, fmt.Errorf("hot wallet state_init: %w", err)
	}
	w.hot, err = stateInitAddress(w.hotInit)
	if err != nil {
		return nil, err
	}
	if w.hot == cold {
		// Every withdrawal would be a transfer of the hot wallet to itself.
		return nil, errors.New("the cold wallet address is the hot wallet of this seed")
	}
	return w, nil
}

func (w *Wallets) public() ed25519.PublicKey { return w.key.Public().(ed25519.PublicKey) }

func (w *Wallets) hotConfig() tonwallet.ConfigV5R1Final {
	return tonwallet.ConfigV5R1Final{NetworkGlobalID: w.globalID, Workchain: 0}
}

// Hot returns the hot wallet address.
func (w *Wallets) Hot() tonaddr.Address { return w.hot }

// Cold returns the configured cold wallet address.
func (w *Wallets) Cold() tonaddr.Address { return w.cold }

// HotWalletID is the V5R1 wallet_id of the hot wallet.
func (w *Wallets) HotWalletID() uint32 {
	return tonwallet.V5R1ID{NetworkGlobalID: w.globalID, WorkChain: 0, SubwalletNumber: HotSubwalletNumber}.Serialized()
}

// Deposit returns the address of the V3R2 deposit with the subwallet_id.
func (w *Wallets) Deposit(subwalletID uint32) (tonaddr.Address, error) {
	si, err := w.depositInit(subwalletID)
	if err != nil {
		return tonaddr.Address{}, err
	}
	return stateInitAddress(si)
}

func (w *Wallets) depositInit(subwalletID uint32) (*tlb.StateInit, error) {
	return tonwallet.GetStateInit(w.public(), tonwallet.V3R2, subwalletID)
}

// Message is a signed external message ready for POST /api/v3/message.
type Message struct {
	// BOC is the serialized external message.
	BOC []byte
	// Hash is the hash of the message cell.
	Hash []byte
}

// Sweep builds the V3R2 message that sends the whole deposit balance to hot
// and destroys the deposit: seqno 0, state_init, mode 128+32,
// non-bounceable.
func (w *Wallets) Sweep(subwalletID uint32, validUntil time.Time) (*Message, error) {
	si, err := w.depositInit(subwalletID)
	if err != nil {
		return nil, err
	}
	deposit, err := stateInitAddress(si)
	if err != nil {
		return nil, err
	}
	out, err := internalTo(w.hot, 0)
	if err != nil {
		return nil, err
	}
	until, err := unixUint32(validUntil)
	if err != nil {
		return nil, err
	}
	payload := cell.BeginCell().
		MustStoreUInt(uint64(subwalletID), 32).
		MustStoreUInt(uint64(until), 32).
		MustStoreUInt(0, 32).
		MustStoreUInt(SweepMode, 8).
		MustStoreRef(out)
	sig := ed25519.Sign(w.key, payload.EndCell().Hash())
	body := cell.BeginCell().MustStoreSlice(sig, 512).MustStoreBuilder(payload).EndCell()
	return external(deposit, si, body)
}

// Withdraw builds the V5R1 message that sends amount from hot to cold with
// fees paid separately. deploy adds state_init for a hot wallet that
// is not active yet; seqno is then 0.
func (w *Wallets) Withdraw(amount uint64, seqno uint32, deploy bool, validUntil time.Time) (*Message, error) {
	if amount == 0 {
		return nil, errors.New("withdrawal amount must be positive")
	}
	out, err := internalTo(w.cold, amount)
	if err != nil {
		return nil, err
	}
	until, err := unixUint32(validUntil)
	if err != nil {
		return nil, err
	}
	action := cell.BeginCell().
		MustStoreRef(cell.BeginCell().EndCell()). // previous actions: none
		MustStoreUInt(opV5SendMsg, 32).
		MustStoreUInt(WithdrawMode, 8).
		MustStoreRef(out).
		EndCell()
	payload := cell.BeginCell().
		MustStoreUInt(opV5ExternalSigned, 32).
		MustStoreUInt(uint64(w.HotWalletID()), 32).
		MustStoreUInt(uint64(until), 32).
		MustStoreUInt(uint64(seqno), 32).
		MustStoreBoolBit(true). // out actions present
		MustStoreRef(action).
		MustStoreBoolBit(false) // no extended actions
	sig := ed25519.Sign(w.key, payload.EndCell().Hash())
	body := cell.BeginCell().MustStoreBuilder(payload).MustStoreSlice(sig, 512).EndCell()
	var si *tlb.StateInit
	if deploy {
		si = w.hotInit
	}
	return external(w.hot, si, body)
}

// internalTo is the only constructor of outgoing internal messages. Its
// callers pass w.hot or w.cold.
func internalTo(dst tonaddr.Address, amount uint64) (*cell.Cell, error) {
	msg := &tlb.InternalMessage{
		IHRDisabled: true,
		Bounce:      false,
		DstAddr:     toTonutils(dst),
		Amount:      tlb.FromNanoTONU(amount),
		Body:        cell.BeginCell().EndCell(),
	}
	return tlb.ToCell(msg)
}

func external(dst tonaddr.Address, si *tlb.StateInit, body *cell.Cell) (*Message, error) {
	c, err := tlb.ToCell(&tlb.ExternalMessage{DstAddr: toTonutils(dst), StateInit: si, Body: body})
	if err != nil {
		return nil, fmt.Errorf("serialize external message: %w", err)
	}
	return &Message{BOC: c.ToBOC(), Hash: c.Hash()}, nil
}

func unixUint32(t time.Time) (uint32, error) {
	u := t.Unix()
	if u <= 0 || u > 1<<32-1 {
		return 0, fmt.Errorf("valid_until %v out of range", t)
	}
	return uint32(u), nil
}

func stateInitAddress(si *tlb.StateInit) (tonaddr.Address, error) {
	c, err := tlb.ToCell(si)
	if err != nil {
		return tonaddr.Address{}, fmt.Errorf("serialize state_init: %w", err)
	}
	var a tonaddr.Address
	copy(a.Account[:], c.Hash())
	return a, nil
}

func toTonutils(a tonaddr.Address) *address.Address {
	return address.NewAddress(0, byte(a.Workchain), a.Account[:]).Bounce(false)
}

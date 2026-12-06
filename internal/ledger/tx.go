package ledger

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"

	"github.com/toncenter/payment-processor/internal/tonaddr"
)

// Tx is the part of a ton-webhooks Transaction (the models.Transaction of
// ton-index-go) that the ledger uses. Unknown fields are ignored.
type Tx struct {
	Account   tonaddr.Address
	Hash      [32]byte
	LT        int64
	Now       int64
	McSeqno   int32
	PrevLT    int64
	PrevHash  [32]byte
	EndStatus string
	Emulated  bool
	Finality  string
	In        *Msg
	Out       []Msg
}

// Msg is an inbound or outbound message of a transaction.
type Msg struct {
	// External is true for an inbound external message (no source).
	External bool
	// Source is nil when the sender is absent or not a std address.
	Source *tonaddr.Address
	// Destination is nil for an outbound external message.
	Destination *tonaddr.Address
	// Value in nanoTON; zero for external messages.
	Value   *big.Int
	Bounced bool
}

// Finalized is the only finality ton-webhooks delivers in v1.
const Finalized = "finalized"

// Account statuses of the indexer.
const (
	StatusNonexist = "nonexist"
	StatusUninit   = "uninit"
	StatusActive   = "active"
	StatusFrozen   = "frozen"
)

type wireTx struct {
	Account       string     `json:"account"`
	Hash          string     `json:"hash"`
	LT            string     `json:"lt"`
	Now           *int64     `json:"now"`
	McBlockSeqno  *int32     `json:"mc_block_seqno"`
	PrevTransHash string     `json:"prev_trans_hash"`
	PrevTransLT   string     `json:"prev_trans_lt"`
	EndStatus     string     `json:"end_status"`
	Emulated      *bool      `json:"emulated"`
	Finality      *string    `json:"finality"`
	InMsg         *wireMsg   `json:"in_msg"`
	OutMsgs       []*wireMsg `json:"out_msgs"`
}

type wireMsg struct {
	Source      *string `json:"source"`
	Destination *string `json:"destination"`
	Value       *string `json:"value"`
	Bounced     *bool   `json:"bounced"`
}

// ParseTx decodes a Transaction object. An error means the event cannot be
// applied and is skipped.
func ParseTx(raw []byte) (*Tx, error) {
	var w wireTx
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, fmt.Errorf("decode transaction: %w", err)
	}
	var tx Tx
	var err error
	if tx.Account, err = tonaddr.ParseRaw(w.Account); err != nil {
		return nil, fmt.Errorf("account: %w", err)
	}
	if tx.Hash, err = parseHash(w.Hash); err != nil {
		return nil, fmt.Errorf("hash: %w", err)
	}
	if tx.LT, err = parseLT(w.LT); err != nil || tx.LT == 0 {
		return nil, fmt.Errorf("lt %q is not a positive integer", w.LT)
	}
	if tx.PrevLT, err = parseLT(w.PrevTransLT); err != nil {
		return nil, fmt.Errorf("prev_trans_lt %q is not an integer", w.PrevTransLT)
	}
	if tx.PrevHash, err = parseHash(w.PrevTransHash); err != nil {
		return nil, fmt.Errorf("prev_trans_hash: %w", err)
	}
	if w.Now == nil || w.McBlockSeqno == nil || w.Emulated == nil || w.Finality == nil {
		return nil, errors.New("now, mc_block_seqno, emulated and finality are required")
	}
	if *w.McBlockSeqno < 0 {
		return nil, errors.New("negative mc_block_seqno")
	}
	tx.Now, tx.McSeqno, tx.Emulated, tx.Finality = *w.Now, *w.McBlockSeqno, *w.Emulated, *w.Finality
	// end_status decides whether the account was deleted, so an
	// unknown value is not guessed.
	tx.EndStatus = w.EndStatus
	if !knownStatus(tx.EndStatus) {
		return nil, fmt.Errorf("unknown end_status %q", tx.EndStatus)
	}
	if w.InMsg != nil {
		m, err := parseMsg(w.InMsg, true)
		if err != nil {
			return nil, fmt.Errorf("in_msg: %w", err)
		}
		if m.Destination == nil || *m.Destination != tx.Account {
			return nil, errors.New("in_msg destination is not the account")
		}
		tx.In = &m
	}
	for i, om := range w.OutMsgs {
		if om == nil {
			return nil, fmt.Errorf("out_msgs[%d] is null", i)
		}
		m, err := parseMsg(om, false)
		if err != nil {
			return nil, fmt.Errorf("out_msgs[%d]: %w", i, err)
		}
		tx.Out = append(tx.Out, m)
	}
	return &tx, nil
}

func knownStatus(s string) bool {
	switch s {
	case StatusNonexist, StatusUninit, StatusActive, StatusFrozen:
		return true
	}
	return false
}

func parseMsg(w *wireMsg, inbound bool) (Msg, error) {
	var m Msg
	if w.Destination != nil {
		a, err := tonaddr.ParseRaw(*w.Destination)
		if err != nil {
			return m, fmt.Errorf("destination: %w", err)
		}
		m.Destination = &a
	}
	if w.Source == nil {
		if !inbound {
			return m, errors.New("outbound message without source")
		}
		m.External = true
	} else if a, err := tonaddr.ParseRaw(*w.Source); err == nil {
		m.Source = &a
	}
	m.Value = new(big.Int)
	if w.Value != nil {
		if _, ok := m.Value.SetString(*w.Value, 10); !ok || m.Value.Sign() < 0 {
			return m, fmt.Errorf("value %q is not a non-negative integer", *w.Value)
		}
	} else if !m.External && m.Destination != nil {
		return m, errors.New("internal message without value")
	}
	m.Bounced = w.Bounced != nil && *w.Bounced
	return m, nil
}

func parseHash(s string) ([32]byte, error) {
	var h [32]byte
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil || len(b) != 32 {
		return h, fmt.Errorf("%q is not a base64 256-bit hash", s)
	}
	copy(h[:], b)
	return h, nil
}

func parseLT(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid lt %q", s)
	}
	return n, nil
}

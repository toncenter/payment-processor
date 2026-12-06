// Package tonaddr parses and formats TON smart-contract addresses (TEP-2).
//
// Inside the service an address is a workchain and a 32-byte account ID.
// Bounceable and testnet flags belong to the user-friendly
// representation only and never take part in comparison.
package tonaddr

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Address is a standard (addr_std) TON address without anycast.
// The zero value is the address 0:000…0; use it only together with an ok flag.
type Address struct {
	Workchain int8
	Account   [32]byte
}

// Flags are the user-friendly form attributes of TEP-2.
type Flags struct {
	Bounceable bool
	Testnet    bool
}

const (
	tagBounceable    = 0x11
	tagNonBounceable = 0x51
	tagTestnet       = 0x80

	friendlyBytes = 36
	friendlyChars = 48

	// BytesLen is the length of the binary form used for storage:
	// one signed workchain byte followed by the 32-byte account ID.
	BytesLen = 33
)

var (
	ErrLength   = errors.New("invalid address length")
	ErrAlphabet = errors.New("invalid base64 alphabet")
	ErrTag      = errors.New("invalid address tag")
	ErrChecksum = errors.New("invalid address checksum")
	ErrRaw      = errors.New("invalid raw address")
)

// Parse accepts the raw form ("wc:hex") or the user-friendly form.
func Parse(s string) (Address, error) {
	if strings.Contains(s, ":") {
		return ParseRaw(s)
	}
	a, _, err := ParseFriendly(s)
	return a, err
}

// ParseRaw parses "wc:hex" where hex is 64 hexadecimal digits in any case.
func ParseRaw(s string) (Address, error) {
	wcPart, hexPart, ok := strings.Cut(s, ":")
	if !ok {
		return Address{}, fmt.Errorf("%w: missing ':'", ErrRaw)
	}
	wc, err := strconv.ParseInt(wcPart, 10, 8)
	if err != nil {
		return Address{}, fmt.Errorf("%w: workchain %q", ErrRaw, wcPart)
	}
	if len(hexPart) != 64 {
		return Address{}, fmt.Errorf("%w: account ID must be 64 hex digits", ErrRaw)
	}
	var a Address
	if _, err := hex.Decode(a.Account[:], []byte(hexPart)); err != nil {
		return Address{}, fmt.Errorf("%w: account ID is not hex", ErrRaw)
	}
	a.Workchain = int8(wc)
	return a, nil
}

// ParseFriendly parses the 48-character user-friendly form in either the
// standard or the URL-safe base64 alphabet (not a mix of them).
func ParseFriendly(s string) (Address, Flags, error) {
	if len(s) != friendlyChars {
		return Address{}, Flags{}, fmt.Errorf("%w: want %d characters, got %d", ErrLength, friendlyChars, len(s))
	}
	enc, err := friendlyEncoding(s)
	if err != nil {
		return Address{}, Flags{}, err
	}
	b, err := enc.DecodeString(s)
	if err != nil {
		return Address{}, Flags{}, fmt.Errorf("%w: %w", ErrAlphabet, err)
	}
	if len(b) != friendlyBytes {
		return Address{}, Flags{}, fmt.Errorf("%w: want %d bytes, got %d", ErrLength, friendlyBytes, len(b))
	}
	tag := b[0]
	var f Flags
	if tag&tagTestnet != 0 {
		f.Testnet = true
		tag &^= tagTestnet
	}
	switch tag {
	case tagBounceable:
		f.Bounceable = true
	case tagNonBounceable:
	default:
		return Address{}, Flags{}, fmt.Errorf("%w: 0x%02x", ErrTag, b[0])
	}
	if crc16(b[:34]) != uint16(b[34])<<8|uint16(b[35]) {
		return Address{}, Flags{}, ErrChecksum
	}
	var a Address
	a.Workchain = int8(b[1])
	copy(a.Account[:], b[2:34])
	return a, f, nil
}

func friendlyEncoding(s string) (*base64.Encoding, error) {
	std, url := false, false
	for _, c := range s {
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '+' || c == '/':
			std = true
		case c == '-' || c == '_':
			url = true
		default:
			return nil, fmt.Errorf("%w: character %q", ErrAlphabet, c)
		}
	}
	if std && url {
		return nil, fmt.Errorf("%w: mixed standard and URL-safe characters", ErrAlphabet)
	}
	if std {
		return base64.StdEncoding, nil
	}
	return base64.URLEncoding, nil
}

// Raw returns "wc:HEX" with an upper-case account ID, as ton-index and
// ton-webhooks return it.
func (a Address) Raw() string {
	return strconv.Itoa(int(a.Workchain)) + ":" + strings.ToUpper(hex.EncodeToString(a.Account[:]))
}

// Friendly returns the URL-safe user-friendly form with the given flags.
func (a Address) Friendly(f Flags) string {
	b := make([]byte, friendlyBytes)
	b[0] = tagNonBounceable
	if f.Bounceable {
		b[0] = tagBounceable
	}
	if f.Testnet {
		b[0] |= tagTestnet
	}
	b[1] = byte(a.Workchain)
	copy(b[2:34], a.Account[:])
	crc := crc16(b[:34])
	b[34], b[35] = byte(crc>>8), byte(crc)
	return base64.URLEncoding.EncodeToString(b)
}

// Bytes returns the 33-byte storage form.
func (a Address) Bytes() []byte {
	b := make([]byte, BytesLen)
	b[0] = byte(a.Workchain)
	copy(b[1:], a.Account[:])
	return b
}

// FromBytes is the inverse of Bytes.
func FromBytes(b []byte) (Address, error) {
	if len(b) != BytesLen {
		return Address{}, fmt.Errorf("%w: want %d bytes, got %d", ErrLength, BytesLen, len(b))
	}
	var a Address
	a.Workchain = int8(b[0])
	copy(a.Account[:], b[1:])
	return a, nil
}

func (a Address) String() string { return a.Raw() }

// crc16 is CRC-16/XMODEM (poly 0x1021, init 0), as required by TEP-2.
func crc16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

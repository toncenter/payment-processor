package tonaddr

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

// Reference vectors produced by tonutils-go v1.18.0 for one account.
const (
	vecRaw           = "0:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8"
	vecBounceable    = "EQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqB2N"
	vecNonBounceable = "UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEBI"
	vecTestBounce    = "kQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqKYH"
	vecTestNonBounce = "0QCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqPvC"
)

func TestAllFormsAreEqual(t *testing.T) {
	want, err := ParseRaw(vecRaw)
	if err != nil {
		t.Fatal(err)
	}
	forms := []string{
		vecRaw,
		strings.ToLower(vecRaw),
		vecBounceable,
		vecNonBounceable,
		vecTestBounce,
		vecTestNonBounce,
	}
	for _, s := range forms {
		got, err := Parse(s)
		if err != nil {
			t.Fatalf("Parse(%q): %v", s, err)
		}
		if got != want {
			t.Errorf("Parse(%q) = %v, want %v", s, got, want)
		}
	}
}

func TestFriendlyFlagsAndFormatting(t *testing.T) {
	a, _ := ParseRaw(vecRaw)
	cases := []struct {
		s string
		f Flags
	}{
		{vecBounceable, Flags{Bounceable: true}},
		{vecNonBounceable, Flags{}},
		{vecTestBounce, Flags{Bounceable: true, Testnet: true}},
		{vecTestNonBounce, Flags{Testnet: true}},
	}
	for _, c := range cases {
		_, f, err := ParseFriendly(c.s)
		if err != nil {
			t.Fatalf("ParseFriendly(%q): %v", c.s, err)
		}
		if f != c.f {
			t.Errorf("ParseFriendly(%q) flags = %+v, want %+v", c.s, f, c.f)
		}
		if got := a.Friendly(c.f); got != c.s {
			t.Errorf("Friendly(%+v) = %q, want %q", c.f, got, c.s)
		}
	}
	if got := a.Raw(); got != vecRaw {
		t.Errorf("Raw() = %q, want %q", got, vecRaw)
	}
}

func TestStandardAlphabetAccepted(t *testing.T) {
	// An address whose URL-safe form contains '-' or '_' must also parse
	// from the standard alphabet.
	var a Address
	for i := range a.Account {
		a.Account[i] = 0xfb
	}
	url := a.Friendly(Flags{})
	if !strings.ContainsAny(url, "-_") {
		t.Fatalf("vector %q has no URL-safe characters", url)
	}
	std := strings.NewReplacer("-", "+", "_", "/").Replace(url)
	got, err := Parse(std)
	if err != nil {
		t.Fatalf("Parse(%q): %v", std, err)
	}
	if got != a {
		t.Errorf("got %v, want %v", got, a)
	}
}

func TestFriendlyErrors(t *testing.T) {
	var a Address
	for i := range a.Account {
		a.Account[i] = 0xfb
	}
	mixed := a.Friendly(Flags{})
	mixed = strings.Replace(mixed, "-", "+", 1)
	mixed = strings.Replace(mixed, "_", "/", 1)
	if !strings.ContainsAny(mixed, "-_") || !strings.ContainsAny(mixed, "+/") {
		t.Fatalf("vector %q is not mixed", mixed)
	}

	badTag := withByte(vecNonBounceable, 0, 0x22)
	cases := []struct {
		name string
		s    string
		err  error
	}{
		{"short", vecNonBounceable[:47], ErrLength},
		{"long", vecNonBounceable + "A", ErrLength},
		{"bad character", "UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEB*", ErrAlphabet},
		{"mixed alphabets", mixed, ErrAlphabet},
		{"bad tag", badTag, ErrTag},
		{"bad checksum", "UQCD39VS5jcptHL8vMjEXrzGaRcCVYto7HUn4bpAOg8xqEBJ", ErrChecksum},
		{"changed account", vecNonBounceable[:10] + "A" + vecNonBounceable[11:], ErrChecksum},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := ParseFriendly(c.s)
			if !errors.Is(err, c.err) {
				t.Errorf("ParseFriendly(%q) error = %v, want %v", c.s, err, c.err)
			}
		})
	}
}

func TestRawErrors(t *testing.T) {
	for _, s := range []string{
		"0:83DF",
		"x:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8",
		"0:Z3DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8",
		"300:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8",
	} {
		if _, err := ParseRaw(s); !errors.Is(err, ErrRaw) {
			t.Errorf("ParseRaw(%q) error = %v, want ErrRaw", s, err)
		}
	}
}

func TestBytesRoundTrip(t *testing.T) {
	a, _ := ParseRaw("-1:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8")
	b := a.Bytes()
	if len(b) != BytesLen || b[0] != 0xff {
		t.Fatalf("Bytes() = %x", b)
	}
	got, err := FromBytes(b)
	if err != nil || got != a {
		t.Fatalf("FromBytes() = %v, %v; want %v", got, err, a)
	}
	if _, err := FromBytes(b[:32]); !errors.Is(err, ErrLength) {
		t.Errorf("FromBytes(32 bytes) error = %v, want ErrLength", err)
	}
}

// withByte replaces byte i of the decoded user-friendly address and
// recomputes the checksum, so that only the replaced field is invalid.
func withByte(s string, i int, v byte) string {
	raw, err := base64.URLEncoding.DecodeString(s)
	if err != nil {
		panic(err)
	}
	raw[i] = v
	crc := crc16(raw[:34])
	raw[34], raw[35] = byte(crc>>8), byte(crc)
	return base64.URLEncoding.EncodeToString(raw)
}

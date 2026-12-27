package flow

import (
	"fmt"
	"math/big"
	"math/bits"
	"regexp"
	"strings"
)

const maxDigits = 38

var decimalPattern = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$`)

// Decimal is an exact decimal of at most 38 digits. It keeps the zeros at its end, so == tells
// 1.0 from 1.00 and Cmp does not. The zero value is 0.
type Decimal struct {
	hi, lo   uint64
	scale    uint8
	negative bool
}

// ParseDecimal reads a plain decimal: no exponent, no plus sign and at most 38 digits.
func ParseDecimal(text string) (Decimal, error) {
	whole, fraction, _ := strings.Cut(strings.TrimPrefix(text, "-"), ".")
	if !decimalPattern.MatchString(text) || len(whole)+len(fraction) > maxDigits {
		return Decimal{}, &ArgumentError{fmt.Sprintf("not a decimal of at most %d digits", maxDigits)}
	}
	d := Decimal{scale: uint8(len(fraction))}
	for _, digit := range []byte(whole + fraction) {
		carry, lo := bits.Mul64(d.lo, 10)
		lo, more := bits.Add64(lo, uint64(digit-'0'), 0)
		d.hi, d.lo = d.hi*10+carry+more, lo
	}
	d.negative = text[0] == '-' && d.hi|d.lo != 0
	return d, nil
}

func (d Decimal) digits() *big.Int {
	n := new(big.Int).SetUint64(d.hi)
	return n.Lsh(n, 64).Or(n, new(big.Int).SetUint64(d.lo))
}

// String gives the decimal with all its digits and without exponent.
func (d Decimal) String() string {
	text := d.digits().String()
	if scale := int(d.scale); scale > 0 {
		text = strings.Repeat("0", max(0, scale+1-len(text))) + text
		text = text[:len(text)-scale] + "." + text[len(text)-scale:]
	}
	if d.negative {
		text = "-" + text
	}
	return text
}

// Rat gives the exact value for a calculation.
func (d Decimal) Rat() *big.Rat {
	n := d.digits()
	if d.negative {
		n.Neg(n)
	}
	return new(big.Rat).SetFrac(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(d.scale)), nil))
}

// Cmp compares the values: -1, 0 or 1.
func (d Decimal) Cmp(other Decimal) int { return d.Rat().Cmp(other.Rat()) }

// MarshalJSON gives a string, never a number.
func (d Decimal) MarshalJSON() ([]byte, error) { return []byte(`"` + d.String() + `"`), nil }

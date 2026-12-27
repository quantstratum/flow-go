package flow

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestADecimalKeepsEveryDigit(t *testing.T) {
	for text, want := range map[string]string{
		"0": "0", "-0": "0", "-0.00": "0.00", "605.90": "605.90", "2999.10": "2999.10", "-0.0001": "-0.0001",
		"123456789012345678.000000000000000001":    "123456789012345678.000000000000000001",
		strings.Repeat("9", 38):                    strings.Repeat("9", 38),
		"-0." + strings.Repeat("0", 36) + "1":      "-0." + strings.Repeat("0", 36) + "1",
		"18446744073709551616":                     "18446744073709551616",
		"-99999999999999999999.999999999999999999": "-99999999999999999999.999999999999999999",
	} {
		d, err := ParseDecimal(text)
		if err != nil || d.String() != want {
			t.Errorf("%s gives %s (%v)", text, d, err)
		}
		body, err := json.Marshal(map[string]any{"value": d, "pointer": &d})
		if err != nil || string(body) != `{"pointer":"`+want+`","value":"`+want+`"}` {
			t.Errorf("the JSON of %s is %s (%v)", text, body, err)
		}
	}
	if zero := (Decimal{}); zero.String() != "0" {
		t.Errorf("the zero value is %s", zero)
	}
}

func TestDecimalsCompareByValue(t *testing.T) {
	for _, test := range []struct {
		a, b string
		want int
	}{
		{"1.0", "1.00", 0}, {"-0", "0.0", 0}, {"-1", "1", -1}, {"-1", "-2", 1}, {"0.1", "0.09", 1},
		{"99999999999999999999.999999999999999999", "100000000000000000000", -1},
	} {
		a, _ := ParseDecimal(test.a)
		b, _ := ParseDecimal(test.b)
		if a.Cmp(b) != test.want || b.Cmp(a) != -test.want {
			t.Errorf("%s against %s gives %d", a, b, a.Cmp(b))
		}
	}
}

func one(t *testing.T, body string) (fields, *error) {
	t.Helper()
	value, err := decodeJSON([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	var failure error
	return readFields(value, "row", &failure), &failure
}

func TestAnythingButAPlainDecimalStringIsRefused(t *testing.T) {
	for _, value := range []string{
		`1`, `1.5`, `true`, `null`, `""`, `"-"`, `" 1"`, `"1\n"`, `"+1"`, `"01"`, `".5"`, `"1."`, `"1e3"`,
		`"NaN"`, `"\u0661"`, `"` + strings.Repeat("1", 39) + `"`, `"0.` + strings.Repeat("0", 38) + `"`,
	} {
		f, err := one(t, `{"size":`+value+`}`)
		if f.decimal("size"); *err == nil || !strings.Contains((*err).Error(), "row.size") {
			t.Errorf("%s: the error is %v", value, *err)
		}
	}
}

func TestAnythingButASafeIntegerIsRefused(t *testing.T) {
	for _, value := range []string{`true`, `-1`, `9007199254740992`, `99999999999999999999`, `"1"`, `null`, `1.0`, `1e3`} {
		f, err := one(t, `{"count":`+value+`}`)
		if f.integer("count"); *err == nil || !strings.Contains((*err).Error(), "row.count") {
			t.Errorf("%s: the error is %v", value, *err)
		}
	}
	f, err := one(t, `{"count":9007199254740991}`)
	if n := f.integer("count"); *err != nil || n != maxInteger {
		t.Errorf("the largest gives %d (%v)", n, *err)
	}
}

func TestAMissingFieldIsNotNull(t *testing.T) {
	f, err := one(t, `{"mark":null,"Oracle":null}`)
	if d := orNull(f, "mark", fields.decimal); d != nil || *err != nil {
		t.Fatalf("null gives %v (%v)", d, *err)
	}
	if orNull(f, "oracle", fields.decimal); *err == nil || !strings.Contains((*err).Error(), "missing") {
		t.Fatalf("the error is %v", *err)
	}
}

func TestABodyThatIsNotJSONCanBeTriedAgain(t *testing.T) {
	for _, body := range []string{
		"", " ", "NaN", "{", "{}{}", "{} x", "\xff", "\"\xff\"", strings.Repeat("[", 200_000),
	} {
		_, err := decodeJSON([]byte(body))
		if failure, ok := errors.AsType[*ProtocolError](err); !ok || !failure.Retryable {
			t.Errorf("%.10q: the error is %v", body, err)
		}
	}
	if _, err := decodeJSON([]byte(" null\n")); err != nil {
		t.Error(err)
	}
}

func TestAWindowHoldsItsStartAndNotItsEnd(t *testing.T) {
	window := Window{1000, 2000}
	if !window.Contains(1000) || !window.Contains(1999) || window.Contains(2000) || window.Contains(999) {
		t.Error("the window is wrong")
	}
}

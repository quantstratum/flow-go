package flow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"
)

const maxInteger = 1<<53 - 1

// decodeJSON keeps every number as its text. The keys of a map match with their case.
func decodeJSON(body []byte) (any, error) {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	err := decoder.Decode(&value)
	if err == nil {
		_, err = decoder.Token()
	}
	if err != io.EOF || !utf8.Valid(body) || value == nil && len(bytes.TrimSpace(body)) == 0 {
		return nil, &ProtocolError{"the answer is not valid JSON", true}
	}
	return value, nil
}

// fields reads one JSON object. Unknown fields are ignored. The first missing or wrong one is
// kept in err, which all the objects of an answer share, and the reads after it give zeros.
type fields struct {
	values map[string]any
	path   string
	err    *error
}

func readFields(value any, path string, err *error) fields {
	values, ok := value.(map[string]any)
	f := fields{values, path, err}
	if !ok {
		f.fail(path + " is not an object")
	}
	return f
}

func (f fields) fail(message string) {
	if *f.err == nil {
		*f.err = &ProtocolError{Message: message}
	}
}

func (f fields) wrong(name, wanted string) {
	f.fail(fmt.Sprintf("%s.%s is not %s", f.path, name, wanted))
}

func (f fields) get(name string) any {
	value, ok := f.values[name]
	if !ok {
		f.fail(fmt.Sprintf("%s.%s is missing", f.path, name))
	}
	return value
}

func (f fields) text(name string) string {
	value, ok := f.get(name).(string)
	if !ok {
		f.wrong(name, "a string")
	}
	return value
}

func (f fields) boolean(name string) bool {
	value, ok := f.get(name).(bool)
	if !ok {
		f.wrong(name, "a boolean")
	}
	return value
}

func (f fields) integer(name string) int64 {
	number, _ := f.get(name).(json.Number)
	value, err := strconv.ParseInt(string(number), 10, 64)
	if err != nil || value < 0 || value > maxInteger {
		f.wrong(name, "an integer from 0 to 2^53 - 1")
	}
	return value
}

func (f fields) decimal(name string) Decimal {
	text, _ := f.get(name).(string)
	value, err := ParseDecimal(text)
	if err != nil {
		f.wrong(name, fmt.Sprintf("a decimal string of at most %d digits", maxDigits))
	}
	return value
}

// orNull reads a field that is there and can be null, such as orNull(f, "mark", fields.decimal).
func orNull[T any](f fields, name string, read func(fields, string) T) *T {
	if f.get(name) == nil {
		return nil
	}
	return new(read(f, name))
}

func (f fields) child(name string) fields {
	return readFields(f.get(name), f.path+"."+name, f.err)
}

func rows[T any](f fields, name string, read func(fields) T) []T {
	list, ok := f.get(name).([]any)
	if !ok {
		f.wrong(name, "a list")
	}
	result := make([]T, 0, len(list))
	for i, row := range list {
		result = append(result, read(readFields(row, fmt.Sprintf("%s.%s.%d", f.path, name, i), f.err)))
		if *f.err != nil {
			break
		}
	}
	return result
}

func mapOf[T any](f fields, name string, read func(fields, string) T) map[string]T {
	child := f.child(name)
	result := make(map[string]T, len(child.values))
	for key := range child.values {
		result[key] = read(child, key)
	}
	return result
}

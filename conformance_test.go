package flow_test

import (
	"encoding/json"
	"errors"
	"iter"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quantstratum/flow-go"
)

// Every REST example of the contract, through the public client. CONTRACT names its commit.

const exampleKey = "qsk_example_not_a_real_key"

type object = map[string]any

type example struct {
	About   string
	Request struct {
		Method, Path string
		Query        object
		Headers      map[string]string
		Targets      []string
	}
	Response  *exampleAnswer
	Responses []exampleAnswer
	Expected  object
}

type exampleAnswer struct {
	Status  int
	Headers map[string]string
	Body    string
}

func (a exampleAnswer) response() *http.Response {
	response := answer(a.Status, a.Body)
	for name, value := range a.Headers {
		response.Header.Set(name, value)
	}
	return response
}

func parse[T any](t *testing.T, text string) T {
	t.Helper()
	var value T
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func examples(t *testing.T, pattern string, count int) map[string]example {
	t.Helper()
	return load[example](t, pattern, count)
}

func load[T any](t *testing.T, pattern string, count int) map[string]T {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "fixtures", pattern))
	if err != nil || len(paths) != count {
		t.Fatalf("%d examples of %s, want %d (%v)", len(paths), pattern, count, err)
	}
	found := map[string]T{}
	for _, path := range paths {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		decoder := json.NewDecoder(strings.NewReader(string(text)))
		decoder.UseNumber()
		decoder.DisallowUnknownFields()
		var e T
		if err := decoder.Decode(&e); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		found[strings.TrimSuffix(filepath.Base(path), ".json")] = e
	}
	return found
}

// call is one read of an example. The count of pages is nil when the operation has none.
type call struct {
	one   func() (any, error)
	pages func() (int, error)
}

func listCall[T any](one func() (*flow.Page[T], error), pages iter.Seq2[*flow.Page[T], error]) call {
	return call{
		func() (any, error) { return one() },
		func() (int, error) {
			count := 0
			for _, err := range pages {
				if err != nil {
					return count, err
				}
				count++
			}
			return count, nil
		},
	}
}

func prepare(t *testing.T, c *flow.Client, path string, given object) call {
	t.Helper()
	ctx, left := t.Context(), maps.Clone(given)
	take := func(name string) string {
		text, _ := left[name].(string)
		delete(left, name)
		return text
	}
	number := func(value any) int64 {
		n, err := value.(json.Number).Int64()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	var market, interval string
	if path != "/events" {
		market, interval = take("market"), take("interval")
	}
	var options []flow.Option
	for name, value := range left {
		switch name {
		case "from":
			options = append(options, flow.From(number(value)))
		case "to":
			options = append(options, flow.To(number(value)))
		case "limit":
			options = append(options, flow.Limit(number(value)))
		case "cursor":
			options = append(options, flow.Cursor(value.(string)))
		case "market":
			options = append(options, flow.InMarket(value.(string)))
		case "kind":
			options = append(options, flow.OfKind(value.(string)))
		default:
			t.Fatalf("unknown parameter %q", name)
		}
	}
	switch path {
	case "/markets":
		return call{one: func() (any, error) { return c.Markets(ctx, options...) }}
	case "/coverage":
		return call{one: func() (any, error) { return c.Coverage(ctx, market, options...) }}
	case "/history/trades":
		return listCall(func() (*flow.Page[flow.Trade], error) { return c.Trades(ctx, market, options...) },
			c.TradePages(ctx, market, options...))
	case "/history/book":
		return listCall(func() (*flow.Page[flow.Book], error) { return c.Books(ctx, market, options...) },
			c.BookPages(ctx, market, options...))
	case "/history/contexts":
		return listCall(func() (*flow.Page[flow.Context], error) { return c.Contexts(ctx, market, options...) },
			c.ContextPages(ctx, market, options...))
	case "/history/candles":
		return listCall(func() (*flow.Page[flow.Candle], error) { return c.Candles(ctx, market, interval, options...) },
			c.CandlePages(ctx, market, interval, options...))
	case "/history/funding":
		return listCall(func() (*flow.Page[flow.Funding], error) { return c.Funding(ctx, market, options...) },
			c.FundingPages(ctx, market, options...))
	case "/events":
		return listCall(func() (*flow.Page[flow.Event], error) { return c.Events(ctx, options...) },
			c.EventPages(ctx, options...))
	}
	id, ok := strings.CutPrefix(path, "/events/")
	if !ok {
		t.Fatalf("unknown path %q", path)
	}
	return call{one: func() (any, error) { return c.Event(ctx, id) }}
}

// field finds a field of an answer by its name in JSON.
func field(t *testing.T, value reflect.Value, name string) reflect.Value {
	t.Helper()
	if slices.Contains([]string{"trades", "books", "contexts", "candles", "funding", "events"}, name) &&
		value.FieldByName("Rows").IsValid() {
		name = "rows"
	}
	name = strings.ReplaceAll(name, "_", "")
	found := value.FieldByNameFunc(func(field string) bool { return strings.EqualFold(field, name) })
	if !found.IsValid() {
		t.Fatalf("%s has no field %q", value.Type(), name)
	}
	return found
}

func at(t *testing.T, answer any, path string) any {
	t.Helper()
	value := reflect.ValueOf(answer).Elem()
	for part := range strings.SplitSeq(path, ".") {
		if index, err := strconv.Atoi(part); err == nil {
			value = value.Index(index)
		} else {
			value = field(t, value, part)
		}
	}
	return plain(value)
}

// plain gives a leaf as the decoder of the test gives it.
func plain(value reflect.Value) any {
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return nil
		}
		value = value.Elem()
	}
	switch leaf := value.Interface().(type) {
	case int64:
		return json.Number(strconv.FormatInt(leaf, 10))
	case flow.Decimal:
		return leaf.String()
	default:
		return leaf
	}
}

func count(t *testing.T, answer any) int {
	t.Helper()
	value := reflect.ValueOf(answer).Elem()
	for _, name := range []string{"Markets", "Datasets", "Rows"} {
		if list := value.FieldByName(name); list.IsValid() {
			return list.Len()
		}
	}
	t.Fatal("this answer has no rows")
	return 0
}

func compare(t *testing.T, name string, found, want any) {
	t.Helper()
	if !reflect.DeepEqual(found, want) {
		t.Errorf("%s is %#v, want %#v", name, found, want)
	}
}

func number(n int) json.Number { return json.Number(strconv.Itoa(n)) }

func checkAnswer(t *testing.T, answer any, expected object) {
	t.Helper()
	compare(t, "quota_reset_ms", at(t, answer, "limits.quota_reset_ms"), json.Number("1798416000000"))
	for key, want := range expected {
		switch key {
		case "result", "attempts", "waits_ms", "next_query": // The callers compare these.
		case "rows":
			compare(t, key, number(count(t, answer)), want)
		case "end":
			compare(t, key, at(t, answer, "next_cursor") == nil, want)
		case "complete":
			compare(t, key, at(t, answer, "coverage.complete"), want)
		case "gaps":
			compare(t, key, number(len(at(t, answer, "coverage.gaps").([]flow.Gap))), want)
		case "values":
			for path, value := range want.(object) {
				compare(t, path, at(t, answer, path), value)
			}
		default:
			t.Errorf("unknown expectation %q", key)
		}
	}
}

func checkError(t *testing.T, err error, expected object) {
	t.Helper()
	found := object{"code": nil, "retry_after_ms": nil}
	if failure, ok := errors.AsType[*flow.APIError](err); ok {
		found["status"], found["retryable"] = number(failure.Status), failure.Retryable
		if failure.Code != "" {
			found["code"] = failure.Code
		}
		found["retry_after_ms"] = plain(reflect.ValueOf(failure.RetryAfterMS))
	} else if failure, ok := errors.AsType[*flow.ProtocolError](err); ok {
		found["status"], found["retryable"] = number(200), failure.Retryable
	} else {
		t.Fatalf("the error is %v", err)
	}
	for key, want := range expected {
		switch key {
		case "result", "attempts", "waits_ms":
		case "code", "status", "retryable", "retry_after_ms":
			compare(t, key, found[key], want)
		default:
			t.Errorf("unknown expectation %q", key)
		}
	}
}

func checkQuery(t *testing.T, sent *http.Request, want object) {
	t.Helper()
	found := object{}
	for name, values := range sent.URL.Query() {
		found[name] = strings.Join(values, " and ")
	}
	texts := object{}
	for name, value := range want {
		if n, ok := value.(json.Number); ok {
			value = n.String()
		}
		texts[name] = value
	}
	compare(t, "the query", found, texts)
}

func checkRequest(t *testing.T, sent *http.Request, e example) {
	t.Helper()
	compare(t, "the method", sent.Method, e.Request.Method)
	compare(t, "the path", sent.URL.Path, "/api/v1"+e.Request.Path)
	checkQuery(t, sent, e.Request.Query)
	if target := strings.TrimPrefix(sent.URL.RequestURI(), "/api/v1"); e.Request.Targets != nil &&
		!slices.Contains(e.Request.Targets, target) {
		t.Errorf("the target is %s, want one of %v", target, e.Request.Targets)
	}
	compare(t, "the key", sent.Header.Values("Authorization"), []string{"Bearer " + exampleKey})
	for name, value := range e.Request.Headers {
		compare(t, name, sent.Header.Get(name), value)
	}
}

func TestExamples(t *testing.T) {
	for name, e := range examples(t, "rest-*.json", 41) {
		t.Run(name, func(t *testing.T) {
			var sent []*http.Request
			last := false
			c := newClient(t, flow.Config{BaseURL: "https://flow.test/api/v1", Attempts: 1},
				func(request *http.Request) (*http.Response, error) {
					sent = append(sent, request)
					reply := *e.Response
					if last && len(sent) > 1 {
						body := parse[object](t, reply.Body)
						body["page"] = object{"next": nil}
						text, err := json.Marshal(body)
						if err != nil {
							t.Fatal(err)
						}
						reply.Body = string(text)
					}
					return reply.response(), nil
				})
			read := prepare(t, c, e.Request.Path, e.Request.Query)
			result, err := read.one()
			if len(sent) != 1 {
				t.Fatalf("%d requests, want 1", len(sent))
			}
			checkRequest(t, sent[0], e)
			switch e.Expected["result"] {
			case "error":
				checkError(t, err, e.Expected)
			case "ok":
				if err != nil {
					t.Fatal(err)
				}
				checkAnswer(t, result, e.Expected)
			default:
				t.Fatalf("unknown result %v", e.Expected["result"])
			}
			if next, ok := e.Expected["next_query"]; ok {
				sent, last = nil, true
				pages, err := read.pages()
				if err != nil || pages != 2 || len(sent) != 2 {
					t.Fatalf("%d pages and %d requests, want 2 (%v)", pages, len(sent), err)
				}
				checkQuery(t, sent[1], next.(object))
			}
		})
	}
}

func TestKindsNotExamined(t *testing.T) {
	e := examples(t, "rest-events-kind-*.json", 1)["rest-events-kind-not-examined"]
	one := flow.Unexamined{Kind: "depth-shock", FromMS: 1798286400000, ToMS: 1798372800000, Reason: "not_applied"}
	for name, want := range map[string][]flow.Unexamined{"one": {one}, "none": {}, "absent": nil} {
		t.Run(name, func(t *testing.T) {
			body := parse[object](t, e.Response.Body)
			switch name {
			case "none":
				body["coverage"].(object)["not_examined"] = []any{}
			case "absent":
				delete(body["coverage"].(object), "not_examined")
			}
			text, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			c := newClient(t, flow.Config{}, func(*http.Request) (*http.Response, error) {
				return answer(200, string(text)), nil
			})
			page, err := c.Events(t.Context(), flow.InMarket("SOL"), flow.OfKind("depth-shock"))
			if err != nil {
				t.Fatal(err)
			}
			// It tells nil from empty.
			if found := page.Coverage.NotExamined; !reflect.DeepEqual(found, want) {
				t.Errorf("%#v, want %#v", found, want)
			}
		})
	}
}

func TestRetries(t *testing.T) {
	for name, e := range examples(t, "retry-*.json", 2) {
		t.Run(name, func(t *testing.T) {
			// The clock of the bubble jumps over the waits and measures them exactly.
			synctest.Test(t, func(t *testing.T) {
				var times []time.Time
				c := newClient(t, flow.Config{}, func(request *http.Request) (*http.Response, error) {
					checkRequest(t, request, e)
					times = append(times, time.Now())
					if len(times) > len(e.Responses) {
						t.Fatal("a request too many")
					}
					return e.Responses[len(times)-1].response(), nil
				})
				result, err := prepare(t, c, e.Request.Path, e.Request.Query).one()
				if e.Expected["result"] == "error" {
					checkError(t, err, e.Expected)
				} else if err != nil {
					t.Fatal(err)
				} else {
					checkAnswer(t, result, e.Expected)
				}
				compare(t, "attempts", number(len(times)), e.Expected["attempts"])
				waits := e.Expected["waits_ms"].([]any)
				if len(waits) != len(times)-1 {
					t.Fatalf("%d waits, want %d", len(times)-1, len(waits))
				}
				for i, wait := range waits {
					least, _ := wait.(json.Number).Int64()
					if found := times[i+1].Sub(times[i]).Milliseconds(); found < least {
						t.Errorf("wait %d is %d ms, want %d or more", i, found, least)
					}
				}
			})
		})
	}
}

// free are the objects whose names are data and not fields.
var free = []string{"unavailable", "parameters", "metrics"}

// same compares every field of an answer with the JSON that it came from.
func same(t *testing.T, path string, raw any, value reflect.Value) {
	t.Helper()
	switch raw := raw.(type) {
	case object:
		for name, child := range raw {
			switch {
			case strings.HasPrefix(name, "a_new_") || strings.HasPrefix(name, "another_new_"):
			case name == "page":
				compare(t, path+".page", plain(value.FieldByName("NextCursor")), child.(object)["next"])
			case value.Kind() == reflect.Map:
				same(t, path+"."+name, child, value.MapIndex(reflect.ValueOf(name)))
			default:
				same(t, path+"."+name, child, field(t, value, name))
			}
		}
	case []any:
		if value.Len() != len(raw) {
			t.Fatalf("%s has %d rows, want %d", path, value.Len(), len(raw))
		}
		for i, child := range raw {
			same(t, path+"."+strconv.Itoa(i), child, value.Index(i))
		}
	default:
		compare(t, path, plain(value), raw)
	}
}

// broken gives the body once for each field, without it, and once with its name in capitals.
func broken(raw any, whole any, give func(name string, body any)) {
	switch raw := raw.(type) {
	case object:
		for _, name := range slices.Collect(maps.Keys(raw)) {
			value := raw[name]
			if strings.Contains(name, "_new_") {
				continue
			}
			// The only field that can be left out.
			if name != "not_examined" {
				delete(raw, name)
				give(name+" is missing", whole)
				raw[strings.ToUpper(name)] = value
				give(name+" in capitals", whole)
				delete(raw, strings.ToUpper(name))
				raw[name] = value
			}
			if !slices.Contains(free, name) {
				broken(value, whole, give)
			}
		}
	case []any:
		for _, child := range raw {
			broken(child, whole, give)
		}
	}
}

func TestEveryFieldIsReadAndRequired(t *testing.T) {
	for name, e := range examples(t, "rest-*.json", 41) {
		if e.Expected["result"] != "ok" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			body := e.Response.Body
			c := newClient(t, flow.Config{}, func(*http.Request) (*http.Response, error) {
				return answer(200, body), nil
			})
			read := prepare(t, c, e.Request.Path, e.Request.Query)
			result, err := read.one()
			if err != nil {
				t.Fatal(err)
			}
			raw := parse[object](t, body)
			same(t, "answer", raw, reflect.ValueOf(result).Elem())
			broken(raw, raw, func(name string, whole any) {
				text, err := json.Marshal(whole)
				if err != nil {
					t.Fatal(err)
				}
				body = string(text)
				_, err = read.one()
				failure, ok := errors.AsType[*flow.ProtocolError](err)
				if !ok || failure.Retryable || !strings.Contains(failure.Message, "is missing") {
					t.Errorf("%s: the error is %v", name, err)
				}
			})
		})
	}
}

package flow

// Text such as a side, a kind or a reason is kept as it came, since new values can be added.

// Meta is the origin of an answer. Calculation is nil for observed data.
type Meta struct {
	RequestID   string
	GeneratedMS int64
	Source      string
	Calculation *string
}

func readMeta(f fields) Meta {
	return Meta{
		RequestID:   f.text("request_id"),
		GeneratedMS: f.integer("generated_ms"),
		Source:      f.text("source"),
		Calculation: orNull(f, "calculation", fields.text),
	}
}

// Window is the times t with FromMS <= t < ToMS.
type Window struct {
	FromMS int64
	ToMS   int64
}

// Contains says if a time is in the window.
func (w Window) Contains(ms int64) bool { return w.FromMS <= ms && ms < w.ToMS }

func readWindow(f fields) Window {
	return Window{FromMS: f.integer("from_ms"), ToMS: f.integer("to_ms")}
}

// Gap is a part [FromMS, ToMS) of the window where data can be missing. It is never a zero.
type Gap struct {
	FromMS int64
	ToMS   int64
	Reason string
}

func readGap(f fields) Gap {
	return Gap{FromMS: f.integer("from_ms"), ToMS: f.integer("to_ms"), Reason: f.text("reason")}
}

// Unexamined is a kind of event that Flow did not look for in the part [FromMS, ToMS) of the
// window. Reason is such as not_applied or no_level, and other values can be added.
type Unexamined struct {
	Kind   string
	FromMS int64
	ToMS   int64
	Reason string
}

func readUnexamined(f fields) Unexamined {
	return Unexamined{
		Kind:   f.text("kind"),
		FromMS: f.integer("from_ms"),
		ToMS:   f.integer("to_ms"),
		Reason: f.text("reason"),
	}
}

// Coverage is what is missing. No rows and Complete is a quiet market. No rows and a gap is not
// known.
type Coverage struct {
	Dataset   string
	Complete  bool
	ThroughMS *int64
	Gaps      []Gap
	// NotExamined comes only in the events of one market: the kinds that Flow did not look for,
	// also when Complete is true. Empty is that it looked for all. Nil is that it does not say.
	NotExamined []Unexamined
}

func readCoverage(f fields) Coverage {
	coverage := Coverage{
		Dataset:   f.text("dataset"),
		Complete:  f.boolean("complete"),
		ThroughMS: orNull(f, "through_ms", fields.integer),
		Gaps:      rows(f, "gaps", readGap),
	}
	if _, ok := f.values["not_examined"]; ok {
		coverage.NotExamined = rows(f, "not_examined", readUnexamined)
	}
	return coverage
}

// Market is one market of the catalog. Dex is empty for the main list of the venue.
type Market struct {
	Market       string
	Kind         string
	Dex          string
	Base         string
	Quote        string
	SizeDecimals int64
	Delisted     bool
}

func readMarket(f fields) Market {
	return Market{
		Market:       f.text("market"),
		Kind:         f.text("kind"),
		Dex:          f.text("dex"),
		Base:         f.text("base"),
		Quote:        f.text("quote"),
		SizeDecimals: f.integer("size_decimals"),
		Delisted:     f.boolean("delisted"),
	}
}

// Trade is one print. Side is what the venue publishes and does not say who took liquidity.
type Trade struct {
	EventMS    int64
	ReceivedMS int64
	TradeID    int64
	Side       string
	Price      Decimal
	Size       Decimal
}

func readTrade(f fields) Trade {
	return Trade{
		EventMS:    f.integer("event_ms"),
		ReceivedMS: f.integer("received_ms"),
		TradeID:    f.integer("trade_id"),
		Side:       f.text("side"),
		Price:      f.decimal("price"),
		Size:       f.decimal("size"),
	}
}

// Level is one level of a book. Orders is nil when it was not kept.
type Level struct {
	Price  Decimal
	Size   Decimal
	Orders *int64
}

func readLevel(f fields) Level {
	return Level{
		Price:  f.decimal("price"),
		Size:   f.decimal("size"),
		Orders: orNull(f, "orders", fields.integer),
	}
}

// Book is one recorded book. Two of them do not say what happened in between.
type Book struct {
	EventMS    int64
	ReceivedMS int64
	Bids       []Level
	Asks       []Level
}

func readBook(f fields) Book {
	return Book{
		EventMS:    f.integer("event_ms"),
		ReceivedMS: f.integer("received_ms"),
		Bids:       rows(f, "bids", readLevel),
		Asks:       rows(f, "asks", readLevel),
	}
}

// Context is one sample. A measure that is nil has its reason in Unavailable. A zero was observed.
type Context struct {
	ReceivedMS    int64
	Mark          *Decimal
	Oracle        *Decimal
	OpenInterest  *Decimal
	FundingHourly *Decimal
	Volume24h     *Decimal
	Unavailable   map[string]string
}

func readContext(f fields) Context {
	return Context{
		ReceivedMS:    f.integer("received_ms"),
		Mark:          orNull(f, "mark", fields.decimal),
		Oracle:        orNull(f, "oracle", fields.decimal),
		OpenInterest:  orNull(f, "open_interest", fields.decimal),
		FundingHourly: orNull(f, "funding_hourly", fields.decimal),
		Volume24h:     orNull(f, "volume_24h", fields.decimal),
		Unavailable:   mapOf(f, "unavailable", fields.text),
	}
}

// Candle is one candle [OpenMS, CloseMS). Partial says that a part was not recorded.
type Candle struct {
	OpenMS      int64
	CloseMS     int64
	Open        Decimal
	High        Decimal
	Low         Decimal
	Close       Decimal
	Volume      Decimal
	VolumeQuote Decimal
	Trades      int64
	Partial     bool
}

func readCandle(f fields) Candle {
	return Candle{
		OpenMS:      f.integer("open_ms"),
		CloseMS:     f.integer("close_ms"),
		Open:        f.decimal("open"),
		High:        f.decimal("high"),
		Low:         f.decimal("low"),
		Close:       f.decimal("close"),
		Volume:      f.decimal("volume"),
		VolumeQuote: f.decimal("volume_quote"),
		Trades:      f.integer("trades"),
		Partial:     f.boolean("partial"),
	}
}

// Funding is one settlement. The rate is a fraction for one hour: 0.0000125 is 0.00125%.
type Funding struct {
	EventMS    int64
	RateHourly Decimal
	Premium    *Decimal
}

func readFunding(f fields) Funding {
	return Funding{
		EventMS:    f.integer("event_ms"),
		RateHourly: f.decimal("rate_hourly"),
		Premium:    orNull(f, "premium", fields.decimal),
	}
}

// Event is one event found by a rule. Before KnownMS nobody could know it.
type Event struct {
	ID         string
	Market     string
	Kind       string
	Rule       string
	State      string
	StartMS    int64
	EndMS      int64
	KnownMS    int64
	Parameters map[string]string
	// Metrics has a decimal or a word in each value, such as buy in reported_side. Use ParseDecimal
	// only on one that you know.
	Metrics map[string]string
}

func readEvent(f fields) Event {
	return Event{
		ID:         f.text("id"),
		Market:     f.text("market"),
		Kind:       f.text("kind"),
		Rule:       f.text("rule"),
		State:      f.text("state"),
		StartMS:    f.integer("start_ms"),
		EndMS:      f.integer("end_ms"),
		KnownMS:    f.integer("known_ms"),
		Parameters: mapOf(f, "parameters", fields.text),
		Metrics:    mapOf(f, "metrics", fields.text),
	}
}

// MarketList is the catalog. CatalogMS is the time of the list of the venue.
type MarketList struct {
	Meta      Meta
	CatalogMS int64
	Markets   []Market
	Limits    Limits
}

// CoverageReport is what Flow recorded of one market: trades, book and contexts. Candles, funding
// and events say theirs in their own answer.
type CoverageReport struct {
	Meta     Meta
	Market   string
	Window   Window
	Datasets []Coverage
	Limits   Limits
}

// EventAnswer is one event with its origin.
type EventAnswer struct {
	Meta   Meta
	Event  Event
	Limits Limits
}

// Page is one page of a list. Only a nil NextCursor is the end: a page can have no rows.
type Page[T any] struct {
	Meta Meta
	// Market is empty in a list of events.
	Market string
	Window Window
	// Coverage is of the whole window in every page. Rows inside a gap are real, but there can be
	// more.
	Coverage   Coverage
	Rows       []T
	NextCursor *string
	// Withheld is only for events: how many of this page a data quality decision holds back.
	Withheld *int64
	Limits   Limits
}

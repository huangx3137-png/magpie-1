package usage

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/settings"
)

const summaryCacheSessions = 1024

type summaryEntry struct {
	version uint64
	meta    string
	// value keeps the top summaryCacheSessions sessions only, of its
	// SessionCount
	value Summary
}

// summaryKey is a period as read in a zone: each reader's zone (Zone) has
// days of its own, and readers in two zones don't put each other's out.
type summaryKey struct {
	p    Period
	zone *time.Location
}

// summaryFlight is one fold in progress for a key at a version: the readers
// that missed the cache for it wait on done and take val, so a busy gateway
// that polls the panel and the pages at once works the log out once instead
// of once per reader (#8494). Its value is the fold's, so no reader sees a
// log older than the one it read.
type summaryFlight struct {
	done chan struct{}
	val  Summary
}

var summaries struct {
	sync.Mutex
	entries  map[summaryKey]summaryEntry
	inflight map[summaryFlightKey]*summaryFlight
	worked   int // how many summaries were worked out, for the tests
}

// summaryFlightKey names a fold: a key as read at one version of the log
// with one state key. Two readers at the same version share the fold; a
// newer append makes a new version, and the next reader folds that.
type summaryFlightKey struct {
	k       summaryKey
	version uint64
	meta    string
}

func indexedSummary(p Period, now time.Time) Summary { return topSummary(p, now, -1) }

// ReadAhead parses the log into its index and works out today's summary in
// this computer's zone, for magpie to run as it starts: the first reader,
// the tray panel's line of today's calls, finds both done. Parsing the log
// cold took 0.33 s at 2 MB and 0.77 s at 40 MB on one core, and the
// panel's numbers waited for it on the first open after a start
// (CyberCaius on Discord). A reader that comes while it runs waits for the
// same parse, never a second.
func ReadAhead() { SummarizeTopIn(Today, summaryCacheSessions, nil) }

// SummarizeTop is Summarize with only the top n sessions by tokens (all of
// them for n < 0); SessionCount says how many the period has. It is what a page that
// shows a few of them or none asks for: a summary of more than
// summaryCacheSessions sessions is kept with those only, and Summarize, which
// gives every one, works it out again each time. Over a long history
// (Vantiboo1ean, ~750k requests in ~84k sessions) that was every refresh of
// the Usage page and the TUI, and the page was sent all 84k.
func SummarizeTop(p Period, n int) Summary { return topSummary(p, localNow(), n) }

// SummarizeTopIn is SummarizeTop with the period's days and the chart's
// hours read in zone (Zone gives it), the reader's: the Usage page's.
func SummarizeTopIn(p Period, n int, zone *time.Location) Summary {
	if zone == nil {
		zone = Zone("")
	}
	return topSummary(p, Clock().In(zone), n)
}

func topSummary(p Period, now time.Time, n int) Summary {
	p = p.shown()
	snapshot := readLogSnapshot()
	work := func() Summary {
		summaries.Lock()
		summaries.worked++
		summaries.Unlock()
		return summarizeFrom(p, now, snapshot.first, snapshot.keyProviders, func(fn func(Record)) { snapshot.visit(p.Since(now), fn) })
	}
	if p.IsRange() || p.Last() > 0 {
		// a picked range is read afresh each time, so ranges never pile up
		// in the cache (#1492), and so is a rolling window, whose start
		// moves with the clock though the log hasn't changed (#2075)
		return topOf(work(), n)
	}
	meta := usagePriceCacheKey(now)
	summaries.Lock()
	k := summaryKey{p, now.Location()}
	old, ok := summaries.entries[k]
	summaries.Unlock()
	if ok && old.version == snapshot.version && old.meta == meta && (n >= 0 && n <= len(old.value.Sessions) || old.value.SessionCount == len(old.value.Sessions)) {
		return topOf(cloneSummary(old.value), n)
	}
	value := fold(k, p, now, snapshot, meta)
	return topOf(value, n)
}

// fold works out k's summary over snapshot at version, or joins a fold
// already working it out for the same key, version and state: a busy
// gateway's readers (the menu bar's line, the pages polling it) missed the
// cache together and each worked the whole log out again (#8494). The
// answer is the fold's, at the version the reader read, so it is never
// older than that read.
func fold(k summaryKey, p Period, now time.Time, snapshot *logSnapshot, meta string) Summary {
	fk := summaryFlightKey{k, snapshot.version, meta}
	summaries.Lock()
	if f, ok := summaries.inflight[fk]; ok {
		summaries.Unlock()
		<-f.done
		return cloneSummary(f.val)
	}
	if summaries.inflight == nil {
		summaries.inflight = map[summaryFlightKey]*summaryFlight{}
	}
	f := &summaryFlight{done: make(chan struct{})}
	summaries.inflight[fk] = f
	summaries.worked++
	summaries.Unlock()

	value := foldSummary(k, p, now, snapshot, meta)
	// the cache keeps a copy with the top sessions only; the answer has as
	// many as asked
	kept := value
	kept.Sessions = kept.Sessions[:min(len(kept.Sessions), summaryCacheSessions)]
	kept = cloneSummary(kept)
	summaries.Lock()
	if previous := summaries.entries[k]; previous.version <= snapshot.version {
		if summaries.entries == nil {
			summaries.entries = map[summaryKey]summaryEntry{}
		}
		summaries.entries[k] = summaryEntry{snapshot.version, meta, kept}
	}
	f.val = cloneSummary(value)
	delete(summaries.inflight, fk)
	summaries.Unlock()
	close(f.done)
	return value
}

// topOf is s with its top n sessions (all for n < 0).
func topOf(s Summary, n int) Summary {
	if n >= 0 && len(s.Sessions) > n {
		s.Sessions = s.Sessions[:n:n]
	}
	return s
}

// CloneSummary is s with slices of its own, for a cache that hands one
// summary to several readers, each of whom owns what it is given.
func CloneSummary(s Summary) Summary { return cloneSummary(s) }

// SummaryStateKey is what a summary of a period read in zone (nil, this
// computer's) depends on besides the log: settings (the user's clears
// among them), providers, prices, the catalog, the usage names, the
// agents counted, the day and the zone. A cache that keeps a summary
// while the log grows keys on it, so no other change waits behind it.
func SummaryStateKey(zone *time.Location) string {
	if zone == nil {
		zone = Zone("")
	}
	return usagePriceCacheKey(Clock().In(zone))
}

// The exported result remains owned by its caller.
func cloneSummary(s Summary) Summary {
	s.Series = slices.Clone(s.Series)
	s.Agents = slices.Clone(s.Agents)
	s.Models = slices.Clone(s.Models)
	s.ProviderKeys = slices.Clone(s.ProviderKeys)
	s.Accounts = slices.Clone(s.Accounts)
	s.CallerKeys = slices.Clone(s.CallerKeys)
	s.Sessions = slices.Clone(s.Sessions)
	return s
}

// usagePriceCacheKey invalidates priced views when local prices or provider feeds change.
func usagePriceCacheKey(now time.Time) string {
	// one catalog for the providers and the group names read below (#5978)
	defer provider.Hold()()
	_, offset := now.Zone()
	meta := fmt.Sprintf("%s|%s|%s|%s|%s|%s|%d", statKey(settings.Path()), statKey(provider.Path())+provider.KeyRatesKey(), pricesKey(), liveListKey("antigravity"), now.Format("2006-01-02"), now.Location(), offset)
	// Sign-ins and plugin lists can change independently of providers.json.
	// Their identity and price feeds affect both grouping and historical costs.
	h := sha256.New()
	st := settings.Load()
	prices, _ := json.Marshal(st.ModelPrices)
	aliases := provider.UsageRenames().Key()
	// the providers, their plans and the names models' usage is counted
	// under (which the groups key on), kept while nothing they come from
	// changed: built at each Usage poll, they were a fifth of what a page
	// left open allocated
	providers, ids := provider.UsagePriceKey()
	fmt.Fprint(h, string(prices), string(aliases), providers)
	for _, id := range ids {
		fmt.Fprint(h, liveListKey(id))
	}
	meta += fmt.Sprintf("|%x", h.Sum(nil))
	// and the clients the user counts as agents (#1958)
	return meta + "|" + clientAgentsKey()
}

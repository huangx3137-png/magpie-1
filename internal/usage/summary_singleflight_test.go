package usage

import (
	"sync"
	"testing"
	"time"
)

func foldTimes() int {
	summaries.Lock()
	defer summaries.Unlock()
	return summaries.worked
}

// The readers that come at once over one log and one set of settings (the
// pages polling, the menu bar's line, a TUI) fold it once, not once each:
// a busy gateway's 210 requests a minute had them all folding at the same
// time, 8 to 10 s of CPU apiece (#8494). Concurrent misses for one key at
// one version fold once, and every reader is answered from that fold.
func TestUsageConcurrentReadersFoldOnceSingleflight(t *testing.T) {
	pageHome(t)
	holdClock(t, time.Date(2026, 9, 30, 12, 0, 0, 0, time.Local))
	settleLogClock(t)
	historyLog(t, 400)
	summaries.Lock()
	summaries.entries = nil // nothing to answer from, all of them fold
	summaries.Unlock()
	before := foldTimes()
	const readers = 12
	var wg sync.WaitGroup
	got := make([]Summary, readers)
	wg.Add(readers)
	for i := range readers {
		go func(i int) {
			defer wg.Done()
			got[i] = SummarizeTop(Today, 100)
		}(i)
	}
	wg.Wait()
	if n := foldTimes() - before; n != 1 {
		t.Fatalf("%d readers of one log folded it %d times", readers, n)
	}
	for i := 1; i < readers; i++ {
		if got[i].Totals != got[0].Totals {
			t.Fatalf("reader %d: %+v, reader 0: %+v", i, got[i].Totals, got[0].Totals)
		}
	}
}

// A reader that comes after an append reads the newer version, so it is
// never handed a log older than the one it read.
func TestUsageFoldJoinsOnlyTheSameVersion(t *testing.T) {
	pageHome(t)
	holdClock(t, time.Date(2026, 9, 30, 12, 0, 0, 0, time.Local))
	historyLog(t, 50)
	Append(Record{Time: Clock(), Agent: "codex", Provider: "relay", Model: "m", Session: "s", Input: 1})
	first := SummarizeTop(Today, 100)
	Append(Record{Time: Clock(), Agent: "codex", Provider: "relay", Model: "m", Session: "s", Input: 1})
	after := SummarizeTop(Today, 100)
	if after.Totals.Calls != first.Totals.Calls+1 {
		t.Fatalf("a reader after an append saw %d calls, want %d", after.Totals.Calls, first.Totals.Calls+1)
	}
}

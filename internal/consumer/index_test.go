package consumer

import (
	"testing"

	"github.com/RaghavG0/ikafka-pcdd/internal/workload"
)

func TestIndexLookup(t *testing.T) {
	ix := NewIndex()
	ix.Add(1, 1, IndexEntry{Offset: 0, EventType: "CO", EventID: "a"})
	ix.Add(1, 1, IndexEntry{Offset: 1, EventType: "PM2.5", EventID: "b"})
	ix.Add(1, 2, IndexEntry{Offset: 2, EventType: "PM2.5", EventID: "c"})
	ix.Add(2, 1, IndexEntry{Offset: 3, EventType: "CO", EventID: "d"})
	if ix.Len() != 4 {
		t.Fatalf("len %d", ix.Len())
	}
	got := ix.Lookup([]workload.SlotRef{{Round: 1, Slot: 1}, {Round: 1, Slot: 2}}, []string{"PM2.5"})
	if len(got) != 2 || got[0].EventID != "b" || got[1].EventID != "c" {
		t.Fatalf("key-filtered lookup: %+v", got)
	}
	if got := ix.Lookup([]workload.SlotRef{{Round: 2, Slot: 1}}, nil); len(got) != 1 || got[0].EventID != "d" {
		t.Fatalf("unfiltered lookup: %+v", got)
	}
	if got := ix.Lookup([]workload.SlotRef{{Round: 9, Slot: 9}}, nil); len(got) != 0 {
		t.Fatal("unknown slot should be empty")
	}
}

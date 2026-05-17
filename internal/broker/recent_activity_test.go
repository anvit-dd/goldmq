package broker

import (
	"testing"
	"time"
)

func TestRecentActivityBounded(t *testing.T) {
	b := NewBroker()
	b.recentCap = 3
	for i := 0; i < 5; i++ {
		b.recordEvent(Event{
			Type:  "publish",
			Topic: "topic",
			Time:  time.Unix(int64(i), 0),
		})
	}

	recent := b.SnapshotRecent()
	if len(recent) != 3 {
		t.Fatalf("expected 3 recent events, got %d", len(recent))
	}
	if recent[0].Time.Unix() != 2 || recent[2].Time.Unix() != 4 {
		t.Fatalf("unexpected event order: %+v", recent)
	}
}

func TestRecentActivitySnapshotCopiesState(t *testing.T) {
	b := NewBroker()
	b.recordEvent(Event{Type: "connect", ClientID: "client-a", Time: time.Unix(1, 0)})

	first := b.SnapshotRecent()
	if len(first) != 1 {
		t.Fatalf("expected 1 event, got %d", len(first))
	}
	first[0].Type = "mutated"

	second := b.SnapshotRecent()
	if second[0].Type != "connect" {
		t.Fatalf("snapshot leaked mutation: %+v", second[0])
	}
}

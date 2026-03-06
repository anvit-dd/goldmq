package broker

import "testing"

func TestTopicRegistryMatch_CombinesExactPlusHash(t *testing.T) {
	tr := CreateTopicRegistry()
	_ = tr.Add("home/kitchen/temp", "c1", 0)
	_ = tr.Add("home/+/temp", "c2", 1)
	_ = tr.Add("home/#", "c3", 0)

	matches := tr.Match("home/kitchen/temp")
	if len(matches) != 3 {
		t.Fatalf("expected 3 matches, got %d", len(matches))
	}
	if matches["c1"] != 0 || matches["c2"] != 1 || matches["c3"] != 0 {
		t.Fatalf("unexpected matches: %#v", matches)
	}
}

func TestTopicRegistryMatch_UsesHighestQoSPerClient(t *testing.T) {
	tr := CreateTopicRegistry()
	_ = tr.Add("a/+/c", "same", 0)
	_ = tr.Add("a/b/#", "same", 1)

	matches := tr.Match("a/b/c")
	if qos, ok := matches["same"]; !ok || qos != 1 {
		t.Fatalf("expected same client qos=1, got matches=%#v", matches)
	}
}

func TestTopicRegistryRemoveClient_RemovesFromAllNodes(t *testing.T) {
	tr := CreateTopicRegistry()
	_ = tr.Add("x/+/z", "gone", 0)
	_ = tr.Add("x/#", "gone", 1)
	_ = tr.Add("x/y/z", "stay", 0)

	tr.RemoveClient("gone")
	matches := tr.Match("x/y/z")
	if _, ok := matches["gone"]; ok {
		t.Fatalf("expected removed client to be absent: %#v", matches)
	}
	if _, ok := matches["stay"]; !ok {
		t.Fatalf("expected remaining client to still match: %#v", matches)
	}
}

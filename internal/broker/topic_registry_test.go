package broker

import "testing"

func TestTopicRegistryWildcardMatch(t *testing.T) {
	tr := CreateTopicRegistry()
	if err := tr.Add("sensors/+/temp", "client-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Add("sensors/#", "client-b", 2); err != nil {
		t.Fatal(err)
	}
	matches := tr.Match("sensors/kitchen/temp")
	if matches["client-a"] != 1 {
		t.Fatalf("client-a missing: %+v", matches)
	}
	if matches["client-b"] != 2 {
		t.Fatalf("client-b missing: %+v", matches)
	}
}

func TestTopicRegistryRemove(t *testing.T) {
	tr := CreateTopicRegistry()
	if err := tr.Add("a/b", "client-a", 1); err != nil {
		t.Fatal(err)
	}
	tr.Remove("a/b", "client-a")
	if got := tr.Match("a/b"); len(got) != 0 {
		t.Fatalf("expected no matches, got %+v", got)
	}
}

func TestTopicMatchesFilter(t *testing.T) {
	tests := map[string]bool{
		"sensors/+/temp|sensors/kitchen/temp": true,
		"sensors/#|sensors/kitchen/temp":      true,
		"sensors/+/temp|sensors/temp":         false,
	}
	for key, want := range tests {
		sep := 0
		for i := range key {
			if key[i] == '|' {
				sep = i
				break
			}
		}
		if got := topicMatchesFilter(key[:sep], key[sep+1:]); got != want {
			t.Fatalf("%s got %v want %v", key, got, want)
		}
	}
}

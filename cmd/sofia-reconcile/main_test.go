package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestS0EvidenceDecisions(t *testing.T) {
	cases := []struct {
		name string
		in   evidence
		want string
	}{
		{"legacy", evidence{Case: "a", Kind: "legacy"}, "legacy_pending"},
		{"processor conflict", evidence{Case: "b", Kind: "conflict", Conflict: true}, "conflict"},
		{"confirmed receipt", evidence{Case: "c", Kind: "receipt", Receipt: "confirmed"}, "receipt_confirmed"},
		{"human ownership", evidence{Case: "d", Kind: "human", Human: true}, "human_intervention"},
		{"expired uncertain", evidence{Case: "e", Kind: "expired", Expired: true}, "expired_uncertain"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := decide(tc.in)
			if got.Disposition != tc.want || got.ReplayAllowed {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestRegressionUnknownAndConcurrencyNeverReplay(t *testing.T) {
	for _, e := range []evidence{{Case: "u", Kind: "unknown", Receipt: "unknown"}, {Case: "c", Kind: "unknown", Concurrent: true}, {Case: "r", Kind: "receipt", Receipt: "absent"}} {
		if d := decide(e); d.ReplayAllowed {
			t.Fatalf("unsafe replay for %+v", e)
		}
	}
}

func TestLegacyPrecedenceAndNoReplayOnKnownReceipt(t *testing.T) {
	if d := decide(evidence{Case: "x", Kind: "legacy", Receipt: "confirmed", Human: true}); d.Disposition != "legacy_pending" || d.ReplayAllowed {
		t.Fatalf("got %+v", d)
	}
}

func TestRunRejectsUnsanitizedFields(t *testing.T) {
	var out bytes.Buffer
	err := run(strings.NewReader(`[{"case":"x","kind":"unknown","message":"private"}]`), &out)
	if err == nil {
		t.Fatal("expected unknown field rejection")
	}
}

func TestRunRejectsTrailingJSON(t *testing.T) {
	var out bytes.Buffer
	if err := run(strings.NewReader(`[{"case":"x","kind":"unknown"}] []`), &out); err == nil {
		t.Fatal("expected trailing JSON rejection")
	}
}

func TestRunSafeLabelsAndNoReplay(t *testing.T) {
	for _, raw := range []string{
		`[{"case":"private-marker","kind":"legacy"}]`,
		`[{"case":"C1","kind":"legacy","private-marker":true}]`,
		`[{"case":"C1","kind":"unknown"},{"case":"C1","kind":"legacy"}]`,
	} {
		var out bytes.Buffer
		if err := run(strings.NewReader(raw), &out); err == nil || strings.Contains(err.Error(), "private-marker") || out.Len() != 0 {
			t.Fatal("unsafe input handling")
		}
	}
	var out bytes.Buffer
	if err := run(strings.NewReader(`[{"case":"C1","kind":"human"}]`), &out); err != nil || !strings.Contains(out.String(), "human_intervention") {
		t.Fatal("missing human review")
	}
}

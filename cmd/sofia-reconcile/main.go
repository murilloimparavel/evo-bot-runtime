// Command sofia-reconcile is a read-only simulator. It accepts synthetic,
// sanitized evidence and emits a decision aid. It never connects to services.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
)

type evidence struct {
	Case       string `json:"case"`
	Kind       string `json:"kind"`    // legacy, conflict, receipt, human, expired, unknown
	Receipt    string `json:"receipt"` // confirmed, absent, unknown
	Human      bool   `json:"human_intervention"`
	Expired    bool   `json:"expired"`
	Concurrent bool   `json:"concurrent"`
	Conflict   bool   `json:"conflict"`
}

type decision struct {
	Case          string `json:"case"`
	Disposition   string `json:"disposition"`
	NextStep      string `json:"next_step"`
	ReplayAllowed bool   `json:"replay_allowed"`
}

func decide(e evidence) decision {
	d := decision{Case: e.Case, Disposition: "human_review", NextStep: "Preserve evidence and request an authorized human review; do not replay.", ReplayAllowed: false}
	switch {
	case e.Kind == "legacy":
		d.Disposition = "legacy_pending"
		d.NextStep = "Compare order, current CRM state, receipts, and human activity. Resolve individually before any migration; do not auto-replay."
	case e.Receipt == "confirmed":
		d.Disposition = "receipt_confirmed"
		d.NextStep = "Treat delivery as confirmed and reconcile its outcome. Do not resend."
	case e.Human || e.Kind == "human":
		d.Disposition = "human_intervention"
		d.NextStep = "Confirm ownership and current conversation state with the human operator. Keep the turn blocked until reviewed."
	case e.Conflict || e.Kind == "conflict":
		d.Disposition = "conflict"
		d.NextStep = "Compare stable batch identity and stored outcome. Preserve both records and escalate; never overwrite or repeat an uncertain effect."
	case e.Concurrent:
		d.Disposition = "concurrent_execution"
		d.NextStep = "Wait for the current lease or verify its outcome after expiry. Do not start a competing execution."
	case e.Expired || e.Kind == "expired":
		d.Disposition = "expired_uncertain"
		d.NextStep = "Check receipts and external effects. Expiration alone does not prove non-delivery; keep blocked pending human review."
	case e.Kind == "receipt" && e.Receipt == "absent":
		d.Disposition = "receipt_absent"
		d.NextStep = "Absence of a receipt is inconclusive. Check the channel and human history, then resolve manually."
	case e.Kind == "unknown" || e.Receipt == "unknown":
		d.Disposition = "outcome_unknown"
		d.NextStep = "Preserve the pending turn and investigate the channel receipt and human history. Do not replay while outcome is unknown."
	}
	return d
}

func run(r io.Reader, w io.Writer) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields() // Reject content, credentials, and unrecognized personal fields.
	var input []evidence
	if err := dec.Decode(&input); err != nil {
		return errors.New("invalid evidence or unexpected field")
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("expected exactly one JSON value")
	}
	if len(input) == 0 {
		return errors.New("evidence list must not be empty")
	}
	out := make([]decision, 0, len(input))
	label := regexp.MustCompile(`^C[1-9][0-9]{0,5}$`)
	used := make(map[string]bool)
	for _, e := range input {
		if !label.MatchString(e.Case) || used[e.Case] {
			return errors.New("use unique local case labels C1 through C999999")
		}
		used[e.Case] = true
		if e.Kind != "legacy" && e.Kind != "conflict" && e.Kind != "receipt" && e.Kind != "human" && e.Kind != "expired" && e.Kind != "unknown" {
			return fmt.Errorf("case %q: unsupported kind", e.Case)
		}
		if e.Receipt != "" && e.Receipt != "confirmed" && e.Receipt != "absent" && e.Receipt != "unknown" {
			return fmt.Errorf("case %q: unsupported receipt state", e.Case)
		}
		out = append(out, decide(e))
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

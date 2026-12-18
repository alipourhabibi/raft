package simulation

import (
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

// every delivery in the readable trace is the decoded message, and notes
// leave the hash alone (the hash is the same with no trace at all)
func TestReadableLabelsDeliveries(t *testing.T) {
	opts := testOpts(1)
	opts.Clients = [][]string{{"SET X 1", "GET X"}}
	cl := New(opts)
	if err := cl.Sim.RunUntil(sim.Time(2 * sim.Second)); err != nil {
		t.Fatal(err)
	}

	n := 0
	for _, r := range cl.Readable().Records() {
		if r.Kind != sim.RecHandled || r.Name != "message" {
			continue
		}
		n++
		label := string(r.Data)
		if !strings.HasPrefix(label, "RequestVote") && !strings.HasPrefix(label, "AppendEntries") &&
			!strings.HasPrefix(label, "SUBMIT") && !strings.HasPrefix(label, "GET") {
			t.Fatalf("delivery at t=%d is labelled %q", r.At, label)
		}
	}
	if n == 0 {
		t.Fatal("no deliveries")
	}

	opts.Record = false
	plain := New(opts)
	if err := plain.Sim.RunUntil(sim.Time(2 * sim.Second)); err != nil {
		t.Fatal(err)
	}
	if plain.Sim.Hash() != cl.Sim.Hash() {
		t.Fatalf("hash %x with the trace, %x without", cl.Sim.Hash(), plain.Sim.Hash())
	}
}

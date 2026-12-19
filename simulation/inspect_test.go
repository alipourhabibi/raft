package simulation

import (
	"hash/fnv"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// inspectRun runs a seed one step at a time to Until, with the fault plan the
// buggify points give, and if inspect, inspects every machine after every
// step. It returns the run's hash and a hash of all the Inspect output.
func inspectRun(t *testing.T, seed uint64, inspect bool, points ...string) (run, panels uint64) {
	t.Helper()
	percent := 0
	if len(points) > 0 {
		percent = 50
	}
	plan := FaultPlan(Servers, Until, percent, true, points...)(seed, sim.NewStream(seed, sim.StreamFault))
	cl := Prepare(sweepOpts(seed))
	cl.Run(plan)
	h := fnv.New64a()
	for cl.Sim.Now() < Until {
		if err := cl.Sim.Step(1); err != nil {
			break // a bug found by buggify: both runs stop at the same step
		}
		if !inspect {
			continue
		}
		for _, m := range cl.Sim.Machines() {
			for _, p := range cl.Sim.Inspect(m) {
				checkPanel(t, m, p)
				h.Write([]byte(p.Title + "\x00" + p.Kind + "\x00"))
				for _, row := range p.Rows {
					for _, c := range row {
						h.Write([]byte(c + "\x00"))
					}
				}
			}
		}
	}
	return cl.Sim.Hash(), h.Sum64()
}

func checkPanel(t *testing.T, m sys.Addr, p sys.Panel) {
	t.Helper()
	if p.Title == "inspect failed" {
		t.Fatalf("%s: inspect panicked: %v", m, p.Rows)
	}
	for _, row := range p.Rows {
		if len(row) != len(p.Columns) {
			t.Fatalf("%s panel %q: row %v has %d cells, want %d", m, p.Title, row, len(row), len(p.Columns))
		}
	}
}

// Inspecting every machine after every step changes nothing in the run, and
// the same seed shows the same panels.
func TestInspectChangesNothing(t *testing.T) {
	all := []string{BuggifySkipSync, BuggifyCrashInWrite, BuggifyCrashMidAppend}
	for _, points := range [][]string{nil, all} {
		for seed := uint64(1); seed <= 3; seed++ {
			plain, _ := inspectRun(t, seed, false, points...)
			run1, panels1 := inspectRun(t, seed, true, points...)
			run2, panels2 := inspectRun(t, seed, true, points...)
			if plain != run1 || run1 != run2 {
				t.Fatalf("seed %d points %v: hash %x without inspect, %x and %x with", seed, points, plain, run1, run2)
			}
			if panels1 != panels2 {
				t.Fatalf("seed %d points %v: inspect output differs between runs", seed, points)
			}
		}
	}
}

func TestInspectLeaderAndFollower(t *testing.T) {
	cl := New(testOpts(1))
	runUntilLeader(t, cl, sim.Time(5*sim.Second))
	leaders := 0
	for _, id := range cl.Servers {
		panels := cl.Sim.Inspect(id)
		snap, _ := cl.Sim.Program(id).(*driver).snapshot(cl.Sim.View(id))
		hasRep := false
		for _, p := range panels {
			checkPanel(t, id, p)
			hasRep = hasRep || p.Title == "replication"
		}
		isLeader := snap.Role.String() == "LEADER"
		if isLeader {
			leaders++
		}
		if hasRep != isLeader {
			t.Fatalf("%s: role %s, replication panel %v", id, snap.Role, hasRep)
		}
	}
	if leaders == 0 {
		t.Fatal("no leader")
	}
}

func TestInspectStarting(t *testing.T) {
	panels := (&driver{}).Inspect(nil) // no node yet, like before OnStart
	if len(panels) != 1 || panels[0].Title != "raft" || panels[0].Kind != "kv" ||
		len(panels[0].Rows) != 1 || panels[0].Rows[0][0] != "status" || panels[0].Rows[0][1] != "starting" {
		t.Fatalf("got %+v, want one raft panel with status starting", panels)
	}
}

package simulation

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
	raftpb "github.com/alipourhabibi/raft/gen/go/raft/v1"
)

func TestMain(m *testing.M) {
	// raft logs routine events, thousands per seed; they bury test output
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

// testOpts are DefaultOpts with the trace kept, so a failure can dump it
func testOpts(seed uint64) ClusterOpts {
	o := DefaultOpts(seed)
	o.Record = true
	return o
}

func dump(t *testing.T, cl *Cluster) {
	t.Helper()
	t.Logf("states:\n%s", cl.Sim.StatesString())
	if cl.Rec == nil {
		return
	}
	if err := cl.Readable().Lanes(os.Stderr, cl.Sim.Machines()); err != nil {
		t.Logf("trace dump failed: %v", err)
	}
}

// runUntilLeader runs until some node is leader, or the deadline passes.
func runUntilLeader(t *testing.T, cl *Cluster, deadline sim.Time) {
	t.Helper()
	for cl.Sim.Now() < deadline {
		if err := cl.Sim.Step(100); err != nil {
			dump(t, cl)
			t.Fatalf("invariant broken: %v", err)
		}
		// a legal old leader in an older term never fails the test.
		if leaderCount(cl) >= 1 {
			return
		}
	}
	dump(t, cl)
	t.Fatal("no leader before deadline")
}

func TestElectsOneLeader(t *testing.T) {
	cl := New(testOpts(1))
	runUntilLeader(t, cl, sim.Time(5*sim.Second))
}

func TestSeedSweep(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	for seed := uint64(1); seed <= 200; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			cl := New(testOpts(seed))
			runUntilLeader(t, cl, sim.Time(5*sim.Second))
		})
	}
}

func TestReplicatesOneEntry(t *testing.T) {
	commands := []string{"SET X 1", "SET X 2"}

	opts := testOpts(1)
	opts.Clients = [][]string{commands}
	cl := New(opts)

	// run until the client gets an ack for every command
	wantAcks := len(commands)
	for cl.Sim.Now() < sim.Time(10*sim.Second) {
		if err := cl.Sim.Step(100); err != nil {
			dump(t, cl)
			t.Fatalf("invariant broken: %v", err)
		}
		if ok, _, _ := cl.History().Counts(); ok >= wantAcks {
			break
		}
	}
	if ok, _, _ := cl.History().Counts(); ok != wantAcks {
		dump(t, cl)
		t.Fatalf("want %d acks, got %d", wantAcks, ok)
	}

	// give followers a few heartbeats to learn the commit
	if err := cl.Sim.RunUntil(cl.Sim.Now().Add(500 * sim.Millisecond)); err != nil {
		dump(t, cl)
		t.Fatalf("invariant broken: %v", err)
	}

	// every node holds the same log, and each command is there under as
	// many different serials as the client sent it. A retry can append the
	// same serial twice, that is fine: apply skips the second one.
	want := map[string]int{}
	for _, c := range commands {
		want[c]++
	}

	var ref []string // the first node's log
	for _, id := range cl.Servers {
		d := cl.Sim.Program(id).(*driver)
		entries := d.logEntries(cl.Sim.View(id))

		got := make([]string, 0, len(entries))
		serials := map[string]map[string]bool{} // command -> its serials
		for _, e := range entries {
			got = append(got, e.Command)
			if serials[e.Command] == nil {
				serials[e.Command] = map[string]bool{}
			}
			serials[e.Command][e.SerialNumber] = true
		}

		for c, n := range want {
			if len(serials[c]) != n {
				dump(t, cl)
				t.Fatalf("node %s log %v has %q under %d serials, want %d", id, got, c, len(serials[c]), n)
			}
		}

		if ref == nil {
			ref = got
			continue
		}
		if !slices.Equal(got, ref) {
			dump(t, cl)
			t.Fatalf("node %s log %v, want %v", id, got, ref)
		}
	}
	t.Logf("log: %v", ref)
}

func TestReadAfterWrite(t *testing.T) {
	commands := []string{"SET X 1", "SET X 2", "GET X"}

	opts := testOpts(1)
	opts.Clients = [][]string{commands}
	cl := New(opts)

	// run until every command is acked
	wantAcks := len(commands)
	for cl.Sim.Now() < sim.Time(10*sim.Second) {
		if err := cl.Sim.Step(100); err != nil {
			dump(t, cl)
			t.Fatalf("invariant broken: %v", err)
		}
		if ok, _, _ := cl.History().Counts(); ok >= wantAcks {
			break
		}
	}
	if ok, _, _ := cl.History().Counts(); ok != wantAcks {
		dump(t, cl)
		t.Fatalf("want %d acks, got %d", wantAcks, ok)
	}

	// the read saw the last write
	var read *hunt.Op
	for _, op := range cl.History().Ops() {
		if op.Kind == opGet && op.Outcome == hunt.Ok {
			op := op
			read = &op
		}
	}
	if read == nil {
		dump(t, cl)
		t.Fatal("no completed read")
	}
	if got := read.Value.(OpInfo).Result; got != "2" {
		dump(t, cl)
		t.Fatalf("GET X returned %q, want \"2\"", got)
	}

	// give followers time to apply
	if err := cl.Sim.RunUntil(cl.Sim.Now().Add(500 * sim.Millisecond)); err != nil {
		dump(t, cl)
		t.Fatalf("invariant broken: %v", err)
	}

	// every server applied the writes: X is the last value written
	for _, id := range cl.Servers {
		b, ok := cl.Sim.Volume(string(id)).Get(prefixSM + "X")
		if !ok || string(b) != "2" {
			dump(t, cl)
			t.Fatalf("node %s: X = %q (found=%v), want \"2\"", id, b, ok)
		}
	}
}

// faults on: crashes, pauses, partitions and lossy links on the servers,
// every check after every seed. This is what found the two leaders in one
// term and the stale reads.
func TestFaultSweep(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	// ponytail: 200 seeds keeps go test fast; a deep hunt is
	// go run ./cmd/simulation, which sweeps 1000
	var mu sync.Mutex
	var failovers []sim.Duration
	f, _ := hunt.Sweep(1, 201, withSetup(FaultPlan(Servers, Until, 0, true), sweepOpts), func(seed uint64, record bool) (*sim.Sim, *Cluster) {
		opts := sweepOpts(seed)
		opts.Record = record
		cl := Prepare(opts)
		return cl.Sim, cl
	}, func(_ *sim.Sim, cl *Cluster) error {
		err := cl.Check(Until)
		mu.Lock()
		failovers = append(failovers, cl.Failover)
		mu.Unlock()
		return err
	})
	if f != nil {
		dump(t, f.Ctx)
		t.Fatalf("seed %d: %v\nplan:\n%s", f.Seed, f.Err, f.Plan)
	}

	// one seed can be slow, a split vote needs another round, but the
	// usual failover is one election timeout
	if m := Median(failovers); m > ElectionTimeout {
		t.Fatalf("failover takes %dms in the middle seed, more than the %dms election timeout",
			m/sim.Millisecond, ElectionTimeoutMax)
	}
}

// the same with the memory repository main.go uses when DBType is not redis.
// no crashes before the failover: the memory repo keeps nothing across one.
func TestMemoryRepo(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	memOpts := func(seed uint64) ClusterOpts {
		opts := sweepOpts(seed)
		opts.Repo = RepoMemory
		return opts
	}
	f, _ := hunt.Sweep(1, 51, withSetup(FaultPlan(Servers, Until, 0, false), memOpts), func(seed uint64, record bool) (*sim.Sim, *Cluster) {
		opts := memOpts(seed)
		opts.Record = record
		cl := Prepare(opts)
		return cl.Sim, cl
	}, func(_ *sim.Sim, cl *Cluster) error {
		return cl.Check(Until)
	})
	if f != nil {
		dump(t, f.Ctx)
		t.Fatalf("seed %d: %v\nplan:\n%s", f.Seed, f.Err, f.Plan)
	}
}

// sweepOpts are the options of a seed in a sweep: its own workload
func sweepOpts(seed uint64) ClusterOpts {
	opts := DefaultOpts(seed)
	opts.Clients = Workload(seed)
	return opts
}

// withSetup gives every plan gen makes the cluster's setup, as Sweep wants
func withSetup(gen func(uint64, sim.Rand) *hunt.Plan, opts func(uint64) ClusterOpts) func(uint64, sim.Rand) *hunt.Plan {
	return func(seed uint64, r sim.Rand) *hunt.Plan {
		p := gen(seed, r)
		p.Setup = Setup(opts(seed))
		return p
	}
}

// TestCorpus replays every seed in testdata/corpus.txt with the plan saved
// for it. Those are failures a sweep found: once fixed they must stay fixed.
// Add to it with: go run ./cmd/simulation -corpus simulation/testdata/corpus.txt
func TestCorpus(t *testing.T) {
	b, err := os.ReadFile("testdata/corpus.txt")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("no corpus yet")
	}
	if err != nil {
		t.Fatal(err)
	}
	entries, err := hunt.LoadCorpus(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}

	for _, e := range entries {
		t.Run(fmt.Sprintf("seed=%d", e.Seed), func(t *testing.T) {
			t.Parallel()
			plan := e.Plan
			if plan == nil {
				plan = FaultPlan(Servers, Until, 0, true)(e.Seed, sim.NewStream(e.Seed, sim.StreamFault))
			}
			cl := Prepare(sweepOpts(e.Seed))
			cl.Run(plan)
			if err := cl.Check(Until); err != nil {
				t.Fatalf("still fails: %v\nfound as: %s\nreplay: go run ./cmd/simulation -seed %d",
					err, e.Reason, e.Seed)
			}
		})
	}
}

// TestBuggifyCorpus replays testdata/buggify.txt: failures that buggify
// points cause, such as a skipped sync. No raft survives those, so each seed
// must still fail with the error it was saved with. One that passes means
// the harness stopped finding it.
// Add to it with: go run ./cmd/simulation -seed N -buggify 50 -points ... -corpus simulation/testdata/buggify.txt
func TestBuggifyCorpus(t *testing.T) {
	f, err := os.Open("testdata/buggify.txt")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := hunt.LoadCorpus(f)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	// protobuf's text form changes its spacing from build to build
	norm := func(s string) string { return strings.Join(strings.Fields(s), " ") }

	for _, e := range entries {
		t.Run(fmt.Sprintf("seed=%d", e.Seed), func(t *testing.T) {
			t.Parallel()
			cl := Prepare(sweepOpts(e.Seed))
			cl.Run(e.Plan)
			err := cl.Check(Until)
			if err == nil {
				t.Fatalf("passes, was: %s", e.Reason)
			}
			got, _, _ := strings.Cut(err.Error(), "\n")
			if norm(got) != norm(e.Reason) {
				t.Fatalf("fails another way:\n got %s\nwant %s", got, e.Reason)
			}
		})
	}
}

// the same seed and plan give the same run
func TestSameSeedSameHash(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		var hashes [2]uint64
		for i := range hashes {
			plan := FaultPlan(Servers, Until, 50, true, BuggifySkipSync, BuggifyCrashInWrite)(seed, sim.NewStream(seed, sim.StreamFault))
			cl := Prepare(sweepOpts(seed))
			cl.Run(plan)
			_ = cl.Check(Until) // pass or fail, both runs must agree
			hashes[i] = cl.Sim.Hash()
		}
		if hashes[0] != hashes[1] {
			t.Fatalf("seed %d: hash %x, then %x", seed, hashes[0], hashes[1])
		}
	}
}

// A restarted server keeps its address: the others reach it again with no
// change, and it catches up on what it missed.
func TestRestartKeepsAddress(t *testing.T) {
	opts := testOpts(1)
	opts.Clients = [][]string{{"SET X 1", "SET X 2", "SET X 3", "SET X 4"}}
	cl := New(opts)

	runUntilLeader(t, cl, sim.Time(5*sim.Second))
	var down sys.Addr
	for _, id := range cl.Servers {
		if snap, ok := cl.Sim.Program(id).(*driver).snapshot(cl.Sim.View(id)); ok && snap.Role != raftpb.Role_LEADER {
			down = id
			break
		}
	}
	cl.Sim.Submit(cl.Sim.Now(), sim.Crash{Machine: down, Downtime: 2 * sim.Second})

	// the client's writes commit on the other two while it is down
	if err := cl.RunUntilAcks(len(opts.Clients[0]), cl.Sim.Now().Add(2*sim.Second)); err != nil {
		dump(t, cl)
		t.Fatal(err)
	}
	if cl.Sim.Up(down) {
		t.Fatalf("%s is up before its downtime ended", down)
	}
	if err := cl.Sim.RunUntil(cl.Sim.Now().Add(3 * sim.Second)); err != nil {
		dump(t, cl)
		t.Fatal(err)
	}

	for _, m := range cl.Sim.World().Machines {
		if m.Name == down && m.Incarnation != 2 {
			t.Fatalf("%s is incarnation %d, want 2", down, m.Incarnation)
		}
	}
	if err := cl.CheckAckedWrites(true); err != nil {
		dump(t, cl)
		t.Fatalf("%s did not catch up after its restart: %v", down, err)
	}
	if err := cl.CheckStateMachineApplied("X", "4"); err != nil {
		dump(t, cl)
		t.Fatal(err)
	}
}

// A client on a partitioned machine gets no reply: none of its operations
// ends Ok.
func TestPartitionedClientGetsNoReply(t *testing.T) {
	opts := testOpts(1)
	opts.Clients = [][]string{{"SET X 1", "GET X"}}
	cl := Prepare(opts)
	cl.Run(&hunt.Plan{Inputs: []hunt.Scheduled{{At: 0, In: sim.Isolate{Machine: ClientAddr(0)}}}})

	if err := cl.Sim.RunUntil(sim.Time(5 * sim.Second)); err != nil {
		dump(t, cl)
		t.Fatal(err)
	}
	if leaderCount(cl) == 0 {
		t.Fatal("no leader: the test says nothing about the client")
	}
	ops := cl.History().Ops()
	if len(ops) == 0 {
		t.Fatal("the client sent nothing")
	}
	for _, op := range ops {
		if op.Outcome == hunt.Ok {
			t.Fatalf("op %v is ok, but its client is cut off", op)
		}
	}
}

// A command sent to a client from the outside runs after its script, and the
// client still knows it after a crash.
func TestClientRunFromOutside(t *testing.T) {
	opts := testOpts(1)
	opts.Clients = [][]string{{"SET X 1"}}
	cl := New(opts)
	acks := func(want int) {
		t.Helper()
		if err := cl.RunUntilAcks(want, cl.Sim.Now().Add(10*sim.Second)); err != nil {
			dump(t, cl)
			t.Fatal(err)
		}
	}
	acks(1)

	client := ClientAddr(0)
	cl.Sim.Submit(cl.Sim.Now(), sim.Send{To: client, Data: EncodeClientRun("SET X 2")})
	acks(2)

	cl.Sim.Submit(cl.Sim.Now(), sim.Crash{Machine: client, Downtime: 100 * sim.Millisecond})
	if err := cl.Sim.RunUntil(cl.Sim.Now().Add(sim.Second)); err != nil {
		t.Fatal(err)
	}
	if got, want := cl.Sim.States()[client], "client next=2/2 pending=false target=0"; got != want {
		t.Fatalf("client after restart: %q, want %q", got, want)
	}
}

func TestNodeIDs(t *testing.T) {
	got := NodeIDs(3)
	if want := DefaultOpts(1).Nodes; !slices.Equal(got, want) {
		t.Fatalf("NodeIDs(3) = %v, want %v", got, want)
	}
}

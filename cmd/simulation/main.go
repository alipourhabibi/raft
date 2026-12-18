// Command simulation runs the raft cluster in detsim with faults and checks
// it. Each seed draws its own faults and its own clients and commands, so a
// plain run needs no flags to find bugs.
//
// Each raft server is a detsim machine named after its raft id (node0,
// node1, node2) and each client a machine of its own (client-0 and up). The
// faults hit the servers only. Flags that take a time are in ms; detsim
// counts in us.
//
//	go run ./cmd/simulation                                   sweep seeds 1..1000
//	go run ./cmd/simulation -corpus simulation/testdata/corpus.txt
//	                                                          sweep, save what fails
//	go run ./cmd/simulation -seed 325                         replay one seed
//	go run ./cmd/simulation -seed 325 -corpus simulation/testdata/corpus.txt
//	                                                          replay, save it if it fails
//	go run ./cmd/simulation -rerun -corpus simulation/testdata/corpus.txt
//	                                                          run only the saved seeds
//	go run ./cmd/simulation -seed 325 -hash                   print the run hash of one seed
//
// Keep the default flags for the shared corpus: go test replays it with them,
// and every seed in it must pass. Failures that only buggify points cause go
// in simulation/testdata/buggify.txt instead, saved with the -buggify and
// -points that found them; go test checks they still fail the same way.
//
// Exits 1 on a failure, 2 when a failure does not reproduce.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/trace"
	"github.com/alipourhabibi/raft/simulation"
)

var (
	seed    = flag.Uint64("seed", 0, "run only this seed (0 = sweep)")
	from    = flag.Uint64("from", 1, "first seed of the sweep")
	count   = flag.Uint64("n", 1000, "how many seeds to sweep")
	loss    = flag.Uint("loss", 0, "message loss, parts per million")
	dup     = flag.Uint("dup", 0, "message duplication, parts per million")
	reorder = flag.Bool("reorder", false, "allow messages to arrive out of order")
	until   = flag.Int64("until", int64(simulation.Until)/int64(sim.Millisecond), "fake ms with faults, before healing")
	cmds    = flag.String("cmds", "", "fixed commands instead of the per seed workload: comma separated, ; between clients")
	faults  = flag.Bool("faults", true, "crash, pause and partition servers")
	buggify = flag.Int("buggify", 0, "percent of the -points each seed turns on")
	points  = flag.String("points", simulation.BuggifySkipSync, "buggify points, comma separated: "+
		simulation.BuggifySkipSync+", "+simulation.BuggifyCrashInWrite+", "+simulation.BuggifyCrashMidAppend)
	traceKind = flag.String("trace", "lanes", "trace on failure: lanes, mermaid, none")
	corpus    = flag.String("corpus", "", "file of failing seeds and their shrunk plans; failures are added to it")
	rerun     = flag.Bool("rerun", false, "run only the seeds in -corpus")
	hash      = flag.Bool("hash", false, "with -seed: print the seed, the run hash, the event count and ok or fail, and nothing else")
	repo      = flag.String("repo", "", `raft repository: "" for the sim disk, "memory" for the memory repo main.go uses (no crashes then, it keeps nothing across one)`)
)

func main() {
	flag.Parse()
	// raft logs routine events, thousands per seed
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))

	switch {
	case *rerun:
		os.Exit(rerunCorpus())
	case *hash && *seed != 0:
		os.Exit(printHash(*seed))
	case *seed != 0:
		os.Exit(runOne(*seed))
	default:
		os.Exit(sweep())
	}
}

// untilTime is -until in sim time
func untilTime() sim.Time {
	return sim.Time(*until * int64(sim.Millisecond))
}

func opts(s uint64) simulation.ClusterOpts {
	o := simulation.DefaultOpts(s)
	o.Network.LossPPM = uint32(*loss)
	o.Network.DupPPM = uint32(*dup)
	o.Network.Reorder = *reorder
	o.Repo = *repo
	o.Clients = simulation.Workload(s)
	if *cmds != "" {
		o.Clients = nil
		for _, c := range strings.Split(*cmds, ";") {
			o.Clients = append(o.Clients, strings.Split(c, ","))
		}
	}
	return o
}

// gen makes the fault plan of a seed, with the cluster's setup, as Sweep
// applies it.
func gen(s uint64, r sim.Rand) *hunt.Plan {
	p := &hunt.Plan{}
	if *faults {
		p = simulation.FaultPlan(simulation.Servers, untilTime(), *buggify,
			*repo != simulation.RepoMemory, strings.Split(*points, ",")...)(s, r)
	}
	p.Setup = simulation.Setup(opts(s))
	return p
}

func planFor(s uint64) *hunt.Plan {
	return gen(s, sim.NewStream(s, sim.StreamFault))
}

// run runs seed s with plan p. record keeps the trace.
func run(s uint64, p *hunt.Plan, record bool) (*simulation.Cluster, error) {
	o := opts(s)
	o.Record = record
	cl := simulation.Prepare(o)
	cl.Run(p)
	return cl, cl.Check(untilTime())
}

func sweep() int {
	var mu sync.Mutex
	var failovers []sim.Duration
	f, failed := hunt.Sweep(*from, *from+*count, gen,
		func(s uint64, record bool) (*sim.Sim, *simulation.Cluster) {
			o := opts(s)
			o.Record = record
			cl := simulation.Prepare(o)
			return cl.Sim, cl
		},
		func(_ *sim.Sim, cl *simulation.Cluster) error {
			err := cl.Check(untilTime())
			if err == nil {
				mu.Lock()
				failovers = append(failovers, cl.Failover)
				mu.Unlock()
			}
			return err
		})

	// one seed can be slow, a split vote needs another round, but the usual
	// failover is one election timeout. Slower means elections are slow.
	slow := false
	if len(failovers) > 0 {
		slices.Sort(failovers)
		m := simulation.Median(failovers)
		ms := func(d sim.Duration) sim.Duration { return d / sim.Millisecond }
		fmt.Printf("failover after crashing the leader: median %dms, p90 %dms, max %dms (%d seeds)\n",
			ms(m), ms(failovers[len(failovers)*9/10]), ms(failovers[len(failovers)-1]), len(failovers))
		if m > simulation.ElectionTimeout {
			slow = true
			fmt.Printf("SLOW: the median failover is over the %dms election timeout\n", simulation.ElectionTimeoutMax)
		}
	}

	if f == nil {
		fmt.Printf("clean: seeds %d..%d\n", *from, *from+*count-1)
		if slow {
			return 1
		}
		return 0
	}

	fmt.Printf("%d of %d seeds failed:\n", len(failed), *count)
	for _, sf := range failed {
		fmt.Printf("  seed %-6d %s\n", sf.Seed, firstLine(sf.Err))
	}
	fmt.Printf("\nthe lowest is %d, shrinking it\n\n", f.Seed)
	return report(f.Seed, f.Plan, f.Err, failed)
}

func runOne(s uint64) int {
	plan := planFor(s)
	if _, err := run(s, plan, false); err != nil {
		return report(s, plan, err, []hunt.SeedFailure{{Seed: s, Err: err, Plan: plan}})
	}
	fmt.Printf("ok   seed=%d, %d faults\n", s, plan.Len())
	return 0
}

// printHash runs one seed and prints what scripts/wasmcheck.sh compares.
func printHash(s uint64) int {
	cl, err := run(s, planFor(s), false)
	result := "ok"
	if err != nil {
		result = "fail"
	}
	fmt.Printf("%d %016x %d %s\n", s, cl.Sim.Hash(), cl.Sim.EventCount(), result)
	return 0
}

// report shrinks the failing plan, prints it with the trace and saves the
// failures to the corpus.
func report(s uint64, plan *hunt.Plan, failErr error, failed []hunt.SeedFailure) int {
	// smallest plan that still fails the same way
	want := kind(failErr)
	small := hunt.ShrinkToFixpoint(plan, func(p *hunt.Plan) bool {
		_, err := run(s, p, false)
		return err != nil && kind(err) == want
	})
	cl, err := run(s, small, true)
	if err == nil {
		fmt.Fprintf(os.Stderr, "seed %d failed with %v, then passed when run again.\n"+
			"The run is not deterministic, nothing here can be trusted.\n", s, failErr)
		return 2
	}

	fmt.Printf("FAIL seed=%d: %v\n\nplan (%d of %d faults):\n%s\n%s\n",
		s, err, small.Len(), plan.Len(), small, cl.Sim.StatesString())
	printTrace(cl, *traceKind)

	// save the shrunk plan, with the error it gives, not the full plan's
	for i := range failed {
		if failed[i].Seed == s {
			failed[i].Plan, failed[i].Err = small, err
		}
	}
	if err := saveCorpus(failed); err != nil {
		fmt.Fprintln(os.Stderr, "corpus:", err)
	}

	fmt.Printf("\nreplay: go run ./cmd/simulation -seed %d%s\n", s, nonDefaultFlags())
	return 1
}

// kind is the part of an error before the first colon, like "liveness" or
// "before heal". Shrinking keeps it, so it doesn't swap one bug for another.
func kind(err error) string {
	var inv *sim.InvariantError
	switch {
	case errors.As(err, &inv):
		return "invariant: " + simulation.InvariantKind(err)
	case errors.Is(err, sim.ErrProgramFault), errors.Is(err, sim.ErrHarnessPanic):
		return "panic"
	case errors.Is(err, sim.ErrMaxEvents):
		return "livelock"
	}
	k, _, _ := strings.Cut(err.Error(), ":")
	return k
}

func firstLine(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return line
}

func saveCorpus(failed []hunt.SeedFailure) error {
	if *corpus == "" || len(failed) == 0 {
		return nil
	}
	var old []hunt.SeedEntry
	if f, err := os.Open(*corpus); err == nil {
		old, err = hunt.LoadCorpus(f)
		f.Close()
		if err != nil {
			return fmt.Errorf("%s is unreadable, not overwriting it: %w", *corpus, err)
		}
	}
	f, err := os.Create(*corpus)
	if err != nil {
		return err
	}
	defer f.Close()
	header := fmt.Sprintf("raft simulation, workload v%d\nflags:%s",
		simulation.WorkloadVersion, nonDefaultFlags())
	if err := hunt.SaveCorpus(f, header, hunt.MergeCorpus(old, failed)); err != nil {
		return err
	}
	fmt.Printf("saved %d seeds to %s\n", len(failed), *corpus)
	return nil
}

// rerunCorpus runs every saved seed with its saved plan. It is the
// regression suite: a fixed bug must stay fixed.
func rerunCorpus() int {
	f, err := os.Open(*corpus)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	entries, err := hunt.LoadCorpus(f)
	f.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	bad := 0
	for _, e := range entries {
		plan := e.Plan
		if plan == nil {
			plan = planFor(e.Seed)
		}
		if _, err := run(e.Seed, plan, false); err != nil {
			bad++
			fmt.Printf("FAIL seed %-6d %s\n", e.Seed, firstLine(err))
		} else {
			fmt.Printf("ok   seed %-6d (was: %s)\n", e.Seed, e.Reason)
		}
	}
	fmt.Printf("%d of %d seeds still fail\n", bad, len(entries))
	if bad > 0 {
		return 1
	}
	return 0
}

// nonDefaultFlags is the flags a replay needs, the ones not at default.
func nonDefaultFlags() string {
	var b strings.Builder
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "seed", "from", "n", "corpus", "rerun", "trace":
			return // not part of what a seed means
		}
		fmt.Fprintf(&b, " -%s=%q", f.Name, f.Value.String())
	})
	return b.String()
}

func printTrace(cl *simulation.Cluster, kind string) {
	var err error
	rec := cl.Readable()
	switch kind {
	case "lanes":
		err = rec.Lanes(os.Stdout, cl.Sim.Machines())
	case "mermaid":
		err = rec.Mermaid(os.Stdout, cl.Sim.Machines(), trace.MermaidOpts{Anchor: cl.Servers[0]})
	case "none":
	default:
		err = fmt.Errorf("unknown trace %q", kind)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "trace:", err)
	}
}

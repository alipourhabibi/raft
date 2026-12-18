package simulation

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
	raftpb "github.com/alipourhabibi/raft/gen/go/raft/v1"
	"github.com/alipourhabibi/raft/internal/config"
	"github.com/alipourhabibi/raft/internal/raft"
	raftRepo "github.com/alipourhabibi/raft/internal/repository/raft"
	"github.com/alipourhabibi/raft/internal/statemachine"
)

// Buggify points, turned on per seed with -buggify and -points.
const (
	// BuggifySkipSync drops the end of turn sync. Turn it on to see that the
	// sync before a reply is what keeps votes and acks safe across a crash.
	BuggifySkipSync = "raft/skip-sync"

	// BuggifyCrashInWrite crashes the node just before a write to its log,
	// term, vote or serials. A reply sent before the write it depends on
	// would be out with the write lost.
	BuggifyCrashInWrite = "raft/crash-in-write"

	// BuggifyCrashMidAppend crashes the node between the trim and the append
	// of TruncateAndAppend, like a crash between LTRIM and RPUSH in redis.
	BuggifyCrashMidAppend = "raft/crash-mid-append"
)

// driver runs one raft server as a detsim program. Its machine and its
// address are the raft node id.
type driver struct {
	node   *raft.Raft // nil until OnStart
	turn   *sys.Turn
	disk   *disk
	mem    raftRepo.RaftRepository // nil: the sim disk, see ClusterOpts.Repo
	healed *bool                   // shared with the cluster, see store.crashPoint

	// kept for OnStart, which is where the node is built
	cfg     *config.Config
	servers map[sys.Addr]bool // the raft nodes
	clients map[sys.Addr]bool
}

type transport struct {
	turn    *sys.Turn
	servers map[sys.Addr]bool
}

func (t *transport) Send(_ context.Context, to raft.NodeID, msg raft.Message) {
	if !t.servers[sys.Addr(to)] {
		panic(fmt.Sprintf("harness: unknown peer %q", to))
	}
	t.turn.Ctx().Send(sys.Addr(to), encode(msg))
}

// AddPeer does nothing: every server is booted with the cluster
func (t *transport) AddPeer(id raft.NodeID, _ string) error {
	if !t.servers[sys.Addr(id)] {
		return fmt.Errorf("harness: node %q is not in the sim", id)
	}
	return nil
}

type simRand struct {
	turn *sys.Turn
}

func (s simRand) Uint64N(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	return uint64(s.turn.Ctx().Rand().Int64N(int64(n)))
}

func (d *driver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (d *driver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	msg, err := decode(data)
	if err != nil {
		panic(fmt.Sprintf("harness: node %s from %s: %v", d.cfg.ID, from, err))
	}
	ctx.Note(noteDeliver, string(from), describe(msg)) // outside the hash, see Cluster.Readable

	var raftFrom raft.NodeID
	var raftMsg raft.Message

	switch m := msg.(type) {
	case raft.Message:
		if !d.servers[from] {
			panic(fmt.Sprintf("harness: node %s got %T from %s, not a server", d.cfg.ID, m, from))
		}
		raftFrom = raft.NodeID(from)
		raftMsg = m

	case ClientSubmit:
		raftMsg = d.submitRequest(d.client(from, m), m)

	case ClientGet:
		raftMsg = d.getRequest(d.client(from, m), m)

	default:
		panic(fmt.Sprintf("harness: unexpected %T", msg))
	}

	if err := d.node.Step(context.Background(), raftFrom, raftMsg); err != nil {
		panic(fmt.Sprintf("harness: node %s: %v", d.cfg.ID, err))
	}
	d.sync(ctx)
}

// client checks that a client message came from a client.
func (d *driver) client(from sys.Addr, m any) sys.Addr {
	if !d.clients[from] {
		panic(fmt.Sprintf("harness: node %s got %T from %s, not a client", d.cfg.ID, m, from))
	}
	return from
}

// sync makes this turn's writes durable. Raft must persist term, vote and
// log before it replies, and every reply of this turn leaves only after the
// callback returns, so one sync at the end covers all of them.
func (d *driver) sync(ctx sys.Ctx) {
	if ctx.Buggify(BuggifySkipSync) {
		return // reply with the writes still only in memory
	}
	ctx.Volume("data").Sync()
}

// submitRequest wraps a client write.
func (d *driver) submitRequest(client sys.Addr, m ClientSubmit) raft.SubmitRequest {
	return raft.SubmitRequest{
		Req: &raftpb.SubmitRequest{Command: m.Command, SerialNumber: m.Serial},
		Reply: func(resp *raftpb.SubmitResponse, err error) {
			out := ClientSubmitResp{Serial: m.Serial}
			if err != nil {
				out.Err = err.Error()
			} else {
				out.Success = resp.Success
				out.LeaderID = resp.LeaderId
			}
			d.turn.Ctx().Send(client, encode(out))
		},
	}
}

// getRequest wraps a client read.
func (d *driver) getRequest(client sys.Addr, m ClientGet) raft.GetRequest {
	return raft.GetRequest{
		Req: &raftpb.GetRequest{Command: m.Command},
		Reply: func(resp *raftpb.GetResponse, err error) {
			out := ClientGetResp{Serial: m.Serial}
			if err != nil {
				out.Err = err.Error()
			} else {
				out.Status = resp.Status
				out.Value = resp.Value
				out.LeaderID = resp.LeaderId
			}
			d.turn.Ctx().Send(client, encode(out))
		},
	}
}

func (d *driver) tickInterval() sys.Duration {
	// raft's config is in ms, detsim's time in us
	return sys.Duration(d.cfg.TickInterval) * sys.Millisecond
}

func (d *driver) OnTimer(ctx sys.Ctx, name string) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	if name != "tick" {
		panic(fmt.Sprintf("harness: unknown timer %q", name))
	}

	d.node.Tick(context.Background())
	ctx.SetTimer(name, d.tickInterval())
	d.sync(ctx)
}

// OnStart builds the node from what is on disk. A restarted machine gets a
// fresh driver, so first boot and restart are the same.
func (d *driver) OnStart(ctx sys.Ctx) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	sm, err := statemachine.NewStateMachine(d.cfg, &smRepo{d.disk})
	if err != nil {
		panic(fmt.Sprintf("harness: state machine: %v", err))
	}

	var repo raftRepo.RaftRepository = &store{disk: d.disk, healed: d.healed}
	if d.mem != nil {
		repo = d.mem
	}
	node, err := raft.NewRaftService(
		repo,
		d.cfg,
		sm,
		&transport{turn: d.turn, servers: d.servers},
		simRand{turn: d.turn},
	)
	if err != nil {
		panic(fmt.Sprintf("harness: error creating raft node with id %s: %v", d.cfg.ID, err))
	}
	d.node = node
	ctx.SetTimer("tick", d.tickInterval())
	d.sync(ctx)
}

func (d *driver) AppendDigest(v sys.View, b []byte) []byte {
	snap, ok := d.snapshot(v)
	if !ok {
		return append(b, 0) // booted, OnStart not run yet
	}
	b = append(b, 1)
	b = binary.LittleEndian.AppendUint64(b, snap.Term)
	b = binary.LittleEndian.AppendUint64(b, uint64(snap.Role))
	b = binary.LittleEndian.AppendUint64(b, snap.CommitIndex)
	b = binary.LittleEndian.AppendUint64(b, snap.LastApplied)
	b = binary.LittleEndian.AppendUint64(b, snap.LastLogIndex)
	return append(b, snap.LeaderID...)
}

func (d *driver) StateString(v sys.View) string {
	snap, ok := d.snapshot(v)
	if !ok {
		return "starting"
	}
	return fmt.Sprintf("%s term=%d commit=%d applied=%d last=%d leader=%s",
		snap.Role, snap.Term, snap.CommitIndex,
		snap.LastApplied, snap.LastLogIndex, snap.LeaderID)
}

// reading runs f with the node's disk read through v.
func (d *driver) reading(v sys.View, f func()) {
	d.disk.view = v
	defer func() { d.disk.view = nil }()
	f()
}

// snapshot is false before OnStart: the machine is up, the node not built.
func (d *driver) snapshot(v sys.View) (snap raft.Snapshot, ok bool) {
	if d.node == nil {
		return raft.Snapshot{}, false
	}
	d.reading(v, func() {
		var err error
		snap, err = d.node.Snapshot(context.Background())
		if err != nil {
			panic(fmt.Sprintf("harness: snapshot %s: %v", d.cfg.ID, err))
		}
	})
	return snap, true
}

func (d *driver) logEntries(v sys.View) (entries []*raftpb.Entry) {
	if d.node == nil {
		return nil
	}
	d.reading(v, func() {
		var err error
		entries, err = d.node.LogEntries(context.Background())
		if err != nil {
			panic(fmt.Sprintf("harness: log %s: %v", d.cfg.ID, err))
		}
	})
	return entries
}

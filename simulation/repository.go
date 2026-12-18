package simulation

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
	raftpb "github.com/alipourhabibi/raft/gen/go/raft/v1"
	raftRepo "github.com/alipourhabibi/raft/internal/repository/raft"
	"google.golang.org/protobuf/proto"
)

const (
	keyTerm      = "term"
	keyCluster   = "cluster"
	keyLastIndex = "log/last"
	prefixVote   = "vote/"   // vote/<term>
	prefixLog    = "log/e/"  // log/e/<index>, zero padded so Keys() sorts right
	prefixSerial = "serial/" // serial/<number>
)

// disk is the "data" volume of whoever runs the node right now: the turn's
// Ctx in a callback, or a View while a check reads the node. Writes happen
// only in a callback.
type disk struct {
	turn *sys.Turn
	view sys.View // set only while a View reads the node
}

func (d *disk) read() sys.VolumeReader {
	if d.view != nil {
		return d.view.Volume("data")
	}
	return d.turn.Ctx().Volume("data")
}

func (d *disk) write() sys.Volume {
	return d.turn.Ctx().Volume("data")
}

type store struct {
	disk   *disk
	healed *bool // the fault phase is over, no more crash points
}

// crashPoint crashes the node right here, in the middle of a write, when
// point is on: what was written before is synced, the rest never happens.
// A crash fault only lands between turns, so without this a turn is always
// whole. It fires 1 time in `every` and only before healing: an on point
// fires every time it is reached, and a node that crashes on every write
// never gets anywhere.
func (s *store) crashPoint(point string, every int64) {
	c := s.disk.turn.Ctx()
	if *s.healed || !c.Buggify(point) || c.Rand().Int64N(every) != 0 {
		return
	}
	c.Volume("data").Sync()
	// a random downtime: a node that comes back fast still gets the messages
	// of the same election, which is where a lost vote turns into two
	c.CrashMachine(sys.Duration(1 + c.Rand().Int64N(int64(maxCrashDowntime))))
}

// maxCrashDowntime is the longest a crash point keeps the node down
const maxCrashDowntime = 100 * sys.Millisecond

func logKey(i uint64) string {
	return fmt.Sprintf("%s%020d", prefixLog, i)
}

// Writes here are not synced. The driver syncs once at the end of each turn,
// before any reply leaves; see driver.sync.
func putU64(v sys.Volume, key string, n uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], n)
	v.Put(key, b[:])
}

func getU64(v sys.VolumeReader, key string) (uint64, bool) {
	b, ok := v.Get(key)
	if !ok {
		return 0, false
	}
	return binary.LittleEndian.Uint64(b), true
}

// putProto stores a message as protobuf. JSON was most of the sim run time:
// the invariants read every log after every event.
func putProto(v sys.Volume, key string, m proto.Message) {
	// Deterministic: map fields (the cluster config) in a fixed order, or
	// the same run writes different bytes
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		panic(fmt.Sprintf("harness: marshal %s: %v", key, err))
	}
	v.Put(key, b)
}

func (s *store) GetCurrentTerm(_ context.Context) (uint64, error) {
	term, _ := getU64(s.disk.read(), keyTerm) // missing means 0
	return term, nil
}

func (s *store) SetCurrentTerm(_ context.Context, term uint64) error {
	s.crashPoint(BuggifyCrashInWrite, 20)
	putU64(s.disk.write(), keyTerm, term)
	return nil
}

func (s *store) IncCurrentTerm(ctx context.Context) (uint64, error) {
	term, _ := s.GetCurrentTerm(ctx)
	term++
	s.crashPoint(BuggifyCrashInWrite, 20)
	putU64(s.disk.write(), keyTerm, term)
	return term, nil
}

func (s *store) GetVotedFor(_ context.Context, term uint64) (*string, error) {
	b, ok := s.disk.read().Get(fmt.Sprintf("%s%d", prefixVote, term))
	if !ok {
		return nil, nil
	}
	node := string(b)
	return &node, nil
}

func (s *store) VoteFor(_ context.Context, term uint64, node string) error {
	s.crashPoint(BuggifyCrashInWrite, 20)
	s.disk.write().Put(fmt.Sprintf("%s%d", prefixVote, term), []byte(node))
	return nil
}

func (s *store) GetLastLogIndex(_ context.Context) (uint64, error) {
	last, _ := getU64(s.disk.read(), keyLastIndex) // 0 = sentinel only
	return last, nil
}

func (s *store) GetEntryAtIndex(ctx context.Context, index uint64) (*raftpb.Entry, error) {
	last, _ := s.GetLastLogIndex(ctx)
	if index > last {
		return nil, raftRepo.ErrIndexOutofRange
	}
	if index == 0 {
		return &raftpb.Entry{Term: 0}, nil // sentinel
	}
	b, ok := s.disk.read().Get(logKey(index))
	if !ok {
		return nil, raftRepo.ErrIndexOutofRange
	}
	e := &raftpb.Entry{}
	if err := proto.Unmarshal(b, e); err != nil {
		return nil, err
	}
	return e, nil
}

func (s *store) GetEntryFromIndex(ctx context.Context, index uint64) ([]*raftpb.Entry, error) {
	last, _ := s.GetLastLogIndex(ctx)
	out := []*raftpb.Entry{}
	for i := index + 1; i <= last; i++ { // entries AFTER index
		e, err := s.GetEntryAtIndex(ctx, i)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// TruncateAndAppend works like the redis repo: trim the log to fromIndex,
// then append. Those are two steps there (LTRIM, RPUSH), and a crash between
// them leaves the log cut at fromIndex; BuggifyCrashMidAppend crashes there.
func (s *store) TruncateAndAppend(ctx context.Context, fromIndex uint64, entries []*raftpb.Entry) error {
	s.crashPoint(BuggifyCrashInWrite, 20)
	c := s.disk.write()

	last, _ := s.GetLastLogIndex(ctx)
	for i := fromIndex + 1; i <= last; i++ {
		c.Delete(logKey(i))
	}
	if last > fromIndex {
		putU64(c, keyLastIndex, fromIndex)     // the trim is done
		s.crashPoint(BuggifyCrashMidAppend, 1) // rare: only when a follower drops conflicting entries
	}
	for i, e := range entries {
		putProto(c, logKey(fromIndex+1+uint64(i)), e)
	}
	putU64(c, keyLastIndex, fromIndex+uint64(len(entries)))
	return nil
}

func (s *store) GetClusterConfig(_ context.Context) (*raftpb.ClusterConfig, error) {
	b, ok := s.disk.read().Get(keyCluster)
	if !ok {
		return nil, nil
	}
	cfg := &raftpb.ClusterConfig{}
	if err := proto.Unmarshal(b, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (s *store) SetClusterConfig(_ context.Context, config *raftpb.ClusterConfig) error {
	putProto(s.disk.write(), keyCluster, config)
	return nil
}

func (s *store) SetSerialNumber(_ context.Context, serialNumber string, status bool) error {
	s.crashPoint(BuggifyCrashInWrite, 20)
	c := s.disk.write()
	var b [1]byte
	if status {
		b[0] = 1
	}
	c.Put(prefixSerial+serialNumber, b[:])
	return nil
}

func (s *store) GetSerialNumber(_ context.Context, serialNumber string) (bool, error) {
	b, ok := s.disk.read().Get(prefixSerial + serialNumber)
	return ok && b[0] == 1, nil
}

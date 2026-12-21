package simulation

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"reflect"
	"testing"

	raftpb "github.com/alipourhabibi/raft/gen/go/raft/v1"
	"github.com/alipourhabibi/raft/internal/raft"
	"google.golang.org/protobuf/proto"
)

// one of every message that crosses the network, with empty, nil and full
// fields
func codecSamples() []any {
	cfg := &raftpb.Entry{
		Term: 3, Type: raftpb.EntryType(1), SerialNumber: "c1.1-0",
		Config: &raftpb.ClusterConfig{Nodes: map[string]string{"node0": "a", "node1": "b", "node2": "c"}},
	}
	return []any{
		raft.RequestVoteRequest{},
		raft.RequestVoteRequest{Term: 7, CandidateID: "node2", LastLogIndex: 1 << 40, LastLogTerm: 6},
		raft.RequestVoteResponse{},
		raft.RequestVoteResponse{Term: 9, Granted: true},
		raft.AppendEntriesRequest{},                              // nil entries
		raft.AppendEntriesRequest{Entries: []*raftpb.Entry{}},    // empty entries
		raft.AppendEntriesRequest{Entries: []*raftpb.Entry{nil}}, // a nil entry
		raft.AppendEntriesRequest{Entries: []*raftpb.Entry{{}}},  // an empty entry
		raft.AppendEntriesRequest{
			Term: 4, LeaderID: "node1", PrevLogIndex: 10, PrevLogTerm: 3, LeaderCommit: 9, Seq: 77,
			Entries: []*raftpb.Entry{{Command: "SET X c0.1", Term: 4, SerialNumber: "c3.1-1"}, cfg, {Command: "NO OP", Term: 4}},
		},
		raft.AppendEntriesResponse{},
		raft.AppendEntriesResponse{Term: 2, Success: true, Seq: ^uint64(0)},
		ClientSubmit{},
		ClientSubmit{Serial: "c3.1-0", Command: "SET X c0.0"},
		ClientSubmitResp{},
		ClientSubmitResp{Serial: "c3.1-0", Success: true, LeaderID: "node0", Err: "timeout"},
		ClientGet{},
		ClientGet{Serial: "c3.2-4", Command: "GET X"},
		ClientGetResp{},
		ClientGetResp{Serial: "c3.2-4", Status: true, Value: "c0.0 with spaces\x00", LeaderID: "node2", Err: "x"},
		ClientRun{},
		ClientRun{Command: "SET X c0.0"},
	}
}

// equal compares two messages; entries are protobuf, so reflect alone won't do
func equal(a, b any) bool {
	ae, aok := a.(raft.AppendEntriesRequest)
	be, bok := b.(raft.AppendEntriesRequest)
	if !aok || !bok {
		return reflect.DeepEqual(a, b)
	}
	if (ae.Entries == nil) != (be.Entries == nil) || len(ae.Entries) != len(be.Entries) {
		return false
	}
	for i := range ae.Entries {
		if (ae.Entries[i] == nil) != (be.Entries[i] == nil) || !proto.Equal(ae.Entries[i], be.Entries[i]) {
			return false
		}
	}
	ae.Entries, be.Entries = nil, nil
	return reflect.DeepEqual(ae, be)
}

func TestCodecRoundTrip(t *testing.T) {
	for _, m := range codecSamples() {
		got, err := decode(encode(m))
		if err != nil {
			t.Fatalf("%#v: %v", m, err)
		}
		if !equal(got, m) {
			t.Fatalf("round trip:\n got %#v\nwant %#v", got, m)
		}
	}
}

func TestCodecStable(t *testing.T) {
	for _, m := range codecSamples() {
		// many times: the config entry's map must not change the bytes
		first := encode(m)
		for range 20 {
			if b := encode(m); !bytes.Equal(b, first) {
				t.Fatalf("%#v encodes two ways:\n%x\n%x", m, first, b)
			}
		}
	}
}

func TestCodecGarbage(t *testing.T) {
	bad := [][]byte{nil, {}, {0}, {255}, {kindRequestVote}, {kindRequestVoteResp, 0, 0, 0, 0, 0, 0, 0, 0, 2}}
	// every message cut short, and with a byte too many
	for _, m := range codecSamples() {
		b := encode(m)
		for i := range len(b) {
			bad = append(bad, b[:i])
		}
		bad = append(bad, append(b, 0))
	}
	r := rand.New(rand.NewPCG(1, 2))
	for range 20_000 {
		b := make([]byte, r.IntN(64))
		for i := range b {
			b[i] = byte(r.IntN(256))
		}
		if len(b) > 0 {
			b[0] = byte(r.IntN(int(kindClientRun) + 2)) // mostly real kinds
		}
		bad = append(bad, b)
	}
	for _, b := range bad {
		m, err := decode(b) // must not panic
		if err == nil {
			// random bytes can be a real message; then they must be its encoding
			if !bytes.Equal(encode(m), b) {
				t.Fatalf("%x decoded to %#v, which encodes as %x", b, m, encode(m))
			}
			continue
		}
		if !errors.Is(err, errBadMessage) {
			t.Fatalf("%x: error %v is not errBadMessage", b, err)
		}
	}
}

func TestDescribe(t *testing.T) {
	ae := raft.AppendEntriesRequest{Term: 1, LeaderID: "node0", Seq: 3, Entries: []*raftpb.Entry{{Command: "SET X 1", Term: 1}}}
	want := "AppendEntries term=1 prevIndex=0 prevTerm=0 entries=1 commit=0 seq=3"
	if got := Describe(encode(ae)); got != want {
		t.Fatalf("Describe = %q, want %q", got, want)
	}
	for _, m := range codecSamples() {
		if got := Describe(encode(m)); got != describe(m) {
			t.Fatalf("%#v: Describe = %q, want %q", m, got, describe(m))
		}
	}
	for _, b := range [][]byte{nil, {}, {255}, {kindRequestVote}} {
		if got := Describe(b); got != Undecodable {
			t.Fatalf("Describe(%x) = %q, want %q", b, got, Undecodable)
		}
	}
}

package simulation

import (
	"encoding/binary"
	"errors"
	"fmt"

	raftpb "github.com/alipourhabibi/raft/gen/go/raft/v1"
	"github.com/alipourhabibi/raft/internal/raft"
	"google.golang.org/protobuf/proto"
)

// Every message that crosses the sim network is bytes: one kind byte, then
// the fields in order. Integers are 8 bytes little endian, a bool is one
// byte, 0 or 1, a string is a uvarint length and then its bytes. An entry is
// protobuf with deterministic map order, so the cluster config of a config
// entry encodes the same every time.
const (
	kindRequestVote byte = iota + 1
	kindRequestVoteResp
	kindAppendEntries
	kindAppendEntriesResp
	kindClientSubmit
	kindClientSubmitResp
	kindClientGet
	kindClientGetResp
	kindClientRun
)

var errBadMessage = errors.New("harness: bad message")

// encode turns a raft message or a client message into bytes. A type it
// doesn't know is a harness bug.
func encode(msg any) []byte {
	var b []byte
	switch m := msg.(type) {
	case raft.RequestVoteRequest:
		b = append(b, kindRequestVote)
		b = binary.LittleEndian.AppendUint64(b, m.Term)
		b = appendString(b, string(m.CandidateID))
		b = binary.LittleEndian.AppendUint64(b, m.LastLogIndex)
		b = binary.LittleEndian.AppendUint64(b, m.LastLogTerm)

	case raft.RequestVoteResponse:
		b = append(b, kindRequestVoteResp)
		b = binary.LittleEndian.AppendUint64(b, m.Term)
		b = appendBool(b, m.Granted)

	case raft.AppendEntriesRequest:
		b = append(b, kindAppendEntries)
		b = binary.LittleEndian.AppendUint64(b, m.Term)
		b = appendString(b, string(m.LeaderID))
		b = binary.LittleEndian.AppendUint64(b, m.PrevLogIndex)
		b = binary.LittleEndian.AppendUint64(b, m.PrevLogTerm)
		b = binary.LittleEndian.AppendUint64(b, m.LeaderCommit)
		b = binary.LittleEndian.AppendUint64(b, m.Seq)
		b = appendEntries(b, m.Entries)

	case raft.AppendEntriesResponse:
		b = append(b, kindAppendEntriesResp)
		b = binary.LittleEndian.AppendUint64(b, m.Term)
		b = appendBool(b, m.Success)
		b = binary.LittleEndian.AppendUint64(b, m.Seq)

	case ClientSubmit:
		b = append(b, kindClientSubmit)
		b = appendString(b, m.Serial)
		b = appendString(b, m.Command)

	case ClientSubmitResp:
		b = append(b, kindClientSubmitResp)
		b = appendString(b, m.Serial)
		b = appendBool(b, m.Success)
		b = appendString(b, m.LeaderID)
		b = appendString(b, m.Err)

	case ClientGet:
		b = append(b, kindClientGet)
		b = appendString(b, m.Serial)
		b = appendString(b, m.Command)

	case ClientGetResp:
		b = append(b, kindClientGetResp)
		b = appendString(b, m.Serial)
		b = appendBool(b, m.Status)
		b = appendString(b, m.Value)
		b = appendString(b, m.LeaderID)
		b = appendString(b, m.Err)

	case ClientRun:
		b = append(b, kindClientRun)
		b = appendString(b, m.Command)

	default:
		panic(fmt.Sprintf("harness: no encoding for %T", msg))
	}
	return b
}

// decode reads what encode wrote. Bytes that encode can't have written give
// an error, never a panic.
func decode(b []byte) (any, error) {
	if len(b) == 0 {
		return nil, fmt.Errorf("%w: empty", errBadMessage)
	}
	r := &reader{b: b[1:]}
	var out any
	switch b[0] {
	case kindRequestVote:
		out = raft.RequestVoteRequest{
			Term:         r.u64(),
			CandidateID:  raft.NodeID(r.str()),
			LastLogIndex: r.u64(),
			LastLogTerm:  r.u64(),
		}

	case kindRequestVoteResp:
		out = raft.RequestVoteResponse{Term: r.u64(), Granted: r.bool()}

	case kindAppendEntries:
		out = raft.AppendEntriesRequest{
			Term:         r.u64(),
			LeaderID:     raft.NodeID(r.str()),
			PrevLogIndex: r.u64(),
			PrevLogTerm:  r.u64(),
			LeaderCommit: r.u64(),
			Seq:          r.u64(),
			Entries:      r.entries(),
		}

	case kindAppendEntriesResp:
		out = raft.AppendEntriesResponse{Term: r.u64(), Success: r.bool(), Seq: r.u64()}

	case kindClientSubmit:
		out = ClientSubmit{Serial: r.str(), Command: r.str()}

	case kindClientSubmitResp:
		out = ClientSubmitResp{Serial: r.str(), Success: r.bool(), LeaderID: r.str(), Err: r.str()}

	case kindClientGet:
		out = ClientGet{Serial: r.str(), Command: r.str()}

	case kindClientGetResp:
		out = ClientGetResp{Serial: r.str(), Status: r.bool(), Value: r.str(), LeaderID: r.str(), Err: r.str()}

	case kindClientRun:
		out = ClientRun{Command: r.str()}

	default:
		return nil, fmt.Errorf("%w: kind %d", errBadMessage, b[0])
	}
	if r.err == nil && len(r.b) > 0 {
		r.err = fmt.Errorf("%w: %d bytes left over", errBadMessage, len(r.b))
	}
	if r.err != nil {
		return nil, r.err
	}
	return out, nil
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

// appendEntries writes a nil slice as 0 and n entries as n+1, so a nil and
// an empty slice come back as they went in. Each entry has a presence byte,
// a nil entry is 0.
func appendEntries(b []byte, entries []*raftpb.Entry) []byte {
	if entries == nil {
		return binary.AppendUvarint(b, 0)
	}
	b = binary.AppendUvarint(b, uint64(len(entries))+1)
	for _, e := range entries {
		if e == nil {
			b = append(b, 0)
			continue
		}
		pb, err := proto.MarshalOptions{Deterministic: true}.Marshal(e)
		if err != nil {
			panic(fmt.Sprintf("harness: marshal entry: %v", err))
		}
		b = append(b, 1)
		b = binary.AppendUvarint(b, uint64(len(pb)))
		b = append(b, pb...)
	}
	return b
}

// reader keeps the first error and returns zero values after it, so a
// decoder reads all its fields and checks once.
type reader struct {
	b   []byte
	err error
}

func (r *reader) fail(what string) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: short or bad %s", errBadMessage, what)
	}
	r.b = nil
}

func (r *reader) u64() uint64 {
	if len(r.b) < 8 {
		r.fail("integer")
		return 0
	}
	v := binary.LittleEndian.Uint64(r.b)
	r.b = r.b[8:]
	return v
}

func (r *reader) bool() bool {
	if len(r.b) < 1 || r.b[0] > 1 {
		r.fail("bool")
		return false
	}
	v := r.b[0] == 1
	r.b = r.b[1:]
	return v
}

// length reads a uvarint that must fit in what is left.
func (r *reader) length(what string) int {
	n, k := binary.Uvarint(r.b)
	if k <= 0 || n > uint64(len(r.b)-k) {
		r.fail(what)
		return 0
	}
	r.b = r.b[k:]
	return int(n)
}

func (r *reader) str() string {
	n := r.length("string")
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func (r *reader) entries() []*raftpb.Entry {
	n, k := binary.Uvarint(r.b)
	// every entry takes at least one byte, so a count past that is garbage
	if k <= 0 || n > uint64(len(r.b)-k)+1 {
		r.fail("entry count")
		return nil
	}
	r.b = r.b[k:]
	if n == 0 {
		return nil
	}
	out := make([]*raftpb.Entry, n-1)
	for i := range out {
		if r.err != nil {
			return nil
		}
		if r.bool() == false {
			continue // nil entry, or an error bool() recorded
		}
		pb := r.b[:r.length("entry")]
		r.b = r.b[len(pb):]
		e := &raftpb.Entry{}
		if err := proto.Unmarshal(pb, e); err != nil {
			r.fail("entry")
			return nil
		}
		out[i] = e
	}
	return out
}

// describe is one line about a decoded message, for traces.
func describe(msg any) string {
	switch m := msg.(type) {
	case raft.RequestVoteRequest:
		return fmt.Sprintf("RequestVote term=%d candidate=%s lastIndex=%d lastTerm=%d",
			m.Term, m.CandidateID, m.LastLogIndex, m.LastLogTerm)

	case raft.RequestVoteResponse:
		return fmt.Sprintf("RequestVote-resp term=%d granted=%v", m.Term, m.Granted)

	case raft.AppendEntriesRequest:
		return fmt.Sprintf("AppendEntries term=%d prevIndex=%d prevTerm=%d entries=%d commit=%d seq=%d",
			m.Term, m.PrevLogIndex, m.PrevLogTerm, len(m.Entries), m.LeaderCommit, m.Seq)

	case raft.AppendEntriesResponse:
		return fmt.Sprintf("AppendEntries-resp term=%d success=%v seq=%d",
			m.Term, m.Success, m.Seq)

	case fmt.Stringer:
		return m.String()
	}
	return fmt.Sprintf("%T", msg)
}

// Undecodable is what Describe gives for bytes that are no message.
const Undecodable = "<undecodable>"

// Describe is one line about an encoded message, for the lab's event
// summary. It only reads data, and bytes that are no message give
// Undecodable, never a panic.
func Describe(data []byte) string {
	msg, err := decode(data)
	if err != nil {
		return Undecodable
	}
	return describe(msg)
}

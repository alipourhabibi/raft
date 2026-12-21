package simulation

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

const (
	opGet      = "get"
	opSubmit   = "submit"
	timerRetry = "retry"
	retryAfter = 200 * sys.Millisecond

	keyClientInc  = "client/inc"  // how many times this client started
	keyClientNext = "client/next" // index of the first command not yet acked
	keyClientRun  = "client/run"  // how many commands came from the outside
)

// clientRunKey is where the i-th command from the outside is kept.
func clientRunKey(i uint64) string {
	return keyClientRun + "/" + strconv.FormatUint(i, 10)
}

// OpInfo is the Value of a history op: what was sent, and for a read, what
// came back.
type OpInfo struct {
	Serial string
	Cmd    string
	Result string // reads only
}

type ClientSubmit struct {
	Serial  string
	Command string
}

type ClientSubmitResp struct {
	Serial   string
	Success  bool
	LeaderID string // set when the node was not the leader
	Err      string // set when raft returned an error (timeout, bad input)
}

// ClientRun tells a client, from the outside, to run one more command after
// its script. It is the only message a client takes from sys.Outside.
type ClientRun struct {
	Command string
}

// EncodeClientRun is the body of a send input that makes a client run cmd.
func EncodeClientRun(cmd string) []byte {
	return encode(ClientRun{Command: cmd})
}

type ClientGet struct {
	Serial  string
	Command string // "GET X"
}

type ClientGetResp struct {
	Serial   string
	Status   bool
	Value    string
	LeaderID string
	Err      string
}

// clientDriver is a client program, alone on its machine. Its address is
// its machine's name.
type clientDriver struct {
	servers  []sys.Addr // the raft nodes, sorted
	script   []string   // the commands given at build time
	commands []string   // script, then the commands from the outside

	// harness glue: what the client saw goes in the history, at sim time
	history *hunt.History
	sim     *sim.Sim // history uses sim time, node clocks can be skewed

	// next and inc are on disk, the rest is volatile
	self    sys.Addr
	inc     uint64 // incarnation, part of every serial
	next    int    // index into commands of the command in flight
	target  int    // index into servers
	pending bool   // a command is in flight
	serial  string // serial of the command in flight
}

func (c *clientDriver) key() uint64 {
	return uint64(c.next)
}

func (c *clientDriver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// OnStart continues after the last acked command instead of starting over.
// The serials carry the incarnation, so a command resent after a crash is a
// new request: dedup can't ack it for an effect from before it was sent.
func (c *clientDriver) OnStart(ctx sys.Ctx) {
	c.self = ctx.Self()
	v := ctx.Volume("data")
	inc, _ := getU64(v, keyClientInc)
	c.inc = inc + 1
	next, _ := getU64(v, keyClientNext)
	c.next, c.target, c.pending = int(next), 0, false
	c.commands = slices.Clone(c.script)
	runs, _ := getU64(v, keyClientRun)
	for i := range runs {
		b, _ := v.Get(clientRunKey(i))
		c.commands = append(c.commands, string(b))
	}
	putU64(v, keyClientInc, c.inc)
	v.Sync()
	c.sendNext(ctx)
}

func (c *clientDriver) OnTimer(ctx sys.Ctx, name string) {
	if name != timerRetry {
		panic(fmt.Sprintf("client: unknown timer %q", name))
	}
	if !c.pending {
		return
	}
	// nothing came back in time: try the next server
	c.target = (c.target + 1) % len(c.servers)
	c.send(ctx)
}

func isRead(cmd string) bool {
	return strings.HasPrefix(strings.ToUpper(cmd), "GET ")
}

func (c *clientDriver) sendNext(ctx sys.Ctx) {
	if c.next >= len(c.commands) {
		return // done
	}
	cmd := c.commands[c.next]
	c.serial = fmt.Sprintf("%s.%d-%d", c.self, c.inc, c.next)
	c.pending = true

	kind := opSubmit
	if isRead(cmd) {
		kind = opGet
	}
	c.history.InvokeValue(c.sim.Now(), c.self, kind, c.key(), OpInfo{Serial: c.serial, Cmd: cmd})
	c.send(ctx)
}

func (c *clientDriver) send(ctx sys.Ctx) {
	cmd := c.commands[c.next]
	to := c.servers[c.target]
	if isRead(cmd) {
		ctx.Send(to, encode(ClientGet{Serial: c.serial, Command: cmd}))
	} else {
		ctx.Send(to, encode(ClientSubmit{Serial: c.serial, Command: cmd}))
	}
	ctx.SetTimer(timerRetry, retryAfter)
}

func (c *clientDriver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	if from == sys.Outside {
		c.run(ctx, data)
		return
	}
	if c.indexOf(from) < 0 {
		panic(fmt.Sprintf("client: message from %s, not a server", from))
	}
	msg, err := decode(data)
	if err != nil {
		panic(fmt.Sprintf("client: from %s: %v", from, err))
	}
	ctx.Note(noteDeliver, string(from), describe(msg))

	var serial, leaderID, value string
	var success, read bool

	switch m := msg.(type) {
	case ClientSubmitResp:
		serial, success, leaderID = m.Serial, m.Success, m.LeaderID
	case ClientGetResp:
		serial, success, leaderID, value, read = m.Serial, m.Status, m.LeaderID, m.Value, true
	default:
		panic(fmt.Sprintf("client: unexpected %T", msg))
	}

	if !c.pending || serial != c.serial {
		return // stale answer to an older attempt
	}

	switch {
	case success:
		if read {
			info := OpInfo{Serial: c.serial, Cmd: c.commands[c.next], Result: value}
			c.history.CompleteValue(c.sim.Now(), c.self, c.key(), info)
		} else {
			c.history.Complete(c.sim.Now(), c.self, c.key())
		}
		c.pending = false
		c.next++
		v := ctx.Volume("data")
		putU64(v, keyClientNext, uint64(c.next))
		v.Sync()
		c.sendNext(ctx)

	case leaderID != "":
		// the leader id is its address
		if i := c.indexOf(sys.Addr(leaderID)); i >= 0 {
			c.target = i
		}
		c.send(ctx)

	default:
		// no hint or an error: wait for the retry timer
	}
}

// run takes one more command from the outside. It is kept on disk, so the
// client still runs it after a crash, and starts it now if nothing is open.
func (c *clientDriver) run(ctx sys.Ctx, data []byte) {
	msg, err := decode(data)
	if err != nil {
		panic(fmt.Sprintf("client: from the outside: %v", err))
	}
	m, ok := msg.(ClientRun)
	if !ok {
		panic(fmt.Sprintf("client: %T from the outside", msg))
	}
	ctx.Note(noteDeliver, string(sys.Outside), describe(m))
	v := ctx.Volume("data")
	runs, _ := getU64(v, keyClientRun)
	v.Put(clientRunKey(runs), []byte(m.Command))
	putU64(v, keyClientRun, runs+1)
	v.Sync()
	c.commands = append(c.commands, m.Command)
	if !c.pending {
		c.sendNext(ctx)
	}
}

// indexOf is the index of a server in c.servers, -1 if a is none.
func (c *clientDriver) indexOf(a sys.Addr) int {
	for i, s := range c.servers {
		if s == a {
			return i
		}
	}
	return -1
}

func (c *clientDriver) AppendDigest(_ sys.View, b []byte) []byte {
	b = binary.LittleEndian.AppendUint64(b, uint64(c.next))
	b = appendBool(b, c.pending)
	return appendString(b, c.serial)
}

func (c *clientDriver) StateString(sys.View) string {
	return fmt.Sprintf("client next=%d/%d pending=%v target=%d",
		c.next, len(c.commands), c.pending, c.target)
}

// Inspect shows the client for a person. It only reads, like StateString.
func (c *clientDriver) Inspect(v sys.View) []sys.Panel {
	open := ""
	if c.pending {
		open = c.serial + " " + c.commands[c.next] + " to " + string(c.servers[c.target])
	}
	client := sys.Panel{Title: "client", Kind: "kv", Columns: []string{"key", "value"}, Rows: [][]string{
		{"address", string(v.Self())},
		{"incarnation", strconv.FormatUint(c.inc, 10)},
		{"next", strconv.Itoa(c.next) + "/" + strconv.Itoa(len(c.commands))},
		{"open", open},
	}}

	// the history is the only record of past operations, read it, never add
	ops := sys.Panel{Title: "ops", Kind: "table", Columns: []string{"serial", "kind", "command", "result"}}
	for _, op := range c.history.Ops() {
		if op.Node != v.Self() {
			continue
		}
		info, _ := op.Value.(OpInfo)
		result := op.Outcome.String()
		switch {
		case op.Outcome == hunt.Ok && op.Kind == opGet:
			result = strconv.Quote(info.Result)
		case op.Outcome != hunt.Ok && c.pending && info.Serial == c.serial:
			result = "open" // Ops reports open ops as unknown
		}
		ops.Rows = append(ops.Rows, []string{info.Serial, op.Kind, info.Cmd, result})
	}
	if n := len(ops.Rows); n > maxInspectRows {
		ops.Rows = ops.Rows[n-maxInspectRows:]
		ops.Title = "ops (last " + strconv.Itoa(maxInspectRows) + " of " + strconv.Itoa(n) + ")"
	}
	return []sys.Panel{client, ops}
}

func (m ClientSubmit) String() string {
	return fmt.Sprintf("SUBMIT serial=%s cmd=%q", m.Serial, m.Command)
}

func (m ClientSubmitResp) String() string {
	s := fmt.Sprintf("SUBMIT-resp serial=%s ok=%v", m.Serial, m.Success)
	if m.LeaderID != "" {
		s += " leader=" + m.LeaderID
	}
	if m.Err != "" {
		s += " err=" + m.Err
	}
	return s
}

func (m ClientRun) String() string {
	return fmt.Sprintf("RUN cmd=%q", m.Command)
}

func (m ClientGet) String() string {
	return fmt.Sprintf("GET serial=%s cmd=%q", m.Serial, m.Command)
}

func (m ClientGetResp) String() string {
	s := fmt.Sprintf("GET-resp serial=%s ok=%v value=%q", m.Serial, m.Status, m.Value)
	if m.LeaderID != "" {
		s += " leader=" + m.LeaderID
	}
	if m.Err != "" {
		s += " err=" + m.Err
	}
	return s
}

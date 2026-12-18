package simulation

import (
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/trace"
)

// noteDeliver is the note every program makes for a message it got: the
// sender, and the message decoded.
const noteDeliver = "deliver"

// Readable is the trace with each message delivery labelled by its note
// instead of its bytes, which are binary. Lanes and Mermaid draw deliveries
// but not notes, so this puts the note where they look. Nil without a trace.
func (c *Cluster) Readable() *trace.Recorder {
	if c.Rec == nil {
		return nil
	}
	recs := c.Rec.Records()
	label := map[uint64]string{} // event -> its delivery note
	for _, r := range recs {
		if r.Kind == sim.RecNote && r.Name == noteDeliver {
			label[r.Event] = r.Detail
		}
	}
	out := trace.NewRecorder(trace.KeepAll)
	for _, r := range recs {
		if r.Kind == sim.RecHandled && r.Name == "message" {
			if l, ok := label[r.Event]; ok {
				r.Data = []byte(l) // a copy of the record; the run's stays as it was
			}
		}
		out.Observe(r)
	}
	return out
}

package simulation

import (
	"errors"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

// shrinking keeps a failure's kind, so each invariant error must name its own,
// also inside the sim's InvariantError, and keep its text
func TestInvariantKind(t *testing.T) {
	for _, k := range invariantKinds {
		err := broken(k, "text %d", 1)
		wrapped := error(&sim.InvariantError{Err: err})
		if got := InvariantKind(wrapped); got != k.Error() {
			t.Fatalf("kind %q, want %q", got, k)
		}
		if err.Error() != "text 1" {
			t.Fatalf("text %q", err)
		}
	}
	if got := InvariantKind(errors.New("other")); got != "" {
		t.Fatalf("kind of another error is %q", got)
	}
}

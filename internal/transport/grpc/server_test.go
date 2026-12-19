package grpc

import (
	"errors"
	"testing"

	"github.com/alipourhabibi/raft/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToStatus(t *testing.T) {
	err := toStatus(raft.InvalidArgumentError("Command not provided"))
	if s, _ := status.FromError(err); s.Code() != codes.InvalidArgument || s.Message() != "Command not provided" {
		t.Fatalf("got %v", err)
	}

	other := errors.New("boom")
	if got := toStatus(other); got != other {
		t.Fatalf("other errors must pass through, got %v", got)
	}
	if toStatus(nil) != nil {
		t.Fatal("nil must stay nil")
	}
}

package siastorage

import (
	"context"
	"errors"
	"testing"

	proto4 "go.sia.tech/core/rhp/v4"
)

// TestClassifyReadErr pins the classification to the same categories
// tessera-sdk's (Rust) classify_rpc_error uses, so a probe's report is
// comparable regardless of which client produced it.
func TestClassifyReadErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want ShardFailureKind
	}{
		{"payment", proto4.ErrNotEnoughFunds, ShardFailureOutOfFunds},
		{"transport_code", proto4.NewRPCError(proto4.ErrorCodeTransport, "no route to host"), ShardFailureTransport},
		{"other_rpc_error", proto4.ErrSectorNotFound, ShardFailureHostRefusedOther},
		{"wrapped_payment", errFmt(proto4.ErrNotEnoughFunds), ShardFailureOutOfFunds},
		{"no_rpc_error_at_all", context.DeadlineExceeded, ShardFailureTransport},
		{"generic_dial_error", errors.New("dial tcp: connection refused"), ShardFailureTransport},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := classifyReadErr(c.err); got != c.want {
				t.Fatalf("classifyReadErr(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

// TestShardFailureKindString pins the JSON-facing string tokens to the exact
// snake_case spelling tessera-sdk (Rust) uses in its own probe report.
func TestShardFailureKindString(t *testing.T) {
	cases := map[ShardFailureKind]string{
		ShardFailureOutOfFunds:       "out_of_funds",
		ShardFailureTransport:        "transport",
		ShardFailureHostRefusedOther: "host_refused_other",
		ShardFailureUnknown:          "unknown",
	}
	for kind, want := range cases {
		if got := kind.String(); got != want {
			t.Fatalf("ShardFailureKind(%d).String() = %q, want %q", kind, got, want)
		}
	}
}

func errFmt(err error) error {
	return &wrappedErr{err}
}

type wrappedErr struct{ err error }

func (w *wrappedErr) Error() string { return "wrapped: " + w.err.Error() }
func (w *wrappedErr) Unwrap() error { return w.err }

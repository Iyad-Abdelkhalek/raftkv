package kv

import (
	"testing"
)

func TestOpRoundTrip(t *testing.T) {
	ops := []Op{
		{Type: OpGet, Key: "k"},
		{Type: OpPut, Key: "key with spaces", Value: "v", ClientID: 1<<63 + 5, Seq: 42},
		{Type: OpAppend, Key: "", Value: string([]byte{0, 1, 2, 255}), ClientID: 7, Seq: 1},
		{Type: OpDelete, Key: "ünïcode", ClientID: 3, Seq: 9},
	}
	for _, op := range ops {
		got, err := DecodeOp(EncodeOp(op))
		if err != nil || got != op {
			t.Fatalf("round trip %+v: got %+v, %v", op, got, err)
		}
	}
}

func FuzzDecodeOp(f *testing.F) {
	f.Add(EncodeOp(Op{Type: OpPut, Key: "a", Value: "b", ClientID: 1, Seq: 2}))
	f.Add([]byte{})
	f.Add([]byte{9, 1, 2})
	f.Fuzz(func(t *testing.T, b []byte) {
		op, err := DecodeOp(b)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to the same bytes.
		if string(EncodeOp(op)) != string(b) {
			t.Fatalf("decode/encode mismatch for %x", b)
		}
	})
}

func TestDeduplication(t *testing.T) {
	sm := NewStateMachine()
	op := Op{Type: OpAppend, Key: "k", Value: "x", ClientID: 1, Seq: 1}
	sm.Apply(op)
	sm.Apply(op) // retry of the same request
	if r := sm.Apply(Op{Type: OpGet, Key: "k", ClientID: 2, Seq: 1}); r.Value != "x" {
		t.Fatalf("duplicate append applied twice: %q", r.Value)
	}
	sm.Apply(Op{Type: OpAppend, Key: "k", Value: "y", ClientID: 1, Seq: 2})
	if r := sm.Apply(Op{Type: OpGet, Key: "k"}); r.Value != "xy" {
		t.Fatalf("got %q, want xy", r.Value)
	}
}

func TestSnapshotRestorePreservesSessions(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(Op{Type: OpPut, Key: "a", Value: "1", ClientID: 1, Seq: 5})
	sm2 := NewStateMachine()
	if err := sm2.Restore(sm.Snapshot()); err != nil {
		t.Fatal(err)
	}
	// The retried request must still be recognised after a restore.
	sm2.Apply(Op{Type: OpPut, Key: "a", Value: "dup", ClientID: 1, Seq: 5})
	if r := sm2.Apply(Op{Type: OpGet, Key: "a"}); r.Value != "1" {
		t.Fatalf("got %q after restore, want 1", r.Value)
	}
}

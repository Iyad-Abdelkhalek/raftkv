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

// Padded (non-minimal) varints must be rejected, or one op would have
// several encodings.
func TestDecodeOpRejectsPaddedVarints(t *testing.T) {
	canonical := EncodeOp(Op{Type: OpAppend, ClientID: 0x30, Seq: 0x30})
	if _, err := DecodeOp(canonical); err != nil {
		t.Fatalf("canonical encoding rejected: %v", err)
	}
	for _, b := range [][]byte{
		{3, 0x30, 0x30, 0, 0x80, 0},       // value length 0 as 80 00
		{3, 0xb0, 0x00, 0x30, 0, 0},       // client ID 0x30 as b0 00
		{3, 0x30, 0x30, 0x80, 0x80, 0, 0}, // key length 0 as 80 80 00
	} {
		if op, err := DecodeOp(b); err == nil {
			t.Errorf("padded encoding %x decoded to %+v", b, op)
		}
	}
}

func FuzzDecodeOp(f *testing.F) {
	f.Add(EncodeOp(Op{Type: OpPut, Key: "a", Value: "b", ClientID: 1, Seq: 2}))
	f.Add([]byte{})
	f.Add([]byte{9, 1, 2})
	f.Add([]byte{3, 0x30, 0x30, 0, 0x80, 0}) // padded uvarint, found by CI fuzzing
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

// Package kv is a linearizable key-value store replicated with Raft.
//
// Every operation, reads included, goes through the Raft log, so all
// replicas apply the same operations in the same order. Clients tag each
// request with a client ID and a sequence number; the state machine
// remembers the last sequence number and result per client, so a request
// retried after a timeout or leader change is applied exactly once.
package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
)

// OpType is the kind of operation.
type OpType uint8

const (
	OpGet OpType = iota + 1
	OpPut
	OpAppend
	OpDelete
)

func (t OpType) String() string {
	switch t {
	case OpGet:
		return "get"
	case OpPut:
		return "put"
	case OpAppend:
		return "append"
	case OpDelete:
		return "delete"
	}
	return fmt.Sprintf("OpType(%d)", t)
}

// Op is one client request.
type Op struct {
	Type     OpType
	Key      string
	Value    string
	ClientID uint64
	Seq      uint64
}

// Result is the outcome of an Op.
type Result struct {
	Value string // for Get: the value; for others: empty
	Found bool   // for Get and Delete: whether the key existed
}

type session struct {
	Seq    uint64
	Result Result
}

// StateMachine is the replicated state. It is deterministic: applying the
// same sequence of ops always produces the same state and results.
type StateMachine struct {
	data     map[string]string
	sessions map[uint64]session
}

// NewStateMachine returns an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply applies op and returns its result. A duplicate of a client's
// latest request returns the cached result without re-applying it.
func (sm *StateMachine) Apply(op Op) Result {
	if s, ok := sm.sessions[op.ClientID]; ok && op.Seq <= s.Seq {
		// Clients have at most one request outstanding, so anything at or
		// below the last sequence number is a retry of an applied request.
		return s.Result
	}
	var res Result
	switch op.Type {
	case OpGet:
		res.Value, res.Found = sm.data[op.Key]
	case OpPut:
		sm.data[op.Key] = op.Value
	case OpAppend:
		sm.data[op.Key] += op.Value
	case OpDelete:
		_, res.Found = sm.data[op.Key]
		delete(sm.data, op.Key)
	}
	if op.ClientID != 0 {
		sm.sessions[op.ClientID] = session{Seq: op.Seq, Result: res}
	}
	return res
}

// Len returns the number of keys stored.
func (sm *StateMachine) Len() int { return len(sm.data) }

type snapshot struct {
	Data     map[string]string
	Sessions map[uint64]session
}

// Snapshot serialises the state, including client sessions, which must be
// part of the snapshot or deduplication would break after a restore.
func (sm *StateMachine) Snapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshot{Data: sm.data, Sessions: sm.sessions}); err != nil {
		panic(fmt.Sprintf("kv: encode snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore replaces the state with a snapshot.
func (sm *StateMachine) Restore(data []byte) error {
	if len(data) == 0 {
		*sm = *NewStateMachine()
		return nil
	}
	var s snapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&s); err != nil {
		return fmt.Errorf("kv: decode snapshot: %w", err)
	}
	if s.Data == nil {
		s.Data = map[string]string{}
	}
	if s.Sessions == nil {
		s.Sessions = map[uint64]session{}
	}
	sm.data, sm.sessions = s.Data, s.Sessions
	return nil
}

// ---- wire encoding of ops in the Raft log ----
// Layout: type(1) | clientID(uvarint) | seq(uvarint) | len(key)(uvarint) | key | len(value)(uvarint) | value

var errBadOp = errors.New("kv: malformed op")

// EncodeOp serialises op for the Raft log.
func EncodeOp(op Op) []byte {
	b := make([]byte, 0, 1+3*binary.MaxVarintLen64+len(op.Key)+len(op.Value))
	b = append(b, byte(op.Type))
	b = binary.AppendUvarint(b, op.ClientID)
	b = binary.AppendUvarint(b, op.Seq)
	b = binary.AppendUvarint(b, uint64(len(op.Key)))
	b = append(b, op.Key...)
	b = binary.AppendUvarint(b, uint64(len(op.Value)))
	b = append(b, op.Value...)
	return b
}

// DecodeOp parses an op produced by EncodeOp.
func DecodeOp(b []byte) (Op, error) {
	var op Op
	if len(b) < 1 {
		return op, errBadOp
	}
	op.Type, b = OpType(b[0]), b[1:]
	if op.Type < OpGet || op.Type > OpDelete {
		return op, errBadOp
	}
	var ok bool
	if op.ClientID, b, ok = uvarint(b); !ok {
		return op, errBadOp
	}
	if op.Seq, b, ok = uvarint(b); !ok {
		return op, errBadOp
	}
	if op.Key, b, ok = lenString(b); !ok {
		return op, errBadOp
	}
	if op.Value, b, ok = lenString(b); !ok || len(b) != 0 {
		return op, errBadOp
	}
	return op, nil
}

// uvarint reads a minimally encoded uvarint. binary.Uvarint also accepts
// padded encodings such as 0x80 0x00 for 0, which would give one op several
// valid encodings; those are rejected so every op has exactly one.
func uvarint(b []byte) (uint64, []byte, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 || (n > 1 && b[n-1] == 0) {
		return 0, b, false
	}
	return v, b[n:], true
}

func lenString(b []byte) (string, []byte, bool) {
	n, b, ok := uvarint(b)
	if !ok || n > uint64(len(b)) {
		return "", b, false
	}
	return string(b[:n]), b[n:], true
}

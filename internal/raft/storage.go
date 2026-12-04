package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Storage persists a node's Raft state (current term, vote and log) together
// with its latest snapshot. Save must be atomic: after a crash, ReadState and
// ReadSnapshot return either the old pair or the new pair, never a mix. This
// matters because the persisted log is truncated at the snapshot's last
// included index.
type Storage interface {
	// Save durably stores state and snapshot. A nil snapshot keeps the
	// current one.
	Save(state, snapshot []byte) error
	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
	// StateSize returns the size in bytes of the persisted Raft state,
	// excluding the snapshot. Services use it to decide when to snapshot.
	StateSize() int
}

// MemoryStorage is an in-memory Storage for tests. Clone gives a crashed
// node's successor a copy of exactly what was durably saved.
type MemoryStorage struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

// NewMemoryStorage returns an empty MemoryStorage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (s *MemoryStorage) Save(state, snapshot []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = bytes.Clone(state)
	if snapshot != nil {
		s.snapshot = bytes.Clone(snapshot)
	}
	return nil
}

func (s *MemoryStorage) ReadState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.state), nil
}

func (s *MemoryStorage) ReadSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.snapshot), nil
}

func (s *MemoryStorage) StateSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.state)
}

// Clone returns an independent copy of the storage.
func (s *MemoryStorage) Clone() *MemoryStorage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &MemoryStorage{state: bytes.Clone(s.state), snapshot: bytes.Clone(s.snapshot)}
}

// FileStorage keeps state and snapshot in a single file that is replaced
// atomically (write to a temporary file, fsync, rename, fsync the directory).
// Rewriting the snapshot on every save is simple and obviously atomic; the
// cost is bounded because services compact the log once it grows past a
// threshold. A segmented write-ahead log would be the next step for
// throughput.
//
// File layout: magic "RKV1" | uint32 crc32(rest) | uint64 len(state) | state | snapshot
type FileStorage struct {
	mu       sync.Mutex
	dir      string
	state    []byte
	snapshot []byte
}

const (
	fileName  = "raft.dat"
	fileMagic = "RKV1"
)

// ErrCorrupt is returned when the storage file fails its checksum.
var ErrCorrupt = errors.New("raft: storage file is corrupt")

// OpenFileStorage opens (or creates) file storage in dir.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := mkdirAllDurable(dir); err != nil {
		return nil, err
	}
	// Remove temp files left by a crash during Save. Only one FileStorage
	// may own the directory, so none of them are in use.
	if stale, err := filepath.Glob(filepath.Join(dir, fileName+".tmp-*")); err == nil {
		for _, p := range stale {
			_ = os.Remove(p)
		}
	}
	s := &FileStorage{dir: dir}
	data, err := os.ReadFile(filepath.Join(dir, fileName))
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.decode(data); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *FileStorage) decode(data []byte) error {
	if len(data) < 16 || string(data[:4]) != fileMagic {
		return ErrCorrupt
	}
	sum := binary.BigEndian.Uint32(data[4:8])
	rest := data[8:]
	if crc32.ChecksumIEEE(rest) != sum {
		return ErrCorrupt
	}
	n := binary.BigEndian.Uint64(rest[:8])
	if n > uint64(len(rest)-8) {
		return ErrCorrupt
	}
	s.state = bytes.Clone(rest[8 : 8+n])
	s.snapshot = bytes.Clone(rest[8+n:])
	return nil
}

func (s *FileStorage) Save(state, snapshot []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshot
	if snapshot != nil {
		snap = snapshot
	}

	var buf bytes.Buffer
	buf.Grow(16 + len(state) + len(snap))
	buf.WriteString(fileMagic)
	buf.Write(make([]byte, 4)) // checksum placeholder
	_ = binary.Write(&buf, binary.BigEndian, uint64(len(state)))
	buf.Write(state)
	buf.Write(snap)
	out := buf.Bytes()
	binary.BigEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(out[8:]))

	if err := writeFileAtomic(s.dir, fileName, out); err != nil {
		return fmt.Errorf("raft: save state: %w", err)
	}
	s.state = bytes.Clone(state)
	s.snapshot = bytes.Clone(snap)
	return nil
}

func (s *FileStorage) ReadState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.state), nil
}

func (s *FileStorage) ReadSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.snapshot), nil
}

func (s *FileStorage) StateSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.state)
}

// mkdirAllDurable creates dir and any missing parents, then fsyncs the
// parent of each directory it created so the new entries survive a crash.
func mkdirAllDurable(dir string) error {
	dir = filepath.Clean(dir)
	var created []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(d); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		created = append(created, d)
		if filepath.Dir(d) == d {
			break
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, d := range created {
		if err := syncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func writeFileAtomic(dir, name string, data []byte) error {
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	if _, err := io.Copy(tmp, bytes.NewReader(data)); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDir(dir)
}

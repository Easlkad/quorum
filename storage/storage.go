// Package storage keeps a raft node's durable state in a directory: the
// latest snapshot in a file of its own, replaced atomically, and the term,
// vote and log entries after the snapshot in an append-only write-ahead log.
//
// Both files are sequences of records, each framed by its length and a CRC-32C
// checksum. Save appends one batch of records per Ready and syncs it before
// returning, so the caller may then send the Ready's messages. A crash in the
// middle of a write leaves a torn record at the end of the log, which Open
// cuts off. Only the last batch can lose records, and nothing it holds was
// acknowledged yet; its whole records survive, as if the node had crashed
// partway through persisting the Ready.
//
// A new snapshot is written to a temporary file that is synced and renamed
// over the old one, then the log is rewritten the same way to hold only what
// follows the snapshot. If the process dies between the two renames, Open
// applies the snapshot to the old log just as Save would have.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"github.com/Easlkad/quorum/raft"
)

const (
	walName    = "wal"
	snapName   = "snapshot"
	tmpSuffix  = ".tmp"
	headerSize = 8
	// maxRecord bounds a record's length, so a corrupt length cannot make
	// Open allocate without limit.
	maxRecord = 64 << 20
)

type recType byte

const (
	// recBase opens every log: the index and term of the snapshot the log
	// continues from.
	recBase recType = iota + 1
	// recState is a term and vote; the latest one counts.
	recState
	// recEntry is one log entry. It replaces every stored entry from its
	// index on, which is how a follower's conflicting suffix is cut.
	recEntry
	// recSnap is the snapshot file's only record.
	recSnap
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports stored state that a crash cannot explain: a damaged
// record before the end of the log, a damaged snapshot or records that
// contradict each other.
var ErrCorrupt = errors.New("storage: corrupt")

// Options tune a Storage.
type Options struct {
	// NoSync skips fsync. Data still reaches the OS, so it survives the
	// process but not the machine; meant for tests only.
	NoSync bool
}

// Storage is the durable state of one node. It is not safe for concurrent
// use.
type Storage struct {
	dir    string
	noSync bool
	wal    *os.File // opened for appending

	// A copy of what is stored, to rewrite the log after a snapshot.
	hs   raft.HardState
	snap raft.Snapshot
	ents []raft.Entry // from snap.Index+1

	buf []byte
	// err is set once a write has failed: what reached the disk is then
	// unknown, so every later Save fails too and the node must restart.
	err error
}

// Open opens the storage in dir, creating it if needed, and returns what a
// node restarts from.
func Open(dir string, opt Options) (*Storage, raft.Restore, error) {
	s := &Storage{dir: dir, noSync: opt.NoSync}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, raft.Restore{}, err
	}
	for _, name := range []string{walName, snapName} {
		if err := os.Remove(s.path(name + tmpSuffix)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, raft.Restore{}, err
		}
	}
	if err := s.load(); err != nil {
		return nil, raft.Restore{}, err
	}
	if s.wal == nil {
		f, err := os.OpenFile(s.path(walName), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return nil, raft.Restore{}, err
		}
		s.wal = f
	}
	return s, raft.Restore{HardState: s.hs, Snapshot: s.snap, Entries: slices.Clone(s.ents)}, nil
}

// Close closes the log file. The storage cannot be used afterwards.
func (s *Storage) Close() error {
	if s.wal == nil {
		return nil
	}
	err := s.wal.Close()
	s.wal = nil
	if s.err == nil {
		s.err = errors.New("storage: closed")
	}
	return err
}

// Save durably stores the Snapshot, HardState and Entries of rd, following
// the rules documented on raft.Ready. When it returns nil, rd's messages may
// be sent.
func (s *Storage) Save(rd raft.Ready) error {
	if s.err != nil {
		return s.err
	}
	if rd.Snapshot == nil && rd.HardState == nil && len(rd.Entries) == 0 {
		return nil
	}
	if err := s.check(rd); err != nil {
		return err
	}
	if rd.Snapshot != nil {
		s.ents = keepAfter(s.snap, s.ents, *rd.Snapshot)
		s.snap = *rd.Snapshot
	}
	if rd.HardState != nil {
		s.hs = *rd.HardState
	}
	if len(rd.Entries) > 0 {
		keep := rd.Entries[0].Index - s.snap.Index - 1
		s.ents = append(s.ents[:keep:keep], rd.Entries...)
	}

	var err error
	if rd.Snapshot != nil {
		if err = s.writeSnapshot(); err == nil {
			err = s.rewriteWAL()
		}
	} else {
		s.buf = s.buf[:0]
		if rd.HardState != nil {
			s.buf = appendState(s.buf, s.hs)
		}
		for _, e := range rd.Entries {
			s.buf = appendEntry(s.buf, e)
		}
		if _, err = s.wal.Write(s.buf); err == nil {
			err = s.sync(s.wal)
		}
	}
	if err != nil {
		s.err = fmt.Errorf("storage: write failed, restart required: %w", err)
		return s.err
	}
	return nil
}

// check rejects a Ready that does not follow on from what is stored, before
// anything is written.
func (s *Storage) check(rd raft.Ready) error {
	snap := s.snap
	if rd.Snapshot != nil {
		if rd.Snapshot.Index <= snap.Index || rd.Snapshot.Term == 0 {
			return fmt.Errorf("storage: snapshot %d/t%d after snapshot %d", rd.Snapshot.Index, rd.Snapshot.Term, snap.Index)
		}
		snap = *rd.Snapshot
	}
	if rd.HardState != nil && rd.HardState.Term < s.hs.Term {
		return fmt.Errorf("storage: term %d after term %d", rd.HardState.Term, s.hs.Term)
	}
	if len(rd.Entries) == 0 {
		return nil
	}
	last := s.snap.Index + uint64(len(s.ents))
	if rd.Snapshot != nil {
		last = snap.Index + uint64(len(keepAfter(s.snap, s.ents, snap)))
	}
	first := rd.Entries[0].Index
	if first <= snap.Index || first > last+1 {
		return fmt.Errorf("storage: entries from %d onto snapshot %d and log up to %d", first, snap.Index, last)
	}
	for i, e := range rd.Entries {
		if e.Index != first+uint64(i) || e.Term == 0 {
			return fmt.Errorf("storage: entry %d/t%d at position %d", e.Index, e.Term, first+uint64(i))
		}
	}
	return nil
}

// keepAfter returns the entries of a log (after snapshot old) that survive
// snapshot snap: those after it if the log holds its last entry, none
// otherwise.
func keepAfter(old raft.Snapshot, ents []raft.Entry, snap raft.Snapshot) []raft.Entry {
	if snap.Index > old.Index && snap.Index <= old.Index+uint64(len(ents)) && ents[snap.Index-old.Index-1].Term == snap.Term {
		return slices.Clone(ents[snap.Index-old.Index:])
	}
	return nil
}

func (s *Storage) writeSnapshot() error {
	b := appendRecord(nil, recSnap, func(b []byte) []byte {
		b = binary.AppendUvarint(b, s.snap.Index)
		b = binary.AppendUvarint(b, s.snap.Term)
		return append(b, s.snap.Data...)
	})
	return s.replace(snapName, b)
}

// rewriteWAL replaces the log with one holding the current state only.
func (s *Storage) rewriteWAL() error {
	b := appendBase(nil, s.snap)
	b = appendState(b, s.hs)
	for _, e := range s.ents {
		b = appendEntry(b, e)
	}
	// Windows cannot rename over an open file.
	if s.wal != nil {
		if err := s.wal.Close(); err != nil {
			return err
		}
		s.wal = nil
	}
	if err := s.replace(walName, b); err != nil {
		return err
	}
	f, err := os.OpenFile(s.path(walName), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	s.wal = f
	return nil
}

// replace atomically sets the contents of file name to b.
func (s *Storage) replace(name string, b []byte) error {
	tmp := s.path(name + tmpSuffix)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = s.sync(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path(name)); err != nil {
		return err
	}
	return s.syncDir()
}

// load reads the snapshot and replays the log into s, cutting off a torn
// tail. A missing log means a new node; it is created empty.
func (s *Storage) load() error {
	snapData, err := os.ReadFile(s.path(snapName))
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return err
	default:
		if s.snap, err = decodeSnapshot(snapData); err != nil {
			return err
		}
	}

	data, err := os.ReadFile(s.path(walName))
	if errors.Is(err, fs.ErrNotExist) {
		if s.snap.Index > 0 {
			return fmt.Errorf("%w: snapshot %d without a log", ErrCorrupt, s.snap.Index)
		}
		return s.rewriteWAL()
	}
	if err != nil {
		return err
	}
	base, end, err := s.replay(data)
	if err != nil {
		return err
	}
	if end < len(data) {
		if err := s.truncate(end); err != nil {
			return err
		}
	}

	// The snapshot is renamed into place before the log is rewritten, so
	// the log may still start before it, never after.
	walSnap := raft.Snapshot{Index: base.Index, Term: base.Term}
	switch {
	case s.snap.Index < base.Index:
		return fmt.Errorf("%w: log starts after %d but snapshot is %d", ErrCorrupt, base.Index, s.snap.Index)
	case s.snap.Index == base.Index && s.snap.Term != base.Term:
		return fmt.Errorf("%w: log starts after %d/t%d but snapshot is %d/t%d", ErrCorrupt, base.Index, base.Term, s.snap.Index, s.snap.Term)
	case s.snap.Index > base.Index:
		s.ents = keepAfter(walSnap, s.ents, s.snap)
		return s.rewriteWAL()
	}
	return nil
}

// replay applies the log's records to s. It returns the log's base and the
// offset where the intact records end.
func (s *Storage) replay(data []byte) (base raft.Snapshot, end int, err error) {
	for off := 0; off < len(data); {
		typ, payload, n, err := readRecord(data[off:])
		// Some file systems leave zeros, not the bytes written, at the end
		// of a file that a crash cut short.
		if err != nil && allZero(data[off:]) {
			err = errTorn
		}
		if errors.Is(err, errTorn) {
			if off == 0 {
				return base, 0, fmt.Errorf("%w: log has no intact first record", ErrCorrupt)
			}
			return base, off, nil
		}
		if err != nil {
			return base, 0, fmt.Errorf("%w: log record at offset %d: %v", ErrCorrupt, off, err)
		}
		if (off == 0) != (typ == recBase) {
			return base, 0, fmt.Errorf("%w: log record %d at offset %d", ErrCorrupt, typ, off)
		}
		r := reader{b: payload}
		switch typ {
		case recBase:
			base.Index, base.Term = r.uvarint(), r.uvarint()
		case recState:
			hs := raft.HardState{Term: r.uvarint(), Vote: raft.ID(r.uvarint())}
			if hs.Term < s.hs.Term {
				r.fail("term %d after term %d", hs.Term, s.hs.Term)
			}
			s.hs = hs
		case recEntry:
			e := raft.Entry{Index: r.uvarint(), Term: r.uvarint()}
			e.Data = r.rest()
			last := base.Index + uint64(len(s.ents))
			if e.Index <= base.Index || e.Index > last+1 || e.Term == 0 {
				r.fail("entry %d/t%d onto base %d and log up to %d", e.Index, e.Term, base.Index, last)
			}
			s.ents = append(s.ents[:e.Index-base.Index-1], e)
		default:
			r.fail("unknown record type %d", typ)
		}
		if r.err == nil && len(r.b) > 0 {
			r.fail("%d trailing bytes", len(r.b))
		}
		if r.err != nil {
			return base, 0, fmt.Errorf("%w: log record at offset %d: %v", ErrCorrupt, off, r.err)
		}
		off += n
		end = off
	}
	return base, end, nil
}

func (s *Storage) truncate(size int) error {
	f, err := os.OpenFile(s.path(walName), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if err = f.Truncate(int64(size)); err == nil {
		err = s.sync(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func decodeSnapshot(data []byte) (raft.Snapshot, error) {
	typ, payload, n, err := readRecord(data)
	switch {
	case err != nil:
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot: %v", ErrCorrupt, err)
	case typ != recSnap || n != len(data):
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot file has unexpected contents", ErrCorrupt)
	}
	r := reader{b: payload}
	snap := raft.Snapshot{Index: r.uvarint(), Term: r.uvarint()}
	snap.Data = r.rest()
	if r.err == nil && (snap.Index == 0 || snap.Term == 0) {
		r.fail("snapshot %d/t%d", snap.Index, snap.Term)
	}
	if r.err != nil {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot: %v", ErrCorrupt, r.err)
	}
	return snap, nil
}

func (s *Storage) path(name string) string { return filepath.Join(s.dir, name) }

func (s *Storage) sync(f *os.File) error {
	if s.noSync {
		return nil
	}
	return f.Sync()
}

// syncDir makes a rename durable. Windows cannot sync a directory; there
// the rename is left to the file system.
func (s *Storage) syncDir() error {
	if s.noSync || runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// Records are framed as: length (uint32 LE) of type+payload, CRC-32C
// (uint32 LE) of type+payload, type (1 byte), payload.

func appendRecord(b []byte, typ recType, payload func([]byte) []byte) []byte {
	start := len(b)
	b = append(b, make([]byte, headerSize)...)
	b = append(b, byte(typ))
	b = payload(b)
	body := b[start+headerSize:]
	binary.LittleEndian.PutUint32(b[start:], uint32(len(body)))
	binary.LittleEndian.PutUint32(b[start+4:], crc32.Checksum(body, crcTable))
	return b
}

func appendBase(b []byte, snap raft.Snapshot) []byte {
	return appendRecord(b, recBase, func(b []byte) []byte {
		b = binary.AppendUvarint(b, snap.Index)
		return binary.AppendUvarint(b, snap.Term)
	})
}

func appendState(b []byte, hs raft.HardState) []byte {
	return appendRecord(b, recState, func(b []byte) []byte {
		b = binary.AppendUvarint(b, hs.Term)
		return binary.AppendUvarint(b, uint64(hs.Vote))
	})
}

func appendEntry(b []byte, e raft.Entry) []byte {
	return appendRecord(b, recEntry, func(b []byte) []byte {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		return append(b, e.Data...)
	})
}

// errTorn marks a record a crash may have left half written: one that runs
// past the end of the data, or the last one, with a bad checksum.
var errTorn = errors.New("torn record")

// readRecord decodes the record at the start of b and returns its type,
// payload and encoded size.
func readRecord(b []byte) (recType, []byte, int, error) {
	if len(b) < headerSize {
		return 0, nil, 0, errTorn
	}
	size := int(binary.LittleEndian.Uint32(b))
	sum := binary.LittleEndian.Uint32(b[4:])
	switch {
	case size == 0:
		return 0, nil, 0, errors.New("record length 0")
	case headerSize+size > len(b):
		return 0, nil, 0, errTorn
	case size > maxRecord:
		return 0, nil, 0, fmt.Errorf("record length %d", size)
	}
	body := b[headerSize : headerSize+size]
	if crc32.Checksum(body, crcTable) != sum {
		if allZero(b[headerSize+size:]) {
			return 0, nil, 0, errTorn
		}
		return 0, nil, 0, errors.New("checksum mismatch")
	}
	return recType(body[0]), body[1:], headerSize + size, nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// reader decodes a record's payload; the first error sticks.
type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail("bad uvarint")
		return 0
	}
	r.b = r.b[n:]
	return v
}

// rest returns the remaining bytes as data, nil if there are none.
func (r *reader) rest() []byte {
	if r.err != nil || len(r.b) == 0 {
		return nil
	}
	out := r.b
	r.b = nil
	return out
}

func (r *reader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

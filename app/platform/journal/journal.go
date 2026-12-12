// Package journal is an append-only log of records in segment files. It is
// synchronous and has no goroutines: the caller owns the single writer.
//
// A record is framed as u32 length | u32 crc32c | payload, little-endian. Its
// LSN is its byte offset in the whole log; a segment file is named after the
// LSN of its first record and records never span segments. Append returns
// only after the records are fsynced. After any write or sync error the
// journal is failed and refuses further appends: what reached the disk is
// unknown, so the process must stop and recover on restart.
package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

const (
	headerSize = 8
	segSuffix  = ".seg"

	DefaultSegmentSize = 64 << 20
	// DefaultMaxRecord is a bound on one commit, far above any real one;
	// recovery checks lengths against the file, not against it.
	DefaultMaxRecord = 1 << 30
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrFailed wraps the error that made the journal stop accepting appends.
var ErrFailed = errors.New("journal: failed")

// ErrTooLarge is returned for a record above Options.MaxRecord; the journal
// stays usable.
var ErrTooLarge = errors.New("journal: record too large")

type Options struct {
	// SegmentSize is the size after which a new segment is started.
	SegmentSize int64
	// MaxRecord bounds one record, on write and on recovery.
	MaxRecord int
	// Preallocate writes a new segment out as zeros before using it. Appends
	// then overwrite allocated blocks and never change the file size, so the
	// sync after each append has no file metadata to commit, only the data.
	// The zeros after the last record read as the end of the log.
	Preallocate bool
	// DeferSync makes Append return after the write without syncing; the
	// caller calls Sync on its own schedule. Written records are in the
	// kernel and survive the death of the process, but those since the last
	// Sync are lost on power failure or a kernel crash.
	DeferSync bool
}

type Journal struct {
	dir   string
	opts  Options
	lock  *os.File
	f     *os.File
	base  uint64 // LSN of the open segment's first byte
	size  int64  // bytes in the open segment
	buf   []byte
	dirty bool // records written since the last sync
	err   error
	segs  int
	bytes uint64

	// readers are read-only handles of the segments for ReadAt, which runs
	// concurrently with the writer.
	rmu     sync.Mutex
	bases   []uint64
	readers map[uint64]*os.File
}

// Open locks dir against a second process, recovers the log and calls replay
// for every record in LSN order; the payload is only valid during the call. A torn or corrupt tail of the last segment
// (a crash mid-append) is truncated and synced; a bad record in an earlier,
// sealed segment is an error, because that data had been acknowledged.
func Open(dir string, opts Options, replay func(lsn uint64, payload []byte) error) (*Journal, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.MaxRecord <= 0 {
		opts.MaxRecord = DefaultMaxRecord
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("journal: %s is used by another process: %w", dir, err)
	}
	j := &Journal{dir: dir, opts: opts, lock: lock}
	if err := j.recover(replay); err != nil {
		_ = j.Close()
		return nil, err
	}
	return j, nil
}

func segName(base uint64) string { return fmt.Sprintf("%020d%s", base, segSuffix) }

func (j *Journal) segments() ([]uint64, error) {
	ents, err := os.ReadDir(j.dir)
	if err != nil {
		return nil, err
	}
	var bases []uint64
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), segSuffix)
		if !ok {
			continue
		}
		b, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("journal: unexpected file %s", e.Name())
		}
		bases = append(bases, b)
	}
	slices.Sort(bases)
	return bases, nil
}

func (j *Journal) recover(replay func(uint64, []byte) error) error {
	bases, err := j.segments()
	if err != nil {
		return err
	}
	next := uint64(0)
	var buf []byte // one buffer for all segments; replay must not keep payloads
	for i, base := range bases {
		if base != next {
			return fmt.Errorf("journal: segment %s should start at %d: a segment is missing", segName(base), next)
		}
		last := i == len(bases)-1
		path := filepath.Join(j.dir, segName(base))
		data, err := readInto(buf, path)
		if err != nil {
			return err
		}
		buf = data
		good, bad := scan(data, j.opts.MaxRecord, func(off int, payload []byte) error {
			if replay == nil {
				return nil
			}
			return replay(base+uint64(off), payload)
		})
		// The unused rest of a preallocated segment is zeros: the end of the
		// log, to be kept and written into.
		spare := last && errors.Is(bad, errTorn) && allZero(data[good:])
		if spare {
			bad = nil
		}
		if bad != nil && !errors.Is(bad, errTorn) {
			return bad
		}
		if bad != nil && !last {
			return fmt.Errorf("journal: sealed segment %s is corrupt at offset %d", segName(base), good)
		}
		// With DeferSync several unsynced records sit in the open segment and
		// a later one can reach the disk without an earlier one, so intact
		// records after a bad one are expected after a power failure: they
		// were never durable and are dropped with it.
		if bad != nil && !j.opts.DeferSync && intactAfter(data, good, j.opts.MaxRecord) {
			// A torn write only cuts the end: an intact record after the bad
			// one means corruption in the middle, and truncating would drop
			// acknowledged records.
			return fmt.Errorf("journal: segment %s is corrupt at offset %d with intact records after it", segName(base), good)
		}
		if last {
			f, err := os.OpenFile(path, os.O_RDWR, 0o640)
			if err != nil {
				return err
			}
			if good < len(data) && !spare {
				if err := f.Truncate(int64(good)); err != nil {
					_ = f.Close()
					return err
				}
				if err := f.Sync(); err != nil {
					_ = f.Close()
					return err
				}
			}
			if _, err := f.Seek(int64(good), io.SeekStart); err != nil {
				_ = f.Close()
				return err
			}
			j.f, j.base, j.size = f, base, int64(good)
		}
		next = base + uint64(good)
		j.bytes = next
	}
	j.segs = len(bases)
	j.bases = bases
	if j.f == nil {
		return j.create(0)
	}
	return nil
}

func allZero(b []byte) bool {
	for len(b) >= 8 {
		if binary.LittleEndian.Uint64(b) != 0 {
			return false
		}
		b = b[8:]
	}
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

func readInto(buf []byte, path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	n := int(info.Size())
	if cap(buf) < n {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

var errTorn = errors.New("journal: torn record")

// scan calls fn for each intact record and returns the end of the last one.
// bad is errTorn for a frame that is cut short, zero-length or fails its
// checksum, or the error fn returned.
func scan(data []byte, maxRecord int, fn func(off int, payload []byte) error) (good int, bad error) {
	pos := 0
	for pos < len(data) {
		if len(data)-pos < headerSize {
			return pos, errTorn
		}
		n := binary.LittleEndian.Uint32(data[pos:])
		sum := binary.LittleEndian.Uint32(data[pos+4:])
		if n == 0 || int64(n) > int64(maxRecord) || int64(n) > int64(len(data)-pos-headerSize) {
			return pos, errTorn
		}
		payload := data[pos+headerSize : pos+headerSize+int(n)]
		if crc32.Checksum(payload, crcTable) != sum {
			return pos, errTorn
		}
		if err := fn(pos, payload); err != nil {
			return pos, err
		}
		pos += headerSize + int(n)
	}
	return pos, nil
}

// intactAfter reports whether intact records follow the bad one at off, all
// the way to the end of the segment. The bad record's length cannot be trusted
// (it may be the corrupt part), so every later offset is tried. Requiring the
// run to end exactly at EOF keeps payload bytes that happen to look like a
// frame (prices are arbitrary bytes) from turning a torn tail into a refusal:
// where a write was torn is not up to the data. The checksummed bytes are
// bounded; past the bound recovery refuses rather than risk truncating.
func intactAfter(data []byte, off, maxRecord int) bool {
	// Past ext the segment is the zeros of preallocation: frames are looked
	// for in what was written, not in the whole file.
	ext := len(data)
	for ext > off && data[ext-1] == 0 {
		ext--
	}
	budget := 4*(ext-off) + 1<<20
	for p := off + 1; ext-p > headerSize; p++ {
		if frameAt(data, p, ext, maxRecord) < 0 {
			continue
		}
		q := p
		for q < ext {
			end := frameAt(data, q, ext, maxRecord)
			if end < 0 {
				break
			}
			n := end - q - headerSize
			if budget -= n; budget < 0 {
				return true
			}
			if crc32.Checksum(data[q+headerSize:end], crcTable) != binary.LittleEndian.Uint32(data[q+4:]) {
				break
			}
			q = end
		}
		if q >= ext {
			return true
		}
	}
	return false
}

// zeroSlack is how many zero bytes a record may end with and still be told
// from the zeros after the written extent (empty trailing sections of a batch
// are zero bytes).
const zeroSlack = 64

// frameAt returns the end of a frame whose header at p is plausible: a length
// that fits, followed by another plausible length or by nothing but zeros up
// to the end of data (ext is the end of the written bytes). -1 if not. It
// reads no payload, so it is cheap to try at every offset.
func frameAt(data []byte, p, ext, maxRecord int) int {
	plausible := func(p int) int {
		if ext-p < headerSize {
			return -1
		}
		n := int(binary.LittleEndian.Uint32(data[p:]))
		if n == 0 || n > maxRecord || n > len(data)-p-headerSize || p+headerSize+n > ext+zeroSlack {
			return -1
		}
		return p + headerSize + n
	}
	end := plausible(p)
	if end < 0 || (end < ext && plausible(end) < 0) {
		return -1
	}
	return end
}

// create starts a segment at base and syncs the directory, so the new file
// survives a crash before its first record is acknowledged.
func (j *Journal) create(base uint64) error {
	f, err := os.OpenFile(filepath.Join(j.dir, segName(base)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if j.opts.Preallocate {
		if err := zeroFill(f, j.opts.SegmentSize); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := syncDir(j.dir); err != nil {
		_ = f.Close()
		return err
	}
	j.f, j.base, j.size = f, base, 0
	j.segs++
	j.rmu.Lock()
	if n := len(j.bases); n == 0 || j.bases[n-1] != base {
		j.bases = append(j.bases, base)
	}
	j.rmu.Unlock()
	return nil
}

// ReadAt returns the payload of the record at lsn. It may be called from any
// goroutine for a record that Append has returned.
func (j *Journal) ReadAt(lsn uint64) ([]byte, error) {
	j.rmu.Lock()
	i, _ := slices.BinarySearch(j.bases, lsn+1)
	if i == 0 {
		j.rmu.Unlock()
		return nil, fmt.Errorf("journal: no record at %d", lsn)
	}
	base := j.bases[i-1]
	f := j.readers[base]
	if f == nil {
		var err error
		if f, err = os.Open(filepath.Join(j.dir, segName(base))); err != nil {
			j.rmu.Unlock()
			return nil, err
		}
		if j.readers == nil {
			j.readers = map[uint64]*os.File{}
		}
		j.readers[base] = f
	}
	j.rmu.Unlock()
	var hdr [headerSize]byte
	off := int64(lsn - base)
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return nil, fmt.Errorf("journal: record at %d: %w", lsn, err)
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n == 0 || int64(n) > int64(j.opts.MaxRecord) {
		return nil, fmt.Errorf("journal: no record at %d", lsn)
	}
	p := make([]byte, n)
	if _, err := f.ReadAt(p, off+headerSize); err != nil {
		return nil, fmt.Errorf("journal: record at %d: %w", lsn, err)
	}
	if crc32.Checksum(p, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
		return nil, fmt.Errorf("journal: record at %d fails its checksum", lsn)
	}
	return p, nil
}

// zeroFill writes n zero bytes, syncs them with the file size and leaves the
// offset at the start.
func zeroFill(f *os.File, n int64) error {
	zeros := make([]byte, 1<<20)
	for left := n; left > 0; {
		w, err := f.Write(zeros[:min(left, int64(len(zeros)))])
		if err != nil {
			return err
		}
		left -= int64(w)
	}
	if err := f.Sync(); err != nil {
		return err
	}
	_, err := f.Seek(0, io.SeekStart)
	return err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// Append writes the records and syncs them. lsns are their positions; sealed
// reports that a segment was completed during the call.
func (j *Journal) Append(records [][]byte) (lsns []uint64, sealed bool, err error) {
	if j.err != nil {
		return nil, false, j.err
	}
	for _, r := range records {
		if len(r) == 0 || len(r) > j.opts.MaxRecord {
			return nil, false, fmt.Errorf("%w: %d bytes (1..%d)", ErrTooLarge, len(r), j.opts.MaxRecord)
		}
	}
	lsns = make([]uint64, 0, len(records))
	j.buf = j.buf[:0]
	pending := int64(0)
	for _, r := range records {
		need := int64(headerSize + len(r))
		if j.size+pending > 0 && j.size+pending+need > j.opts.SegmentSize {
			if err := j.seal(); err != nil {
				return nil, false, j.fail(err)
			}
			sealed, pending = true, 0
		}
		lsns = append(lsns, j.base+uint64(j.size+pending))
		j.buf = binary.LittleEndian.AppendUint32(j.buf, uint32(len(r)))
		j.buf = binary.LittleEndian.AppendUint32(j.buf, crc32.Checksum(r, crcTable))
		j.buf = append(j.buf, r...)
		pending += need
	}
	if err := j.flush(); err != nil {
		return nil, false, j.fail(err)
	}
	if j.opts.DeferSync {
		j.dirty = true
		return lsns, sealed, nil
	}
	if err := datasync(j.f); err != nil {
		return nil, false, j.fail(err)
	}
	return lsns, sealed, nil
}

// Sync makes the records appended with DeferSync durable.
func (j *Journal) Sync() error {
	if j.err != nil {
		return j.err
	}
	if !j.dirty {
		return nil
	}
	if err := datasync(j.f); err != nil {
		return j.fail(err)
	}
	j.dirty = false
	return nil
}

func (j *Journal) flush() error {
	if len(j.buf) == 0 {
		return nil
	}
	n, err := j.f.Write(j.buf)
	j.size += int64(n)
	j.bytes += uint64(n)
	j.buf = j.buf[:0]
	return err
}

// seal writes and syncs what is buffered for the open segment, then starts
// the next one.
func (j *Journal) seal() error {
	if err := j.flush(); err != nil {
		return err
	}
	// A sealed segment ends at its last record: cut a zero tail left by
	// preallocation, whatever the option says now.
	if err := j.f.Truncate(j.size); err != nil {
		return err
	}
	if err := j.f.Sync(); err != nil {
		return err
	}
	if err := j.f.Close(); err != nil {
		return err
	}
	j.dirty = false
	return j.create(j.base + uint64(j.size))
}

func (j *Journal) fail(err error) error {
	j.err = fmt.Errorf("%w: %w", ErrFailed, err)
	return j.err
}

// Stats reports the log size and number of segments.
func (j *Journal) Stats() (bytes uint64, segments int) { return j.bytes, j.segs }

// Empty reports whether dir holds no journal records (or does not exist).
func Empty(dir string) (bool, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), segSuffix) {
			if blank, err := noRecords(filepath.Join(dir, e.Name())); err != nil || !blank {
				return false, err
			}
		}
	}
	return true, nil
}

// noRecords reports whether a segment file is empty or starts with the zeros
// of preallocation.
func noRecords(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	var hdr [headerSize]byte
	n, err := io.ReadFull(f, hdr[:])
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return false, err
	}
	return allZero(hdr[:n]), nil
}

func (j *Journal) Close() error {
	var err error
	if j.f != nil {
		if j.dirty && j.err == nil {
			err = datasync(j.f)
		}
		if e := j.f.Close(); err == nil {
			err = e
		}
		j.f = nil
	}
	j.rmu.Lock()
	for _, f := range j.readers {
		_ = f.Close()
	}
	j.readers = nil
	j.rmu.Unlock()
	if j.lock != nil {
		_ = j.lock.Close()
		j.lock = nil
	}
	return err
}

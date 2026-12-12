package journal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

type rec struct {
	lsn uint64
	p   string
}

func openAll(t testing.TB, dir string, opts Options) (*Journal, []rec) {
	t.Helper()
	var got []rec
	j, err := Open(dir, opts, func(lsn uint64, p []byte) error {
		got = append(got, rec{lsn, string(p)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return j, got
}

func appendAll(t testing.TB, j *Journal, ps ...string) []uint64 {
	t.Helper()
	rs := make([][]byte, len(ps))
	for i, p := range ps {
		rs[i] = []byte(p)
	}
	lsns, _, err := j.Append(rs)
	if err != nil {
		t.Fatal(err)
	}
	return lsns
}

func TestReplayAcrossSegmentsAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentSize: 64}
	j, got := openAll(t, dir, opts)
	if len(got) != 0 {
		t.Fatalf("fresh journal replayed %v", got)
	}
	var want []rec
	for i := range 20 {
		p := fmt.Sprintf("record-%02d", i)
		lsns := appendAll(t, j, p, p+"b")
		want = append(want, rec{lsns[0], p}, rec{lsns[1], p + "b"})
	}
	if _, segs := j.Stats(); segs < 5 {
		t.Fatalf("%d segments, want several with 64-byte segments", segs)
	}
	_ = j.Close()
	j, got = openAll(t, dir, opts)
	defer func() { _ = j.Close() }()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("replay\n%v\nwant\n%v", got, want)
	}
	lsns := appendAll(t, j, "after")
	if lsns[0] <= want[len(want)-1].lsn {
		t.Fatalf("lsn %d does not grow after reopen", lsns[0])
	}
	for _, r := range append(want, rec{lsns[0], "after"}) {
		p, err := j.ReadAt(r.lsn)
		if err != nil || string(p) != r.p {
			t.Fatalf("ReadAt(%d) = %q, %v; want %q", r.lsn, p, err, r.p)
		}
	}
}

func lastSegment(t *testing.T, dir string) string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "*"+segSuffix))
	if len(m) == 0 {
		t.Fatal("no segments")
	}
	return m[len(m)-1]
}

func TestTornTailIsTruncated(t *testing.T) {
	for name, tail := range map[string][]byte{
		"short header": {1, 2, 3},
		"zero length":  make([]byte, 20),
		"cut payload":  {50, 0, 0, 0, 1, 2, 3, 4, 'x'},
		"bad checksum": {1, 0, 0, 0, 9, 9, 9, 9, 'x'},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			j, _ := openAll(t, dir, Options{})
			appendAll(t, j, "a", "b")
			_ = j.Close()
			seg := lastSegment(t, dir)
			f, _ := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0)
			_, _ = f.Write(tail)
			_ = f.Close()

			j, got := openAll(t, dir, Options{})
			if len(got) != 2 {
				t.Fatalf("replayed %v, want the two intact records", got)
			}
			appendAll(t, j, "c")
			_ = j.Close()
			_, got = openAll(t, dir, Options{})
			if len(got) != 3 || got[2].p != "c" {
				t.Fatalf("after truncation and append: %v", got)
			}
		})
	}
}

func TestCorruptSealedSegmentRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{SegmentSize: 32})
	for range 6 {
		appendAll(t, j, "0123456789")
	}
	_ = j.Close()
	m, _ := filepath.Glob(filepath.Join(dir, "*"+segSuffix))
	data, _ := os.ReadFile(m[0])
	data[len(data)-1] ^= 0xff
	_ = os.WriteFile(m[0], data, 0o640)
	if _, err := Open(dir, Options{SegmentSize: 32}, nil); err == nil {
		t.Fatal("a corrupt sealed segment held acknowledged records: must not start")
	}
}

func TestSecondProcessIsLockedOut(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{})
	defer func() { _ = j.Close() }()
	if _, err := Open(dir, Options{}, nil); err == nil {
		t.Fatal("second open of a locked journal must fail")
	}
}

func TestRecordLimits(t *testing.T) {
	j, _ := openAll(t, t.TempDir(), Options{MaxRecord: 4})
	defer func() { _ = j.Close() }()
	if _, _, err := j.Append([][]byte{[]byte("12345")}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	if _, _, err := j.Append([][]byte{{}}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("empty: %v", err)
	}
	appendAll(t, j, "1234") // still usable
}

func TestFailedJournalRefusesAppends(t *testing.T) {
	j, _ := openAll(t, t.TempDir(), Options{})
	_ = j.f.Close() // the next write fails
	if _, _, err := j.Append([][]byte{[]byte("x")}); !errors.Is(err, ErrFailed) {
		t.Fatalf("write error: %v", err)
	}
	if _, _, err := j.Append([][]byte{[]byte("y")}); !errors.Is(err, ErrFailed) {
		t.Fatalf("after a failure: %v, want every append refused", err)
	}
}

func TestEmpty(t *testing.T) {
	dir := t.TempDir()
	if ok, err := Empty(filepath.Join(dir, "none")); !ok || err != nil {
		t.Fatalf("missing dir: %v %v", ok, err)
	}
	j, _ := openAll(t, dir, Options{})
	if ok, _ := Empty(dir); !ok {
		t.Fatal("no records yet")
	}
	appendAll(t, j, "x")
	_ = j.Close()
	if ok, _ := Empty(dir); ok {
		t.Fatal("has a record")
	}
}

// FuzzRecover appends random bytes after intact records of the last segment:
// recovery must keep exactly the intact prefix and accept appends after it.
func FuzzRecover(f *testing.F) {
	f.Add([]byte{1, 2, 3})
	f.Add([]byte{5, 0, 0, 0, 0, 0, 0, 0, 'a', 'b'})
	f.Add(bytes.Repeat([]byte{0xff}, 40))
	f.Fuzz(func(t *testing.T, tail []byte) {
		dir := t.TempDir()
		j, _ := openAll(t, dir, Options{MaxRecord: 1 << 10})
		appendAll(t, j, "alpha", "beta")
		_ = j.Close()
		seg := lastSegment(t, dir)
		fh, _ := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0)
		_, _ = fh.Write(tail)
		_ = fh.Close()
		before, _ := os.ReadFile(seg)

		// A bad frame followed by intact ones up to EOF looks like corruption
		// in the middle: refusing to start, with nothing truncated, is right.
		probe, err := Open(dir, Options{MaxRecord: 1 << 10}, nil)
		if err != nil {
			if after, _ := os.ReadFile(seg); !bytes.Equal(after, before) {
				t.Fatalf("refused (%v) but changed the segment", err)
			}
			return
		}
		_ = probe.Close()
		j, got := openAll(t, dir, Options{MaxRecord: 1 << 10})
		if len(got) < 2 || got[0].p != "alpha" || got[1].p != "beta" {
			t.Fatalf("lost intact records: %v", got)
		}
		appendAll(t, j, "gamma")
		_ = j.Close()
		_, again := openAll(t, dir, Options{MaxRecord: 1 << 10})
		if len(again) != len(got)+1 || again[len(again)-1].p != "gamma" {
			t.Fatalf("after recovery %v, then %v", got, again)
		}
	})
}

// A torn write only cuts the end of the open segment: a bad record followed
// by an intact one is corruption, and truncating would drop the acknowledged
// records after it.
func TestCorruptionInsideOpenSegmentRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{})
	appendAll(t, j, "first", "second", "third")
	_ = j.Close()
	seg := lastSegment(t, dir)
	data, _ := os.ReadFile(seg)
	data[headerSize+len("first")+headerSize] ^= 0xff // a payload byte of "second"
	_ = os.WriteFile(seg, data, 0o640)
	if _, err := Open(dir, Options{}, nil); err == nil {
		t.Fatal("acknowledged records follow the corrupt one: must not truncate them")
	}
	if after, _ := os.ReadFile(seg); len(after) != len(data) {
		t.Fatalf("segment truncated to %d bytes, was %d", len(after), len(data))
	}
}

// A corrupt length cannot be used to find the next record: the records after
// it are still found, and recovery refuses to truncate them.
func TestCorruptLengthInsideOpenSegmentRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{})
	appendAll(t, j, "first", "second", "third", "fourth")
	_ = j.Close()
	seg := lastSegment(t, dir)
	data, _ := os.ReadFile(seg)
	data[headerSize+len("first")] ^= 0x10 // the length field of "second"
	_ = os.WriteFile(seg, data, 0o640)
	if _, err := Open(dir, Options{}, nil); err == nil {
		t.Fatal("acknowledged records follow the corrupt length: must not truncate them")
	}
	if after, _ := os.ReadFile(seg); len(after) != len(data) {
		t.Fatalf("segment truncated to %d bytes, was %d", len(after), len(data))
	}
}

// Payload bytes may look like a frame (prices are arbitrary bytes). A torn
// record holding such a lookalike is still a torn tail: the lookalike does
// not run to the end of the segment.
func TestFrameLookalikeInsideTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{})
	inner := []byte("forged")
	var fake []byte
	fake = binary.LittleEndian.AppendUint32(fake, uint32(len(inner)))
	fake = binary.LittleEndian.AppendUint32(fake, crc32.Checksum(inner, crcTable))
	fake = append(fake, inner...)
	payload := append(append([]byte("xx"), fake...), "and more payload"...)
	appendAll(t, j, "a", string(payload))
	_ = j.Close()
	seg := lastSegment(t, dir)
	data, _ := os.ReadFile(seg)
	torn := len(data) - 5 // cut inside the payload, after the lookalike
	_ = os.WriteFile(seg, data[:torn], 0o640)
	j, got := openAll(t, dir, Options{})
	_ = j.Close()
	if len(got) != 1 || got[0].p != "a" {
		t.Fatalf("replayed %v, want only the intact record", got)
	}
}

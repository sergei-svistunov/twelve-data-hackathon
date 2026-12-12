package journal

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func writeAt(t *testing.T, dir string, off int64, b []byte) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, segName(0)), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(b, off); err != nil {
		t.Fatal(err)
	}
}

// A record whose end never reached the disk is a torn tail at any size, in a
// segment of the default size too.
func TestPreallocatedTornTailAtDefaultSegmentSize(t *testing.T) {
	for _, size := range []int{2 << 10, 16 << 10, 200 << 10} {
		dir := t.TempDir()
		opts := Options{Preallocate: true}
		j, _ := openAll(t, dir, opts)
		for range 10 {
			appendAll(t, j, string(bytes.Repeat([]byte{'a'}, 300)))
		}
		big := make([]byte, size)
		r := rand.New(rand.NewPCG(1, uint64(size)))
		for i := range big {
			big[i] = byte(r.Uint32())
		}
		lsn := appendAll(t, j, string(big))[0]
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		writeAt(t, dir, int64(lsn)+headerSize+int64(size*3/4), make([]byte, size/4))
		j, got := openAll(t, dir, opts)
		if len(got) != 10 {
			t.Fatalf("size %d: replayed %d records, want 10", size, len(got))
		}
		_ = j.Close()
	}
}

func TestDroppingPreallocateKeepsTheJournalReadable(t *testing.T) {
	dir := t.TempDir()
	j, _ := openAll(t, dir, Options{SegmentSize: 256, Preallocate: true})
	appendAll(t, j, "with-preallocation")
	_ = j.Close()
	j, _ = openAll(t, dir, Options{SegmentSize: 256})
	n := 1
	for _, segs := j.Stats(); segs < 3; _, segs = j.Stats() {
		appendAll(t, j, "without-preallocation-xxxxxxxxxxxxxxxxxxxx")
		n++
	}
	_ = j.Close()
	j, got := openAll(t, dir, Options{SegmentSize: 256})
	if len(got) != n {
		t.Fatalf("replayed %d records, want %d", len(got), n)
	}
	_ = j.Close()
}

// With deferred sync a later unsynced record can reach the disk without an
// earlier one: both were never durable, so the start drops them.
func TestDeferredSyncDropsUnsyncedRecordsWrittenOutOfOrder(t *testing.T) {
	for _, prealloc := range []bool{false, true} {
		dir := t.TempDir()
		opts := Options{SegmentSize: 4096, Preallocate: prealloc, DeferSync: true}
		j, _ := openAll(t, dir, opts)
		appendAll(t, j, "synced")
		if err := j.Sync(); err != nil {
			t.Fatal(err)
		}
		a := appendAll(t, j, "unsynced-a")[0]
		appendAll(t, j, "unsynced-b")
		_ = j.Close()
		writeAt(t, dir, int64(a), make([]byte, headerSize+len("unsynced-a")))
		j, got := openAll(t, dir, opts)
		if len(got) != 1 || got[0].p != "synced" {
			t.Fatalf("prealloc=%v: replayed %+v", prealloc, got)
		}
		_ = j.Close()
	}
}

func TestPreallocatedCorruptionWithFewSpareBytesRefusesToStart(t *testing.T) {
	for spare := 0; spare <= 9; spare++ {
		dir := t.TempDir()
		opts := Options{SegmentSize: 256, Preallocate: true}
		j, _ := openAll(t, dir, opts)
		appendAll(t, j, string(bytes.Repeat([]byte{'a'}, 100)))
		appendAll(t, j, string(bytes.Repeat([]byte{'b'}, 100)))
		appendAll(t, j, string(bytes.Repeat([]byte{'c'}, 256-3*headerSize-200-spare)))
		_ = j.Close()
		writeAt(t, dir, headerSize+5, []byte{0xff})
		if j, err := Open(dir, opts, nil); err == nil {
			_ = j.Close()
			t.Fatalf("spare=%d: corruption before intact records must refuse to start", spare)
		}
	}
}

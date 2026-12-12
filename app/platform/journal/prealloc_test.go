package journal

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPreallocatedSegments(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentSize: 256, Preallocate: true}
	if blank, err := Empty(dir); err != nil || !blank {
		t.Fatalf("missing dir: empty=%v err=%v", blank, err)
	}
	j, got := openAll(t, dir, opts)
	if len(got) != 0 {
		t.Fatalf("fresh journal replayed %d records", len(got))
	}
	// A preallocated segment without records is still an empty journal.
	if blank, err := Empty(dir); err != nil || !blank {
		t.Fatalf("preallocated only: empty=%v err=%v", blank, err)
	}
	var want []rec
	for i := range 40 {
		p := fmt.Sprintf("record-%03d-%s", i, "xxxxxxxxxxxxxxxxxxxx"[:i%20])
		lsn := appendAll(t, j, p)[0]
		want = append(want, rec{lsn, p})
		if b, err := j.ReadAt(lsn); err != nil || string(b) != p {
			t.Fatalf("ReadAt(%d) = %q, %v", lsn, b, err)
		}
	}
	if _, segs := j.Stats(); segs < 3 {
		t.Fatalf("want several segments, got %d", segs)
	}
	if blank, _ := Empty(dir); blank {
		t.Fatal("journal with records reported empty")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// The open segment keeps its zero tail across restarts; sealed ones end at their last record.
	bases, _ := (&Journal{dir: dir}).segments()
	for i, b := range bases {
		info, err := os.Stat(filepath.Join(dir, segName(b)))
		if err != nil {
			t.Fatal(err)
		}
		if last := i == len(bases)-1; last && info.Size() != opts.SegmentSize {
			t.Fatalf("open segment is %d bytes, want %d", info.Size(), opts.SegmentSize)
		} else if !last && uint64(info.Size()) != bases[i+1]-b {
			t.Fatalf("sealed segment %d is %d bytes, want %d", b, info.Size(), bases[i+1]-b)
		}
	}

	for range 2 {
		j, got = openAll(t, dir, opts)
		if len(got) != len(want) {
			t.Fatalf("replayed %d records, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("record %d: got %+v, want %+v", i, got[i], want[i])
			}
		}
		p := "after-reopen"
		want = append(want, rec{appendAll(t, j, p)[0], p})
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPreallocatedTornTailIsDropped(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentSize: 4096, Preallocate: true}
	j, _ := openAll(t, dir, opts)
	appendAll(t, j, "one", "two")
	lsn := appendAll(t, j, "three-is-torn")[0]
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// Cut the last record short the way a crash mid-write does: its tail is still zeros.
	f, err := os.OpenFile(filepath.Join(dir, segName(0)), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 6), int64(lsn)+headerSize+7); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	j, got := openAll(t, dir, opts)
	if len(got) != 2 || got[1].p != "two" {
		t.Fatalf("replayed %+v", got)
	}
	if again := appendAll(t, j, "three")[0]; again != lsn {
		t.Fatalf("new record at %d, want it to replace the torn one at %d", again, lsn)
	}
	_ = j.Close()
	if _, got = openAll(t, dir, opts); len(got) != 3 || got[2].p != "three" {
		t.Fatalf("after rewrite replayed %+v", got)
	}
}

func TestPreallocatedCorruptionBeforeIntactRecordRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentSize: 4096, Preallocate: true}
	j, _ := openAll(t, dir, opts)
	lsn := appendAll(t, j, "acknowledged-one")[0]
	appendAll(t, j, "acknowledged-two")
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, segName(0)), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff}, int64(lsn)+headerSize+3); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if j, err := Open(dir, opts, nil); err == nil {
		_ = j.Close()
		t.Fatal("corruption before an intact record must refuse to start, not truncate it")
	}
}

func TestDeferredSync(t *testing.T) {
	for _, prealloc := range []bool{false, true} {
		dir := t.TempDir()
		opts := Options{SegmentSize: 256, Preallocate: prealloc, DeferSync: true}
		j, _ := openAll(t, dir, opts)
		var want []string
		for i := range 30 {
			p := fmt.Sprintf("deferred-%03d", i)
			lsn := appendAll(t, j, p)[0]
			want = append(want, p)
			// A record is readable as soon as Append returns, synced or not.
			if b, err := j.ReadAt(lsn); err != nil || string(b) != p {
				t.Fatalf("ReadAt(%d) = %q, %v", lsn, b, err)
			}
			if i%7 == 0 {
				if err := j.Sync(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		_, got := openAll(t, dir, opts)
		if len(got) != len(want) {
			t.Fatalf("prealloc=%v: replayed %d records, want %d", prealloc, len(got), len(want))
		}
		for i := range want {
			if got[i].p != want[i] {
				t.Fatalf("record %d: %q, want %q", i, got[i].p, want[i])
			}
		}
	}
}

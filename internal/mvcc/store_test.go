package mvcc

import (
	"fmt"
	"sync"
	"testing"
)

func mustSet(t *testing.T, tx *Txn, key, value string) {
	t.Helper()
	if err := tx.Set(key, []byte(value)); err != nil {
		t.Fatalf("set: %v", err)
	}
}

func mustGet(t *testing.T, tx *Txn, key string) (string, bool) {
	t.Helper()
	value, found, err := tx.Get(key)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	return string(value), found
}

func TestBasicSetAndGet(t *testing.T) {
	s := New()
	tx := s.Begin()
	mustSet(t, tx, "a", "1")
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	read := s.Begin()
	defer read.Rollback()
	value, found := mustGet(t, read, "a")
	if !found || value != "1" {
		t.Fatalf("got %q found=%v", value, found)
	}
	if s.Len() != 1 {
		t.Fatalf("len = %d", s.Len())
	}
}

func TestReadYourOwnWrites(t *testing.T) {
	s := New()
	tx := s.Begin()
	defer tx.Rollback()
	mustSet(t, tx, "a", "1")
	mustSet(t, tx, "a", "2")
	value, found := mustGet(t, tx, "a")
	if !found || value != "2" {
		t.Fatalf("got %q found=%v", value, found)
	}
	// Deleting your own write hides it from yourself too.
	if err := tx.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if _, found := mustGet(t, tx, "a"); found {
		t.Fatal("deleted key still visible inside the transaction")
	}
}

func TestRollbackDiscardsWrites(t *testing.T) {
	s := New()
	tx := s.Begin()
	mustSet(t, tx, "a", "1")
	tx.Rollback()

	read := s.Begin()
	defer read.Rollback()
	if _, found := mustGet(t, read, "a"); found {
		t.Fatal("rolled back write is visible")
	}
}

func TestDeleteIsAVersionNotARemoval(t *testing.T) {
	s := New()
	write := s.Begin()
	mustSet(t, write, "a", "value")
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}

	beforeDelete := s.Begin()

	del := s.Begin()
	if err := del.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if err := del.Commit(); err != nil {
		t.Fatal(err)
	}

	// The old snapshot still sees the value: that is the point of a tombstone.
	if value, found := mustGet(t, beforeDelete, "a"); !found || value != "value" {
		t.Fatalf("old snapshot lost the value: %q found=%v", value, found)
	}
	beforeDelete.Rollback()

	after := s.Begin()
	defer after.Rollback()
	if _, found := mustGet(t, after, "a"); found {
		t.Fatal("new snapshot still sees a deleted key")
	}
	if s.Len() != 0 {
		t.Fatalf("len = %d, want 0", s.Len())
	}
}

func TestScanUsesTheSnapshotAndOwnWrites(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "user:1", "alice")
	mustSet(t, seed, "user:2", "bob")
	mustSet(t, seed, "other:1", "x")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	tx := s.Begin()
	defer tx.Rollback()
	items, err := tx.Scan("user:")
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("scan returned %d items", len(items))
	}
	if items[0].Key != "user:1" || items[1].Key != "user:2" {
		t.Fatalf("scan not ordered: %+v", items)
	}

	// Own writes are visible, own deletes are not.
	mustSet(t, tx, "user:3", "carol")
	if err := tx.Delete("user:2"); err != nil {
		t.Fatal(err)
	}
	items, err = tx.Scan("user:")
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0].Key != "user:1" || items[1].Key != "user:3" {
		t.Fatalf("scan after writes: %+v", items)
	}
}

func TestCommitIsAtomicAcrossKeys(t *testing.T) {
	s := New()
	tx := s.Begin()
	mustSet(t, tx, "a", "1")
	mustSet(t, tx, "b", "2")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	read := s.Begin()
	defer read.Rollback()
	if _, found := mustGet(t, read, "a"); !found {
		t.Fatal("a missing")
	}
	if _, found := mustGet(t, read, "b"); !found {
		t.Fatal("b missing")
	}
	if read.Snapshot() != tx.CommitTS() {
		t.Fatalf("snapshot %d does not include commit %d", read.Snapshot(), tx.CommitTS())
	}
}

func TestUpdateIsAtomic(t *testing.T) {
	s := New()
	if err := s.Update("count", func(old []byte, found bool) []byte {
		return []byte("0")
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := s.Update("count", func(old []byte, found bool) []byte {
			var n int
			fmt.Sscanf(string(old), "%d", &n)
			return []byte(fmt.Sprintf("%d", n+1))
		}); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
	}
	tx := s.Begin()
	defer tx.Rollback()
	if value, _ := mustGet(t, tx, "count"); value != "10" {
		t.Fatalf("count = %q, want 10", value)
	}
}

func TestConcurrentIncrementsNeverLoseOne(t *testing.T) {
	// The classic lost-update test: 50 goroutines each add one, retrying on
	// conflict. Without conflict detection the final value is less than 50.
	s := New()
	tx := s.Begin()
	mustSet(t, tx, "count", "0")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var wg sync.WaitGroup
	conflicts := make(chan int, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			attempts := 0
			for {
				attempts++
				err := s.Update("count", func(old []byte, found bool) []byte {
					var n int
					fmt.Sscanf(string(old), "%d", &n)
					return []byte(fmt.Sprintf("%d", n+1))
				})
				if err == nil {
					conflicts <- attempts - 1
					return
				}
				if attempts > 1000 {
					t.Errorf("gave up after %d attempts: %v", attempts, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(conflicts)

	totalConflicts := 0
	for c := range conflicts {
		totalConflicts += c
	}

	tx = s.Begin()
	defer tx.Rollback()
	value, _ := mustGet(t, tx, "count")
	if value != fmt.Sprintf("%d", workers) {
		t.Fatalf("count = %q, want %d", value, workers)
	}
	t.Logf("%d increments, %d conflicts retried", workers, totalConflicts)
}

func TestGCRemovesUnreachableVersions(t *testing.T) {
	s := New()
	for i := 0; i < 20; i++ {
		tx := s.Begin()
		mustSet(t, tx, "key", fmt.Sprintf("value-%d", i))
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if s.Versions() != 20 {
		t.Fatalf("versions = %d, want 20", s.Versions())
	}

	removed := s.GC()
	if removed != 19 {
		t.Fatalf("GC removed %d versions, want 19", removed)
	}
	if s.Versions() != 1 {
		t.Fatalf("versions after GC = %d, want 1", s.Versions())
	}

	tx := s.Begin()
	defer tx.Rollback()
	if value, _ := mustGet(t, tx, "key"); value != "value-19" {
		t.Fatalf("value after GC = %q", value)
	}
}

func TestGCKeepsVersionsAnOpenSnapshotNeeds(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "key", "old")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	// A long-running reader pins the old version.
	reader := s.Begin()
	defer reader.Rollback()

	writer := s.Begin()
	mustSet(t, writer, "key", "new")
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}

	s.GC()

	if value, _ := mustGet(t, reader, "key"); value != "old" {
		t.Fatalf("GC broke an open snapshot: got %q, want old", value)
	}
	fresh := s.Begin()
	defer fresh.Rollback()
	if value, _ := mustGet(t, fresh, "key"); value != "new" {
		t.Fatalf("fresh snapshot got %q, want new", value)
	}
}

func TestFinishedTransactionRefusesWork(t *testing.T) {
	s := New()
	tx := s.Begin()
	tx.Rollback()
	if err := tx.Set("a", []byte("1")); err == nil {
		t.Fatal("set after rollback succeeded")
	}
	if _, _, err := tx.Get("a"); err == nil {
		t.Fatal("get after rollback succeeded")
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("commit after rollback succeeded")
	}
}

func TestValueIsCopied(t *testing.T) {
	s := New()
	buf := []byte("first")
	tx := s.Begin()
	if err := tx.Set("a", buf); err != nil {
		t.Fatal(err)
	}
	buf[0] = 'X' // mutating the caller's buffer must not change the stored value
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	read := s.Begin()
	defer read.Rollback()
	value, _, err := read.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	if string(value) != "first" {
		t.Fatalf("stored value = %q, want first", value)
	}
	value[0] = 'Y' // mutating the returned buffer must not change the store either
	again, _, err := read.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	if string(again) != "first" {
		t.Fatalf("store changed through a returned buffer: %q", again)
	}
}

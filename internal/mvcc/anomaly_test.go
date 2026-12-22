package mvcc

import (
	"errors"
	"testing"
)

// These tests are the reason the package exists. Each one is a named isolation
// anomaly from the literature, reproduced with two interleaved transactions, and
// asserted to be impossible (or possible, where that is the honest answer).

// TestDirtyReadIsImpossible: a transaction must never see another
// transaction's uncommitted write.
func TestDirtyReadIsImpossible(t *testing.T) {
	s := New()

	writer := s.Begin()
	mustSet(t, writer, "balance", "1000") // not committed yet

	reader := s.Begin()
	defer reader.Rollback()

	if value, found := mustGet(t, reader, "balance"); found {
		t.Fatalf("dirty read: saw uncommitted value %q", value)
	}

	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	// The same reader still does not see it: its snapshot predates the commit.
	if value, found := mustGet(t, reader, "balance"); found {
		t.Fatalf("snapshot read a later commit: %q", value)
	}
}

// TestNonRepeatableReadIsImpossible: reading the same key twice in one
// transaction must give the same answer, even if someone commits in between.
func TestNonRepeatableReadIsImpossible(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "counter", "1")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	reader := s.Begin()
	defer reader.Rollback()
	first, _ := mustGet(t, reader, "counter")

	writer := s.Begin()
	mustSet(t, writer, "counter", "2")
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}

	second, _ := mustGet(t, reader, "counter")
	if first != second {
		t.Fatalf("non-repeatable read: %q then %q", first, second)
	}

	fresh := s.Begin()
	defer fresh.Rollback()
	if value, _ := mustGet(t, fresh, "counter"); value != "2" {
		t.Fatalf("new transaction should see 2, got %q", value)
	}
}

// TestPhantomReadIsImpossible: a scan repeated in one transaction must return
// the same rows, even if someone inserts a matching row in between.
func TestPhantomReadIsImpossible(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "item:1", "a")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	reader := s.Begin()
	defer reader.Rollback()
	before, err := reader.Scan("item:")
	if err != nil {
		t.Fatal(err)
	}

	writer := s.Begin()
	mustSet(t, writer, "item:2", "b")
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}

	after, err := reader.Scan("item:")
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) {
		t.Fatalf("phantom read: %d rows before, %d after", len(before), len(after))
	}
}

// TestLostUpdateIsPrevented: two transactions read the same value and write it
// back; one must fail rather than silently overwrite the other.
func TestLostUpdateIsPrevented(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "count", "1")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	first := s.Begin()
	second := s.Begin()

	// Both read 1 and decide the new value is 2.
	if value, _ := mustGet(t, first, "count"); value != "1" {
		t.Fatalf("first read %q", value)
	}
	if value, _ := mustGet(t, second, "count"); value != "1" {
		t.Fatalf("second read %q", value)
	}
	mustSet(t, first, "count", "2")
	mustSet(t, second, "count", "2")

	if err := first.Commit(); err != nil {
		t.Fatalf("first commit: %v", err)
	}

	err := second.Commit()
	if err == nil {
		t.Fatal("second commit succeeded: the update was lost")
	}
	var conflict *Conflict
	if !errors.As(err, &conflict) || conflict.Key != "count" {
		t.Fatalf("wrong error: %v", err)
	}
	second.Rollback()

	// The committed value is the first writer's, and nothing was half-applied.
	check := s.Begin()
	defer check.Rollback()
	if value, _ := mustGet(t, check, "count"); value != "2" {
		t.Fatalf("count = %q, want 2", value)
	}
}

// TestWriteSkewUnderSnapshotIsolation documents a real limitation honestly:
// snapshot isolation does NOT prevent write skew, because the two transactions
// write different keys.
//
// The classic example: two doctors on call, and at least one must stay on. Each
// transaction reads both, sees the other is on call, and takes itself off. Both
// write a different row, so there is no write-write conflict, and the invariant
// is broken.
func TestWriteSkewUnderSnapshotIsolation(t *testing.T) {
	s := New()
	seed := s.Begin()
	mustSet(t, seed, "doctor:alice", "on-call")
	mustSet(t, seed, "doctor:bob", "on-call")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	alice := s.Begin()
	bob := s.Begin()

	// Both check that the other is on call.
	if value, _ := mustGet(t, alice, "doctor:bob"); value != "on-call" {
		t.Fatalf("alice saw bob as %q", value)
	}
	if value, _ := mustGet(t, bob, "doctor:alice"); value != "on-call" {
		t.Fatalf("bob saw alice as %q", value)
	}

	mustSet(t, alice, "doctor:alice", "off")
	mustSet(t, bob, "doctor:bob", "off")

	if err := alice.Commit(); err != nil {
		t.Fatalf("alice commit: %v", err)
	}
	if err := bob.Commit(); err != nil {
		t.Fatalf("bob commit: %v", err)
	}

	// Both succeeded, and the invariant is now violated. This is expected under
	// snapshot isolation; the next test shows the mode that prevents it.
	check := s.Begin()
	defer check.Rollback()
	onCall := 0
	for _, key := range []string{"doctor:alice", "doctor:bob"} {
		if value, _ := mustGet(t, check, key); value == "on-call" {
			onCall++
		}
	}
	if onCall != 0 {
		t.Fatalf("expected the invariant to be violated, %d on call", onCall)
	}
}

// TestWriteSkewIsPreventedInSerializableMode: the same interleaving, with
// read-set validation, must abort one of the two transactions.
func TestWriteSkewIsPreventedInSerializableMode(t *testing.T) {
	s := New()
	s.Serializable = true

	seed := s.Begin()
	mustSet(t, seed, "doctor:alice", "on-call")
	mustSet(t, seed, "doctor:bob", "on-call")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	alice := s.Begin()
	bob := s.Begin()

	if _, _, err := alice.Get("doctor:bob"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := bob.Get("doctor:alice"); err != nil {
		t.Fatal(err)
	}
	mustSet(t, alice, "doctor:alice", "off")
	mustSet(t, bob, "doctor:bob", "off")

	if err := alice.Commit(); err != nil {
		t.Fatalf("alice commit: %v", err)
	}
	err := bob.Commit()
	if err == nil {
		t.Fatal("write skew was allowed in serializable mode")
	}
	var conflict *Conflict
	if !errors.As(err, &conflict) {
		t.Fatalf("wrong error type: %v", err)
	}
	t.Logf("serializable mode aborted the second transaction: %v", err)
}

// TestReadOnlyTransactionNeverConflicts: a transaction that only reads has
// nothing to conflict over, even in serializable mode when data it read changed
// after its snapshot.
func TestReadOnlyTransactionNeverConflicts(t *testing.T) {
	s := New()
	s.Serializable = true

	seed := s.Begin()
	mustSet(t, seed, "a", "1")
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	reader := s.Begin()
	if _, _, err := reader.Get("a"); err != nil {
		t.Fatal(err)
	}

	writer := s.Begin()
	mustSet(t, writer, "a", "2")
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := reader.Commit(); err != nil {
		t.Fatalf("read-only transaction conflicted: %v", err)
	}
}

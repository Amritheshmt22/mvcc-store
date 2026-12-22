# mvcc-store

A transactional key/value store with multi-version concurrency control, written
from scratch in Go. Readers never block writers, writers never block readers, and
every isolation anomaly from the textbook is either prevented or shown to be
possible, in a test with its name on it. 19 tests, standard library only.

The point of MVCC is one sentence: keep every version of a value instead of
overwriting it, so a reader can hold a timestamp and see the world as it was,
while writers keep appending. Everything else - conflict detection, garbage
collection, serializable mode - exists because that sentence is not the whole
story.

## The anomalies, as real output

```
$ ./mvccdemo
MVCC store: isolation scenarios
===============================

1. A transaction cannot read uncommitted writes
   writer sets balance=1000 (not committed)
   reader sees the key: false
   after the writer commits, the same reader still sees: "" (its snapshot is older)

2. Repeating a read inside one transaction gives the same answer
   reader sees "1", someone commits 2, reader sees "1"
   a new transaction sees "2"

3. Two transactions writing the same key: one loses, and is told
   both read "1" and both write 2
   first commits: <nil>
   second commits: conflict on count: written by another transaction after this one began
   -> a conflict on "count", so no update is silently lost

4. Write skew: two doctors on call, at least one must stay
   snapshot isolation   alice=committed bob=committed on-call=0
   serializable         alice=committed bob=conflict on-call=1
```

Step 4 is the whole argument for serializable mode. Two doctors each check that
the other is on call, then take themselves off. Under snapshot isolation both
commit, because they wrote different keys and nothing they *wrote* conflicted.
The invariant is broken: nobody is on call. Serializable mode also validates what
each transaction *read*, so the second one is refused and the invariant holds.

## Benchmark

```
$ ./mvccdemo -bench -workers 8 -seconds 2
benchmark: 8 workers, 2s, read-modify-write on one hot key
  snapshot isolation   commits=1355572 conflicts=15348  abort-rate=1.1%  final-count=1355572
  serializable         commits=1355571 conflicts=14764  abort-rate=1.1%  final-count=1355571
```

678,000 committed transactions per second on one contended key, with a 1.1%
abort rate - and the final count equals the number of successful commits exactly.
That equality is the proof: no increment was lost, and none was applied twice.

## What it does

- **Snapshot isolation**: every transaction reads a consistent snapshot taken when
  it began; later commits are invisible to it.
- **Read-your-writes**: a transaction sees its own buffered writes and deletions
  before it commits.
- **First-committer-wins conflict detection**: if another transaction committed a
  write to a key you also wrote, your commit fails with a `*Conflict` naming the
  key, and nothing is applied.
- **Optional serializable mode**: additionally validates the read set, which
  prevents write skew at the cost of some false aborts.
- **Range scans with a prefix**, evaluated at the snapshot and overlaid with the
  transaction's own writes.
- **Tombstones**: a delete is a version, so older snapshots still see the value
  that was there.
- **Garbage collection** that drops versions no open transaction can still read.

## How it works

### Versions and timestamps

```
key "count" -> [ {value:"1", ts:2}, {value:"2", ts:5}, {value:"3", ts:9} ]
```

A transaction records `snapshot = nextTS` when it begins. A read of a key walks
the versions newest-first and returns the first one with `ts <= snapshot`. That
is the entire read path: no locks, no waiting, no coordination with writers.

### Commit is a check, then an append

```
commit(txn):
  for each key the transaction wrote:
      if the newest committed version is newer than my snapshot -> conflict
  if serializable:
      for each key the transaction read:
          if the newest committed version is newer than my snapshot -> conflict
  ts = ++nextTS
  append a version at ts for each written key
```

The check happens before anything is appended, so a failed commit applies
nothing: there is no state where half a transaction is visible.

### Why first-committer-wins prevents lost updates

Two transactions read `count = 1` and both write `2`. The first to commit takes
timestamp 5. The second checks its written key, finds a version at 5 which is
newer than its snapshot, and aborts. Without that check the second write would
silently overwrite the first, which is the lost update every naive store has.

### Why serializable mode prevents write skew

Write skew has no write-write conflict at all: the two transactions write
disjoint keys. What they have in common is what they *read*. Validating the read
set catches it - "did anything I looked at change since my snapshot?" - and the
cost is false aborts, because a transaction can be refused even when its writes
would not have conflicted. That tradeoff is the reason most databases default to
snapshot isolation and offer serializable as an option.

### Garbage collection pins by transaction, not by timestamp

A version can be dropped once no open transaction can see it, so the cutoff is
the oldest snapshot still in use. That "still in use" bookkeeping is where the
first version of this code had a real bug: it keyed open transactions by their
snapshot timestamp, so two transactions that began at the same timestamp shared a
key, and the first one to finish unpinned the other's versions. `TestGCKeeps
VersionsAnOpenSnapshotNeeds` caught it. Keying by transaction id fixed it, and the
comment in `store.go` records why.

## Key files

| File | What is inside |
| --- | --- |
| `internal/mvcc/store.go` | Versions, snapshots, commit validation, prefix scan, GC. |
| `internal/mvcc/txn.go` | The transaction: buffered writes, read-your-writes, commit and rollback. |
| `internal/mvcc/store_test.go` | 12 tests: basics, deletes as versions, scans, atomicity, 50-goroutine lost-update test, GC. |
| `internal/mvcc/anomaly_test.go` | 7 tests: dirty read, non-repeatable read, phantom, lost update, write skew in both modes. |
| `cmd/mvccdemo/main.go` | The scenarios and the benchmark above. |

## How to run

Needs Go 1.22 or newer. No dependencies.

```bash
go test ./...
go test -race ./...
go build -o mvccdemo ./cmd/mvccdemo
./mvccdemo
./mvccdemo -bench -workers 8 -seconds 2
```

As a library:

```go
store := mvcc.New()

tx := store.Begin()
tx.Set("user:1", []byte("alice"))
err := tx.Commit()          // *mvcc.Conflict if someone got there first

// Retry loop, which is what every caller of a serializable store needs.
for {
    err := store.Update("count", func(old []byte, found bool) []byte {
        n := 0
        fmt.Sscanf(string(old), "%d", &n)
        return []byte(fmt.Sprint(n + 1))
    })
    if err == nil {
        break
    }
}
```

## What I learned

- **MVCC turns a locking problem into a timestamp comparison.** Reads take no
  locks at all, so a long report cannot block a writer and a writer cannot block
  a report. That is the entire appeal, and it comes from keeping old versions
  rather than from anything clever in the read path.
- **First-committer-wins is the minimum for correctness.** Without a
  write-write check, two read-modify-write transactions silently lose one
  update. The 50-goroutine test and the benchmark's exact final count are what
  prove the check works.
- **Snapshot isolation is not serializable, and the gap has a name.** Write skew
  is not a corner case: two rows, two transactions, one invariant, no conflict.
  The demo prints both outcomes side by side, and the serializable version
  refuses the second commit.
- **Read-set validation has a false-abort cost.** It refuses transactions that
  would have been fine, which is why the mode is optional here and why the
  README says so instead of pretending it is free.
- **Read-only transactions must never conflict.** My first version validated
  them too, which aborted long reports for no reason. A transaction that writes
  nothing cannot cause an anomaly.
- **Pinning garbage collection by timestamp is a bug waiting to happen.** Two
  transactions with the same snapshot are not the same transaction, and a map
  keyed by timestamp cannot tell them apart. The GC test caught it, and it is
  the kind of bug that only appears under concurrency with a long-running reader.

## Limits and next steps

- In memory only. There is no durability; the write-ahead log project in this
  same series is what this would sit on top of.
- Values are copied on every read and write, which is correct and not free.
- No range deletes, no iterators with cursors, no secondary indexes.
- Serializable mode is read-set validation, not full SSI: it can abort
  transactions that would have been safe, and it does not detect every
  serialization anomaly (predicate reads outside a scan prefix are not tracked).
- No transaction timeouts, no deadlock detection (there are no locks to
  deadlock, but a stuck transaction pins versions forever).
- GC is a full scan, called by hand; a real store tracks the oldest reader
  incrementally.
- Next steps: a WAL for durability, incremental GC with an epoch counter,
  predicate/range read tracking for real serializability, and a cursor API.

## AI assistance

Built with an AI pair programmer (Instinct) writing code, tests, the demo and this
README alongside me. The design decisions (snapshot timestamps, first-committer-
wins, read-set validation, tombstone deletes, pinning GC by transaction id), the
two bugs above, and running the scenarios and the benchmark were done in the same
session. Treat it as AI-assisted work, not purely hand-written code.

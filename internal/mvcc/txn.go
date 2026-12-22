package mvcc

import "fmt"

// pendingWrite is a buffered write. Nothing is visible to anyone else until the
// transaction commits, which is what makes a dirty read impossible by
// construction rather than by a check.
type pendingWrite struct {
	value   []byte
	deleted bool
}

// Txn is a transaction. It reads from the snapshot it was created with, sees
// its own buffered writes, and applies them atomically on commit.
type Txn struct {
	store    *Store
	id       uint64
	snapshot uint64
	commitTS uint64

	writes map[string]*pendingWrite
	reads  map[string]struct{}
	done   bool
}

// ID is the transaction id, for logging.
func (t *Txn) ID() uint64 { return t.id }

// Snapshot is the commit timestamp this transaction reads at.
func (t *Txn) Snapshot() uint64 { return t.snapshot }

// CommitTS is the timestamp the transaction committed at, or 0 before commit.
func (t *Txn) CommitTS() uint64 { return t.commitTS }

// Get reads a key. A transaction always sees its own writes, then the snapshot.
func (t *Txn) Get(key string) ([]byte, bool, error) {
	if t.done {
		return nil, false, fmt.Errorf("transaction %d is already finished", t.id)
	}
	if w, ok := t.writes[key]; ok {
		if w.deleted {
			return nil, false, nil
		}
		out := make([]byte, len(w.value))
		copy(out, w.value)
		return out, true, nil
	}

	t.store.mu.RLock()
	defer t.store.mu.RUnlock()
	value, found := t.store.get(key, t.snapshot)
	t.reads[key] = struct{}{}
	return value, found, nil
}

// Set buffers a write. The value is copied, so the caller can reuse its buffer.
func (t *Txn) Set(key string, value []byte) error {
	if t.done {
		return fmt.Errorf("transaction %d is already finished", t.id)
	}
	copied := make([]byte, len(value))
	copy(copied, value)
	t.writes[key] = &pendingWrite{value: copied}
	return nil
}

// Delete buffers a deletion, which is stored as a tombstone version so older
// snapshots still see the value that was there.
func (t *Txn) Delete(key string) error {
	if t.done {
		return fmt.Errorf("transaction %d is already finished", t.id)
	}
	t.writes[key] = &pendingWrite{deleted: true}
	return nil
}

// Scan reads every key with a prefix at the transaction's snapshot, with its
// own buffered writes applied on top.
func (t *Txn) Scan(prefix string) ([]KV, error) {
	if t.done {
		return nil, fmt.Errorf("transaction %d is already finished", t.id)
	}

	t.store.mu.RLock()
	base := t.store.scan(prefix, t.snapshot)
	t.store.mu.RUnlock()

	// Overlay this transaction's own writes: it must see them, and it must not
	// see a version it has already deleted.
	out := make([]KV, 0, len(base))
	for _, kv := range base {
		if _, written := t.writes[kv.Key]; written {
			continue
		}
		out = append(out, kv)
		t.reads[kv.Key] = struct{}{}
	}
	for key, w := range t.writes {
		if w.deleted || !hasPrefix(key, prefix) {
			continue
		}
		value := make([]byte, len(w.value))
		copy(value, w.value)
		out = append(out, KV{Key: key, Value: value})
	}
	sortKV(out)
	return out, nil
}

// Commit applies the writes. It returns a *Conflict when another transaction
// committed first, in which case nothing was written and the transaction must
// be retried by the caller.
func (t *Txn) Commit() error {
	if t.done {
		return fmt.Errorf("transaction %d is already finished", t.id)
	}
	t.done = true
	if len(t.writes) == 0 {
		// A read-only transaction always commits. It cannot cause an anomaly,
		// because it changes nothing - and validating its read set would abort
		// perfectly good reports just because the data moved on while they ran.
		// It still releases its snapshot so the garbage collector can move.
		t.store.mu.Lock()
		delete(t.store.active, t.id)
		t.store.mu.Unlock()
		return nil
	}
	return t.store.commit(t)
}

// Rollback discards the buffered writes.
func (t *Txn) Rollback() {
	if t.done {
		return
	}
	t.done = true
	t.writes = nil
	t.store.mu.Lock()
	delete(t.store.active, t.id)
	t.store.mu.Unlock()
}

// Update is the read-modify-write helper, which is the case a store without
// conflict detection gets wrong: two transactions both read 1, both write 2,
// and one increment is lost.
func (s *Store) Update(key string, fn func(old []byte, found bool) []byte) error {
	t := s.Begin()
	defer t.Rollback()

	old, found, err := t.Get(key)
	if err != nil {
		return err
	}
	if err := t.Set(key, fn(old, found)); err != nil {
		return err
	}
	return t.Commit()
}

func hasPrefix(key, prefix string) bool {
	return len(key) >= len(prefix) && key[:len(prefix)] == prefix
}

func sortKV(kvs []KV) {
	for i := 1; i < len(kvs); i++ {
		for j := i; j > 0 && kvs[j].Key < kvs[j-1].Key; j-- {
			kvs[j], kvs[j-1] = kvs[j-1], kvs[j]
		}
	}
}

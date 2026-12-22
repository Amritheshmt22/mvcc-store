// Package mvcc is a key/value store with multi-version concurrency control:
// every write creates a new version instead of overwriting, and every
// transaction reads a consistent snapshot of the versions that existed when it
// started.
//
// The reason to keep old versions is that readers then never block writers and
// writers never block readers. A reader holds a timestamp, not a lock; a writer
// appends a version with a newer timestamp. The cost is space, which is why
// there is a garbage collector for versions nobody can still see.
package mvcc

import (
	"sort"
	"strings"
	"sync"
)

// version is one value of a key at one commit timestamp.
type version struct {
	value   []byte
	ts      uint64 // commit timestamp; visible to snapshots >= ts
	deleted bool
}

// Store holds every key and its versions.
type Store struct {
	mu sync.RWMutex

	data   map[string][]version
	nextTS uint64
	nextID uint64

	// active maps each open transaction's id to the snapshot it reads at, so the
	// garbage collector knows the oldest snapshot still in use.
	//
	// Keying this by snapshot timestamp instead of by transaction id is a real
	// bug: two transactions that begin at the same timestamp share a key, and
	// the first one to finish unpins the other's versions. Keying by id makes
	// the pin per transaction, which is what it means.
	active map[uint64]uint64

	// Serializable adds read-set validation on commit. Snapshot isolation
	// prevents lost updates and dirty reads but still allows write skew;
	// this check catches that class at the cost of some false aborts.
	Serializable bool
}

// New creates an empty store.
func New() *Store {
	return &Store{
		data:   make(map[string][]version),
		nextTS: 1, // 0 means "before anything was committed"
		nextID: 1,
		active: make(map[uint64]uint64),
	}
}

// Begin starts a transaction whose snapshot is the store as it is right now.
func (s *Store) Begin() *Txn {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := s.nextID
	s.nextID++
	snapshot := s.nextTS
	s.active[id] = snapshot

	return &Txn{
		store:    s,
		id:       id,
		snapshot: snapshot,
		writes:   make(map[string]*pendingWrite),
		reads:    make(map[string]struct{}),
	}
}

// latestVersion returns the newest version of a key, or nil.
func (s *Store) latestVersion(key string) *version {
	versions := s.data[key]
	if len(versions) == 0 {
		return nil
	}
	return &versions[len(versions)-1]
}

// versionAt returns the version visible to a snapshot, or nil if the key did
// not exist then (or existed and was deleted).
func (s *Store) versionAt(key string, snapshot uint64) *version {
	versions := s.data[key]
	// Newest first: the first version at or below the snapshot is the one the
	// snapshot sees.
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].ts <= snapshot {
			if versions[i].deleted {
				return nil
			}
			return &versions[i]
		}
	}
	return nil
}

// get reads a key at a snapshot. The caller holds the lock.
func (s *Store) get(key string, snapshot uint64) ([]byte, bool) {
	v := s.versionAt(key, snapshot)
	if v == nil {
		return nil, false
	}
	out := make([]byte, len(v.value))
	copy(out, v.value)
	return out, true
}

// scan reads every key with a prefix at a snapshot, in key order.
func (s *Store) scan(prefix string, snapshot uint64) []KV {
	out := make([]KV, 0, 16)
	for key := range s.data {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if v := s.versionAt(key, snapshot); v != nil {
			value := make([]byte, len(v.value))
			copy(value, v.value)
			out = append(out, KV{Key: key, Value: value})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// KV is one key/value pair from a scan.
type KV struct {
	Key   string
	Value []byte
}

// commit applies a transaction's buffered writes, or returns a Conflict.
//
// The check is "first committer wins": if any key the transaction wrote has a
// newer committed version than the transaction's snapshot, someone else got
// there first and this transaction aborts. That is what makes lost updates
// impossible without locking the key for the whole transaction.
func (s *Store) commit(t *Txn) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	defer delete(s.active, t.id)

	// Write-write conflicts: did anyone commit a write to our keys after our
	// snapshot? Checking the whole set before applying anything keeps the
	// commit atomic.
	for key := range t.writes {
		if latest := s.latestVersion(key); latest != nil && latest.ts > t.snapshot {
			return &Conflict{Key: key, Reason: "written by another transaction after this one began"}
		}
	}

	// Read-set validation for serializable mode: did anything we read change?
	// This is what catches write skew, where two transactions read overlapping
	// data and write disjoint keys.
	if s.Serializable {
		for key := range t.reads {
			if latest := s.latestVersion(key); latest != nil && latest.ts > t.snapshot {
				return &Conflict{Key: key, Reason: "read by this transaction and changed by another"}
			}
		}
	}

	s.nextTS++
	ts := s.nextTS
	keys := make([]string, 0, len(t.writes))
	for key := range t.writes {
		keys = append(keys, key)
	}
	sort.Strings(keys) // deterministic order makes the commit reproducible
	for _, key := range keys {
		w := t.writes[key]
		value := make([]byte, len(w.value))
		copy(value, w.value)
		s.data[key] = append(s.data[key], version{value: value, ts: ts, deleted: w.deleted})
	}
	t.commitTS = ts
	return nil
}

// Conflict says which key stopped a transaction from committing.
type Conflict struct {
	Key    string
	Reason string
}

func (c *Conflict) Error() string {
	return "conflict on " + c.Key + ": " + c.Reason
}

// Len counts the live keys, which is the number of keys whose newest version is
// not a tombstone.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, versions := range s.data {
		if len(versions) > 0 && !versions[len(versions)-1].deleted {
			count++
		}
	}
	return count
}

// Versions reports how many versions are stored, which is the number the
// garbage collector exists to keep down.
func (s *Store) Versions() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, versions := range s.data {
		total += len(versions)
	}
	return total
}

// GC drops versions that no open transaction can see.
//
// A version older than the oldest active snapshot can still be needed by that
// snapshot, so the cutoff is the minimum active snapshot. The newest version at
// or below the cutoff is kept even if it is older than the cutoff, because it
// is what a reader at that snapshot would find.
func (s *Store) GC() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := s.nextTS
	for _, snapshot := range s.active {
		if snapshot < cutoff {
			cutoff = snapshot
		}
	}

	removed := 0
	for key, versions := range s.data {
		keep := make([]version, 0, len(versions))
		var newestBelow *version
		for i := range versions {
			if versions[i].ts <= cutoff {
				newestBelow = &versions[i]
			}
		}
		for i := range versions {
			v := versions[i]
			if v.ts > cutoff {
				keep = append(keep, v)
				continue
			}
			if newestBelow != nil && v.ts == newestBelow.ts {
				keep = append(keep, v)
				continue
			}
			removed++
		}
		if len(keep) == 0 {
			delete(s.data, key)
			continue
		}
		s.data[key] = keep
	}
	return removed
}

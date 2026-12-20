package storage

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestAnEmptyKeyCanBeEvictedToMakeRoom(t *testing.T) {
	store := NewStore()
	if err := store.Set(nil, "", []byte("v"), 0); err != nil {
		t.Fatal(err)
	}
	store.ConfigureMaxMemory(nil, 64, 1)
	var evicted evictedKeys
	if err := store.Set(&evicted, "k", []byte("v"), 0); err != nil {
		t.Fatal(err)
	}
	if len(evicted) != 1 || evicted[0] != "" {
		t.Fatalf("evicted %q, want only the empty key", evicted)
	}
	if used := store.UsedMemory(); used > store.MaxMemory() {
		t.Fatalf("used %d bytes after eviction", used)
	}
}

// TestStoreMaxMemoryEvictsLeastRecentlyUsedKeysToMakeRoom pins the behaviour of a
// write that does not fit: the least recently used keys go, oldest first, until
// it does, and the store ends within its limit. The sample is larger than the
// keyspace, so the choice of victim is deterministic.
func TestStoreMaxMemoryEvictsLeastRecentlyUsedKeysToMakeRoom(t *testing.T) {
	store, clock := newStoreWithManualClock()
	payload := []byte(strings.Repeat("x", 64))
	keys := make([]string, 20)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%02d", i)
		if err := store.Set(nil, keys[i], payload, 0); err != nil {
			t.Fatalf("Set(%s) error = %v", keys[i], err)
		}
		clock.advance(time.Millisecond) // key-00 is the stalest
	}
	store.ConfigureMaxMemory(nil, 1<<40, 1000)
	limit := store.UsedMemory()
	store.ConfigureMaxMemory(nil, limit, 1000)

	var evicted evictedKeys
	err := store.Set(&evicted, "a-new-key", payload, 0)
	if err != nil {
		t.Fatalf("Set() at the limit error = %v, want it to evict and succeed", err)
	}
	if len(evicted) == 0 {
		t.Fatal("Set() at the limit evicted nothing")
	}
	for i, key := range evicted {
		if key != keys[i] {
			t.Fatalf("evicted[%d] = %q, want %q: victims must go least recently used first (evicted %v)", i, key, keys[i], evicted)
		}
	}
	if used := store.UsedMemory(); used > limit {
		t.Fatalf("UsedMemory() = %d after eviction, want at most the limit %d", used, limit)
	}
	if _, ok, _ := store.Get("a-new-key"); !ok {
		t.Fatal("the new key is missing after the write that evicted to make room for it")
	}
	for _, key := range evicted {
		if _, ok, _ := store.Get(key); ok {
			t.Fatalf("evicted key %q is still readable", key)
		}
	}
	for _, key := range keys[len(evicted):] {
		if _, ok, _ := store.Get(key); !ok {
			t.Fatalf("key %q was evicted although the write did not need its memory", key)
		}
	}
}

// TestStoreMaxMemoryRefusesAnImpossibleWriteWithoutEvicting pins that a write
// whose own key cannot fit is refused up front: nothing is evicted in a doomed
// attempt to make room, and the key keeps its old value.
func TestStoreMaxMemoryRefusesAnImpossibleWriteWithoutEvicting(t *testing.T) {
	store := NewStore()
	if err := store.Set(nil, "target", []byte("small"), 0); err != nil {
		t.Fatalf("Set(target) error = %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := store.Set(nil, fmt.Sprintf("bystander-%d", i), []byte("v"), 0); err != nil {
			t.Fatalf("Set(bystander) error = %v", err)
		}
	}
	store.ConfigureMaxMemory(nil, 1<<40, 1000)
	store.ConfigureMaxMemory(nil, store.UsedMemory(), 1000)
	before := store.Len()

	var evicted evictedKeys
	err := store.Set(&evicted, "target", []byte(strings.Repeat("y", 1<<16)), 0)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("Set() error = %v, want ErrMemoryLimitExceeded", err)
	}
	if len(evicted) != 0 {
		t.Fatalf("a refused write reported evictions %v", evicted)
	}
	if store.Len() != before {
		t.Fatalf("Len() = %d after a refused write, want %d: nothing may be evicted for a write that cannot succeed", store.Len(), before)
	}
	if got, _, _ := store.Get("target"); string(got) != "small" {
		t.Fatalf("Get(target) = %q, want the old value kept", got)
	}
}

// TestStoreAccountedWriteSweepsAKeyOnceItsDeadlinePasses covers a key stored with
// a deadline still in the future. An accounted write sweeps expired keys, but only
// once one can have expired, so the sweep has to happen on the first write after
// the deadline and not before it.
func TestStoreAccountedWriteSweepsAKeyOnceItsDeadlinePasses(t *testing.T) {
	store, clock := newStoreWithManualClock()
	store.ConfigureMaxMemory(nil, 1<<20, 16)
	var swept expiredKeys

	if err := store.Set(nil, "soon", []byte("v"), clock.now()+60); err != nil {
		t.Fatalf("Set(soon) error = %v", err)
	}
	if err := store.Set(nil, "later", []byte("v"), clock.now()+time.Hour.Milliseconds()); err != nil {
		t.Fatalf("Set(later) error = %v", err)
	}

	// Before the deadline: still there, nothing swept.
	if err := store.Set(&swept, "other-1", []byte("v"), 0); err != nil {
		t.Fatalf("Set(other-1) error = %v", err)
	}
	if len(swept) != 0 {
		t.Fatalf("a write before any deadline swept %v", swept)
	}
	if !store.holdsKeyForTest("soon") {
		t.Fatal("the key was swept before its deadline")
	}

	clock.advance(90 * time.Millisecond)
	if err := store.Set(&swept, "other-2", []byte("v"), 0); err != nil {
		t.Fatalf("Set(other-2) error = %v", err)
	}
	if len(swept) != 1 || swept[0] != "soon" {
		t.Fatalf("the first write after the deadline swept %v, want [soon]", swept)
	}
	if !store.holdsKeyForTest("later") {
		t.Fatal("the swept keyspace lost a key whose deadline had not passed")
	}
	if used, want := store.UsedMemory(), recountUsedMemory(store); used != want {
		t.Fatalf("UsedMemory() = %d after the sweep, recount = %d", used, want)
	}
}

// TestAWriteUnderMaxmemoryDoesNotSweepTheKeyItFoundLive covers a growing write
// to a key whose TTL deadline passes while the write runs. Under maxmemory the
// write sweeps expired keys to make room, and that sweep judges expiry by the
// clock reading at which the write found its key live: the key is neither
// reported to the write's Changes as expired nor counted out of used memory.
func TestAWriteUnderMaxmemoryDoesNotSweepTheKeyItFoundLive(t *testing.T) {
	tests := []struct {
		name  string
		write func(store *Store, changes Changes, key string) error
	}{
		{
			name: "INCR that adds a digit",
			write: func(store *Store, changes Changes, key string) error {
				_, err := store.Increment(changes, key)
				return err
			},
		},
		{
			name: "SETBIT past the end",
			write: func(store *Store, changes Changes, key string) error {
				_, err := store.SetBit(changes, key, 15, 1, AllowCreate)
				return err
			},
		},
		{
			name: "SET to a longer value with a TTL",
			write: func(store *Store, changes Changes, key string) error {
				return store.Set(changes, key, []byte("longer"), store.deadlineAfter(time.Hour))
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			store, key, swept := writeAcrossItsKeysDeadline(t, tt.write)

			if len(swept) != 0 {
				t.Errorf("the write reported %v as expired, want nothing: it found %s live", swept, key)
			}
			if used, want := store.UsedMemory(), recountUsedMemory(store); used != want {
				t.Errorf("UsedMemory() = %d after the write, recount = %d", used, want)
			}
		})
	}
}

// writeAcrossItsKeysDeadline stores "9" under a key on the last shard, with a
// TTL deadline an hour out, under maxmemory. It runs write on that key so that
// the write takes its clock reading at or before the key's deadline and makes
// room after it, and returns the store, the key, and the keys the expiration
// write reported as expired.
//
// An accounted write reads the clock and then takes every shard lock in
// ascending order, so while the test holds the last shard's lock the write
// parks there, holding shard 0 and past its clock reading. The store's manual
// clock still reads what the write read, so the test moves the key's deadline
// to that reading, under that same lock, and moves the clock past it before it
// lets the write go on: any reading the write took after its first would find
// the key expired.
func writeAcrossItsKeysDeadline(t *testing.T, write func(store *Store, changes Changes, key string) error) (*Store, string, []string) {
	t.Helper()

	store, clock := newStoreWithManualClock()
	store.ConfigureMaxMemory(nil, 1<<20, 16)
	var swept expiredKeys

	lastIndex := len(store.shards) - 1
	key := ""
	for i := 0; key == ""; i++ {
		if candidate := fmt.Sprintf("k%d", i); store.shardIndex(candidate) == lastIndex {
			key = candidate
		}
	}
	if err := store.Set(nil, key, []byte("9"), store.deadlineAfter(time.Hour)); err != nil {
		t.Fatalf("Set(%s) error = %v", key, err)
	}

	last := &store.shards[lastIndex]
	last.mu.Lock()
	done := make(chan error, 1)
	go func() { done <- write(store, &swept, key) }()
	for store.shards[0].mu.TryLock() {
		store.shards[0].mu.Unlock()
		runtime.Gosched()
	}
	deadline := clock.now()
	last.data[key].ExpiresAt = deadline
	store.noteExpiry(deadline)
	clock.advance(time.Millisecond)
	last.mu.Unlock()

	if err := <-done; err != nil {
		t.Fatalf("the write failed: %v", err)
	}
	return store, key, swept
}

// TestStoreExpiryLowerBound pins how the earliest-deadline bound is kept: unknown
// (zero) until the first recount, exact after one, lowered by an earlier deadline
// and untouched by a later one, and not tracked at all while maxmemory is off.
func TestStoreExpiryLowerBound(t *testing.T) {
	store, _ := newStoreWithManualClock()
	soon := store.deadlineAfter(time.Hour)
	later := soon + 60_000

	if err := store.Set(nil, "off", []byte("v"), soon); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if got := store.nextExpiry.Load(); got != 0 {
		t.Fatalf("nextExpiry = %d with maxmemory off, want it untracked (0)", got)
	}

	store.ConfigureMaxMemory(nil, 1<<20, 16)
	if got := store.nextExpiry.Load(); got != soon {
		t.Fatalf("nextExpiry = %d after enabling maxmemory, want the exact earliest deadline %d", got, soon)
	}
	if err := store.Set(nil, "later", []byte("v"), later); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if got := store.nextExpiry.Load(); got != soon {
		t.Fatalf("nextExpiry = %d after storing a later deadline, want it unchanged at %d", got, soon)
	}
	earlier := soon - 1000
	if err := store.Set(nil, "earlier", []byte("v"), earlier); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if got := store.nextExpiry.Load(); got != earlier {
		t.Fatalf("nextExpiry = %d after storing an earlier deadline, want %d", got, earlier)
	}

	store.ConfigureMaxMemory(nil, 0, 16)
	store.ConfigureMaxMemory(nil, 1<<20, 16)
	store.Delete(nil, "earlier")
	store.Delete(nil, "off")
	store.ConfigureMaxMemory(nil, 1<<20, 16)
	if got := store.nextExpiry.Load(); got != later {
		t.Fatalf("nextExpiry = %d after a recount without the earlier keys, want %d", got, later)
	}
}

// TestAccountedInsertsDoNotScanTheKeyspace guards the cost of a write under
// maxmemory. Each growing write used to measure every key, about 7 ms at 100,000
// keys, so 300 inserts took about two seconds; they now cost microseconds
// whatever the keyspace holds.
func TestAccountedInsertsDoNotScanTheKeyspace(t *testing.T) {
	store := NewStore()
	value := []byte("value-of-about-thirty-two-bytes!")
	for i := 0; i < 100_000; i++ {
		if err := store.Set(nil, fmt.Sprintf("seed-%d", i), value, 0); err != nil {
			t.Fatalf("Set() error = %v", err)
		}
	}
	store.ConfigureMaxMemory(nil, 1<<40, 16)

	start := time.Now()
	for i := 0; i < 300; i++ {
		if err := store.Set(nil, fmt.Sprintf("new-%d", i), value, 0); err != nil {
			t.Fatalf("Set() error = %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("300 inserts into a 100,000 key store with maxmemory on took %v, want them independent of the keyspace size (about 2 s when each scanned it)", elapsed)
	}
}

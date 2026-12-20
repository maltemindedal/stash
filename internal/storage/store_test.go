package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWatchKeepsTheEarliestLiveDeadlineAfterPassiveExpiry(t *testing.T) {
	store, clock := newStoreWithManualClock()
	now := clock.now()
	for key, deadline := range map[string]int64{"past": now - 1, "": now, "later": now + 1, "persistent": 0} {
		if err := store.Set(nil, key, []byte("v"), deadline); err != nil {
			t.Fatal(err)
		}
	}
	keys := []string{"past", "missing", "later", "", "persistent"}
	first := store.WatchDeadline(keys)
	if first != now || store.WatchExpired(first) {
		t.Fatalf("watch deadline = %d, want live at %d", first, now)
	}
	clock.advance(time.Millisecond)
	if _, live, err := store.Get(""); live || err != nil {
		t.Fatalf("GET after expiry: live = %v, error = %v", live, err)
	}
	if !store.WatchExpired(first) || store.WatchDeadline(keys) != now+1 {
		t.Fatal("the old watch should abort and the new one should see only the later deadline")
	}
}

func TestIncrementReportsTheDeadlineOnlyWhileTheKeyIsLive(t *testing.T) {
	store, clock := newStoreWithManualClock()
	deadline := clock.now()
	if err := store.Set(nil, "n", []byte("9"), deadline); err != nil {
		t.Fatal(err)
	}
	for _, want := range []StringResult{{Value: 10, ExpiresAt: deadline}, {Value: 1}, {Value: 2}} {
		if got, err := store.Increment(nil, "n"); err != nil || got != want {
			t.Fatalf("Increment = %+v, %v, want %+v", got, err, want)
		}
		clock.advance(time.Millisecond)
	}
}

func TestDelayedPatchesDoNotGrowTheStoreOrNotifyAfterExpiry(t *testing.T) {
	store, clock := newStoreWithManualClock()
	changes := &heardChanges{store: store}
	deadline := clock.now()
	if err := store.Set(nil, "bits", []byte{0}, deadline); err != nil {
		t.Fatal(err)
	}
	if got, err := store.SetBit(nil, "bits", 0, 1, IfExpiring); err != nil || got.ExpiresAt != deadline {
		t.Fatalf("patch at deadline = %+v, %v", got, err)
	}
	store.ConfigureMaxMemory(nil, 1024, 16)
	clock.advance(time.Millisecond)
	// Both writes would exceed the budget if they tried to create a key.
	if _, err := store.SetBit(changes, "bits", MaxBitmapOffset, 1, IfExpiring); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PFAdd(changes, "missing", bytesOf("a"), IfExpiring); err != nil {
		t.Fatal(err)
	}
	if used := store.UsedMemory(); used != 0 {
		t.Fatalf("after skipped patches, used memory = %d", used)
	}
	if len(changes.heard) != 0 {
		t.Fatalf("unexpected changes: %v", changes.heard)
	}
}

func TestStoreValueBehavior(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, *Store)
	}{
		{
			name: "Set/Get copies input value",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				payload := []byte("hello")
				_ = store.Set(nil, "greeting", payload, 0)
				payload[0] = 'H'

				got, ok, err := store.Get("greeting")
				if err != nil {
					t.Fatalf("Get() error = %v", err)
				}
				if !ok {
					t.Fatal("Get() ok = false, want true")
				}
				if string(got) != "hello" {
					t.Fatalf("Get() value = %q, want %q", string(got), "hello")
				}
			},
		},
		{
			name: "Get returns defensive copy",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "greeting", []byte("hello"), 0)

				got, ok, err := store.Get("greeting")
				if err != nil {
					t.Fatalf("Get() error = %v", err)
				}
				if !ok {
					t.Fatal("Get() ok = false, want true")
				}

				got[0] = 'H'

				again, ok, err := store.Get("greeting")
				if err != nil {
					t.Fatalf("second Get() error = %v", err)
				}
				if !ok {
					t.Fatal("second Get() ok = false, want true")
				}
				if string(again) != "hello" {
					t.Fatalf("second Get() value = %q, want %q", string(again), "hello")
				}
			},
		},
		{
			name: "Get passively evicts expired key",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "expired", []byte("value"), store.deadlineAfter(-time.Millisecond))

				if _, ok, err := store.Get("expired"); err != nil {
					t.Fatalf("Get() error = %v", err)
				} else if ok {
					t.Fatal("Get() ok = true, want false for expired key")
				}
				if store.Len() != 0 {
					t.Fatalf("Len() = %d, want 0 after passive eviction", store.Len())
				}
			},
		},
		{
			name: "Delete treats expired key as absent",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "expired", []byte("value"), store.deadlineAfter(-time.Millisecond))

				if ok := store.Delete(nil, "expired"); ok {
					t.Fatal("Delete() ok = true, want false for expired key")
				}
				if store.Len() != 0 {
					t.Fatalf("Len() = %d, want 0 after deleting expired key", store.Len())
				}
			},
		},
		{
			name: "Increment initializes and updates integer strings",
			run: func(t *testing.T, store *Store) {
				t.Helper()

				first, err := store.Increment(nil, "counter")
				if err != nil {
					t.Fatalf("Increment() first error = %v", err)
				}
				if first.Value != 1 {
					t.Fatalf("Increment() first = %d, want 1", first.Value)
				}

				second, err := store.Increment(nil, "counter")
				if err != nil {
					t.Fatalf("Increment() second error = %v", err)
				}
				if second.Value != 2 {
					t.Fatalf("Increment() second = %d, want 2", second.Value)
				}
			},
		},
		{
			name: "Increment rejects non-integer strings",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "counter", []byte("hello"), 0)

				if _, err := store.Increment(nil, "counter"); !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("Increment() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name: "Get rejects list values with wrong type",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.LeftPush(nil, "numbers", [][]byte{[]byte("one")}); err != nil {
					t.Fatalf("LeftPush() error = %v", err)
				}

				if _, _, err := store.Get("numbers"); !errors.Is(err, ErrWrongType) {
					t.Fatalf("Get() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name: "SetBit expands sparse strings and GetBit reads unset bits",
			run: func(t *testing.T, store *Store) {
				t.Helper()

				previous, err := store.SetBit(nil, "bitmap", 16, 1, AllowCreate)
				if err != nil {
					t.Fatalf("SetBit() error = %v", err)
				}
				if previous.Value != 0 {
					t.Fatalf("SetBit() previous = %d, want 0", previous.Value)
				}

				got, ok, err := store.Get("bitmap")
				if err != nil {
					t.Fatalf("Get() error = %v", err)
				}
				if !ok {
					t.Fatal("Get() ok = false, want true")
				}
				if want := []byte{0, 0, 0x80}; !bytes.Equal(got, want) {
					t.Fatalf("Get() value = %v, want %v", got, want)
				}

				bit, _, err := store.GetBit("bitmap", 15)
				if err != nil {
					t.Fatalf("GetBit() error = %v", err)
				}
				if bit != 0 {
					t.Fatalf("GetBit(15) = %d, want 0", bit)
				}

				bit, _, err = store.GetBit("bitmap", 16)
				if err != nil {
					t.Fatalf("GetBit() error = %v", err)
				}
				if bit != 1 {
					t.Fatalf("GetBit(16) = %d, want 1", bit)
				}
			},
		},
		{
			name: "SetBit past the end keeps the bytes before it and the key's TTL",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				for _, maxMemory := range []int64{0, 1 << 30} {
					store.ConfigureMaxMemory(nil, maxMemory, 16)
					deadline := store.deadlineAfter(time.Hour)
					if err := store.Set(nil, "bitmap", []byte("ab"), deadline); err != nil {
						t.Fatalf("Set() error = %v", err)
					}

					if _, err := store.SetBit(nil, "bitmap", 31, 1, AllowCreate); err != nil {
						t.Fatalf("SetBit() with maxmemory %d error = %v", maxMemory, err)
					}
					if got, _, err := store.Get("bitmap"); err != nil || !bytes.Equal(got, []byte{'a', 'b', 0, 1}) {
						t.Fatalf("Get() with maxmemory %d = %q, %v, want %q", maxMemory, got, err, []byte{'a', 'b', 0, 1})
					}
					if got := store.expiresAtForTest("bitmap"); got != deadline {
						t.Fatalf("SetBit() with maxmemory %d left the TTL deadline at %d, want %d", maxMemory, got, deadline)
					}
				}
			},
		},
		{
			name: "SetBit returns previous bit when overwriting",
			run: func(t *testing.T, store *Store) {
				t.Helper()

				if previous, err := store.SetBit(nil, "bitmap", 7, 1, AllowCreate); err != nil || previous.Value != 0 {
					t.Fatalf("first SetBit() previous = %d, error = %v, want 0 nil", previous.Value, err)
				}
				if previous, err := store.SetBit(nil, "bitmap", 7, 0, AllowCreate); err != nil || previous.Value != 1 {
					t.Fatalf("second SetBit() previous = %d, error = %v, want 1 nil", previous.Value, err)
				}
			},
		},
		{
			name: "GetBit and BitCount return zero for missing keys",
			run: func(t *testing.T, store *Store) {
				t.Helper()

				bit, ok, err := store.GetBit("missing", 12)
				if err != nil {
					t.Fatalf("GetBit() error = %v", err)
				}
				if ok || bit != 0 {
					t.Fatalf("GetBit() = %d, %v, want 0 false", bit, ok)
				}

				count, ok, err := store.BitCount("missing", nil, nil)
				if err != nil {
					t.Fatalf("BitCount() error = %v", err)
				}
				if ok || count != 0 {
					t.Fatalf("BitCount() = %d, %v, want 0 false", count, ok)
				}
			},
		},
		{
			name: "BitCount supports inclusive and negative byte ranges",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "bitmap", []byte{0xff, 0x00, 0x0f}, 0)

				count, _, err := store.BitCount("bitmap", nil, nil)
				if err != nil {
					t.Fatalf("BitCount() error = %v", err)
				}
				if count != 12 {
					t.Fatalf("BitCount() = %d, want 12", count)
				}

				start, end := int64(1), int64(2)
				count, _, err = store.BitCount("bitmap", &start, &end)
				if err != nil {
					t.Fatalf("BitCount(range) error = %v", err)
				}
				if count != 4 {
					t.Fatalf("BitCount(1,2) = %d, want 4", count)
				}

				start, end = -1, -1
				count, _, err = store.BitCount("bitmap", &start, &end)
				if err != nil {
					t.Fatalf("BitCount(negative range) error = %v", err)
				}
				if count != 4 {
					t.Fatalf("BitCount(-1,-1) = %d, want 4", count)
				}

				start, end = 5, 1
				count, _, err = store.BitCount("bitmap", &start, &end)
				if err != nil {
					t.Fatalf("BitCount(empty range) error = %v", err)
				}
				if count != 0 {
					t.Fatalf("BitCount(5,1) = %d, want 0", count)
				}
			},
		},
		{
			name: "Bitmap ops reject wrong value type",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.LeftPush(nil, "numbers", [][]byte{[]byte("one")}); err != nil {
					t.Fatalf("LeftPush() error = %v", err)
				}

				if _, _, err := store.GetBit("numbers", 0); !errors.Is(err, ErrWrongType) {
					t.Fatalf("GetBit() error = %v, want ErrWrongType", err)
				}
				if _, err := store.SetBit(nil, "numbers", 0, 1, AllowCreate); !errors.Is(err, ErrWrongType) {
					t.Fatalf("SetBit() error = %v, want ErrWrongType", err)
				}
				if _, _, err := store.BitCount("numbers", nil, nil); !errors.Is(err, ErrWrongType) {
					t.Fatalf("BitCount() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name: "Bitmap ops reject invalid direct arguments",
			run: func(t *testing.T, store *Store) {
				t.Helper()

				if _, _, err := store.GetBit("bitmap", -1); !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("GetBit() error = %v, want ErrValueNotInteger", err)
				}
				if _, err := store.SetBit(nil, "bitmap", -1, 1, AllowCreate); !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("SetBit(negative offset) error = %v, want ErrValueNotInteger", err)
				}
				if _, err := store.SetBit(nil, "bitmap", 0, 2, AllowCreate); !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("SetBit(invalid bit) error = %v, want ErrValueNotInteger", err)
				}
				if _, err := store.SetBit(nil, "bitmap", MaxBitmapOffset+1, 1, AllowCreate); !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("SetBit() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name: "SetBit under accounting sets the bit, and a refused SetBit leaves the payload as it was",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				if err := store.Set(nil, "bitmap", []byte{0x00}, 0); err != nil {
					t.Fatalf("Set() error = %v", err)
				}
				store.ConfigureMaxMemory(nil, 1<<20, 16)

				if _, err := store.SetBit(nil, "bitmap", 0, 1, AllowCreate); err != nil {
					t.Fatalf("SetBit() error = %v", err)
				}
				if got, _, err := store.Get("bitmap"); err != nil || len(got) != 1 || got[0] != 0x80 {
					t.Fatalf("Get() = %#x, %v, want 0x80", got, err)
				}
				if used, want := store.UsedMemory(), recountUsedMemory(store); used != want {
					t.Fatalf("UsedMemory() = %d after SetBit, recount = %d", used, want)
				}

				// At the limit, a SetBit past the end needs room the store cannot
				// make. It is refused, and the payload it would have grown stays
				// as it was. An in-range SetBit edits the stored payload in place
				// (TestAStringEditedInPlaceLeavesWhatWasReadBeforeAsItWas): a write
				// that cannot change the value's size cannot be refused.
				store.ConfigureMaxMemory(nil, store.UsedMemory(), 16)
				if _, err := store.SetBit(nil, "bitmap", 1<<20, 1, AllowCreate); !errors.Is(err, ErrMemoryLimitExceeded) {
					t.Fatalf("SetBit() past the end at the limit error = %v, want ErrMemoryLimitExceeded", err)
				}
				if got, _, err := store.Get("bitmap"); err != nil || len(got) != 1 || got[0] != 0x80 {
					t.Fatalf("Get() after the refused SetBit = %#x, %v, want 0x80", got, err)
				}
				if used, want := store.UsedMemory(), recountUsedMemory(store); used != want {
					t.Fatalf("UsedMemory() = %d after the refused SetBit, recount = %d", used, want)
				}
			},
		},
		{
			name: "SetBit checks memory before sparse allocation",
			run: func(t *testing.T, store *Store) {
				t.Helper()
				store.ConfigureMaxMemory(nil, 1, 16)

				// The rejected payload is half a gigabyte. Allocating it before
				// checking would zero it under every shard write lock, so the
				// test measures that it was never allocated, not only that the
				// call failed.
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, err := store.SetBit(nil, "bitmap", MaxBitmapOffset, 1, AllowCreate)
				runtime.ReadMemStats(&after)

				if !errors.Is(err, ErrMemoryLimitExceeded) {
					t.Fatalf("SetBit() error = %v, want ErrMemoryLimitExceeded", err)
				}
				const allocationBudget = 8 << 20
				if allocated := after.TotalAlloc - before.TotalAlloc; allocated > allocationBudget {
					t.Fatalf("SetBit() allocated %d bytes, want at most %d for a rejected write", allocated, allocationBudget)
				}
				if _, ok, err := store.Get("bitmap"); err != nil {
					t.Fatalf("Get() error = %v", err)
				} else if ok {
					t.Fatal("Get() ok = true, want false after rejected sparse SetBit")
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			store, _ := newStoreWithManualClock()
			tt.run(t, store)
		})
	}
}

func TestStoreAccessTracking(t *testing.T) {
	tests := []struct {
		name  string
		write func(store *Store, key string) error
		read  func(store *Store, key string) error
	}{
		{
			name: "Get refreshes string last accessed",
			write: func(store *Store, key string) error {
				err := store.Set(nil, key, []byte("Stash"), 0)
				return err
			},
			read: func(store *Store, key string) error {
				_, ok, err := store.Get(key)
				if err == nil && !ok {
					return errors.New("Get() ok = false, want the value")
				}
				return err
			},
		},
		{
			name: "ListRange refreshes list last accessed",
			write: func(store *Store, key string) error {
				_, err := store.RightPush(nil, key, [][]byte{[]byte("a"), []byte("b")})
				return err
			},
			read: func(store *Store, key string) error {
				_, err := store.ListRange(key, 0, -1)
				return err
			},
		},
		{
			name: "HGet refreshes hash last accessed even for missing fields",
			write: func(store *Store, key string) error {
				_, err := store.HSet(nil, key, []HashFieldValue{{Field: "lang", Value: []byte("go")}})
				return err
			},
			read: func(store *Store, key string) error {
				_, _, err := store.HGet(key, "missing")
				return err
			},
		},
		{
			name: "SIsMember refreshes set last accessed for misses",
			write: func(store *Store, key string) error {
				_, err := store.SAdd(nil, key, [][]byte{[]byte("alpha")})
				return err
			},
			read: func(store *Store, key string) error {
				_, err := store.SIsMember(key, []byte("beta"))
				return err
			},
		},
		{
			name: "ZRange refreshes sorted set last accessed",
			write: func(store *Store, key string) error {
				_, err := store.ZAdd(nil, key, []ZSetEntry{{Member: []byte("alpha"), Score: 1}})
				return err
			},
			read: func(store *Store, key string) error {
				_, err := store.ZRange(key, 0, -1)
				return err
			},
		},
		{
			name: "XRead refreshes stream last accessed when no newer entries exist",
			write: func(store *Store, key string) error {
				_, err := store.XAdd(nil, key, "1-0", [][]byte{[]byte("field"), []byte("value")})
				return err
			},
			read: func(store *Store, key string) error {
				_, err := store.XRead(key, "$")
				return err
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			const key = "phase11"
			store, clock := newStoreWithManualClock()

			if err := tt.write(store, key); err != nil {
				t.Fatalf("write error = %v", err)
			}
			if got, want := store.lastAccessedAtForTest(key), clock.now(); got != want {
				t.Fatalf("lastAccessedAt after the write = %d, want its clock reading %d", got, want)
			}

			readAt := clock.advance(time.Millisecond)
			if err := tt.read(store, key); err != nil {
				t.Fatalf("read error = %v", err)
			}
			if got := store.lastAccessedAtForTest(key); got != readAt {
				t.Fatalf("lastAccessedAt after the read = %d, want its clock reading %d", got, readAt)
			}
		})
	}
}

// TestEachStoreOperationTakesOneClockReading pins that a store operation judges
// its key's TTL and stamps its access by one clock reading, with maxmemory off
// and on, and whether the key is live or has expired. The one exception is a
// read that finds its key expired: it takes a second reading under the write
// lock before dropping the key (dropIfStillExpired), because the key may have
// been renewed after the read lock was released.
func TestEachStoreOperationTakesOneClockReading(t *testing.T) {
	const key = "k"
	a, b, c := []byte("a"), []byte("b"), []byte("c")

	str := func(s *Store) error { err := s.Set(nil, key, []byte("9"), 0); return err }
	list := func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a, b, c}); return err }
	hash := func(s *Store) error {
		_, err := s.HSet(nil, key, []HashFieldValue{{Field: "f", Value: a}, {Field: "g", Value: b}})
		return err
	}
	set := func(s *Store) error { _, err := s.SAdd(nil, key, [][]byte{a, b}); return err }
	zset := func(s *Store) error { _, err := s.ZAdd(nil, key, []ZSetEntry{{Member: a, Score: 1}}); return err }
	stream := func(s *Store) error { _, err := s.XAdd(nil, key, "1-0", [][]byte{a, b}); return err }
	hll := func(s *Store) error { _, err := s.PFAdd(nil, key, [][]byte{a}, AllowCreate); return err }

	tests := []struct {
		name  string
		setup func(*Store) error
		op    func(*Store) error
		read  bool // a read, which takes a second reading when its key has expired
	}{
		{name: "GET", setup: str, read: true, op: func(s *Store) error { _, _, err := s.Get(key); return err }},
		{name: "LRANGE", setup: list, read: true, op: func(s *Store) error { _, err := s.ListRange(key, 0, -1); return err }},
		{name: "HGET", setup: hash, read: true, op: func(s *Store) error { _, _, err := s.HGet(key, "f"); return err }},
		{name: "SISMEMBER", setup: set, read: true, op: func(s *Store) error { _, err := s.SIsMember(key, a); return err }},
		{name: "ZRANGE", setup: zset, read: true, op: func(s *Store) error { _, err := s.ZRange(key, 0, -1); return err }},
		{name: "XREAD", setup: stream, read: true, op: func(s *Store) error { _, err := s.XRead(key, "0"); return err }},
		{name: "SET", setup: str, op: func(s *Store) error { err := s.Set(nil, key, []byte("longer"), 0); return err }},
		{name: "INCR", setup: str, op: func(s *Store) error { _, err := s.Increment(nil, key); return err }},
		{name: "SETBIT", setup: str, op: func(s *Store) error { _, err := s.SetBit(nil, key, 30, 1, AllowCreate); return err }},
		{name: "PFADD", setup: hll, op: func(s *Store) error { _, err := s.PFAdd(nil, key, [][]byte{b}, AllowCreate); return err }},
		{name: "LPUSH", setup: list, op: func(s *Store) error { _, err := s.LeftPush(nil, key, [][]byte{a}); return err }},
		{name: "RPUSH", setup: list, op: func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a}); return err }},
		{name: "HSET", setup: hash, op: func(s *Store) error {
			_, err := s.HSet(nil, key, []HashFieldValue{{Field: "h", Value: c}})
			return err
		}},
		{name: "SADD", setup: set, op: func(s *Store) error { _, err := s.SAdd(nil, key, [][]byte{c}); return err }},
		{name: "ZADD", setup: zset, op: func(s *Store) error { _, err := s.ZAdd(nil, key, []ZSetEntry{{Member: b, Score: 2}}); return err }},
		{name: "XADD", setup: stream, op: func(s *Store) error { _, err := s.XAdd(nil, key, "*", [][]byte{a, c}); return err }},
		{name: "LPOP", setup: list, op: func(s *Store) error { _, _, err := s.LeftPop(nil, key); return err }},
		{name: "RPOP", setup: list, op: func(s *Store) error { _, _, err := s.RightPop(nil, key); return err }},
		{name: "LPOP with a count", setup: list, op: func(s *Store) error { _, _, err := s.LeftPopN(nil, key, 2); return err }},
		{name: "RPOP with a count", setup: list, op: func(s *Store) error { _, _, err := s.RightPopN(nil, key, 2); return err }},
		{name: "HDEL", setup: hash, op: func(s *Store) error { _, err := s.HDel(nil, key, []string{"f"}); return err }},
		{name: "SREM", setup: set, op: func(s *Store) error { _, err := s.SRem(nil, key, [][]byte{a}); return err }},
		{name: "DEL", setup: str, op: func(s *Store) error { s.Delete(nil, key); return nil }},
		{name: "DEL of several keys", setup: str, op: func(s *Store) error { s.DeleteMany(nil, []string{key, "absent"}); return nil }},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			for _, maxMemory := range []bool{false, true} {
				for _, expired := range []bool{false, true} {
					maxMemory, expired := maxMemory, expired
					t.Run(fmt.Sprintf("maxmemory %v, key expired %v", maxMemory, expired), func(t *testing.T) {
						store, clock := newStoreWithManualClock()
						if maxMemory {
							store.ConfigureMaxMemory(nil, 1<<30, 16)
						}
						if err := tt.setup(store); err != nil {
							t.Fatalf("setup error = %v", err)
						}
						want := int64(1)
						if expired {
							expireForTest(store, clock, key)
							if tt.read {
								want = 2
							}
						}

						before := clock.readings()
						if err := tt.op(store); err != nil {
							t.Fatalf("%s error = %v", tt.name, err)
						}
						if got := clock.readings() - before; got != want {
							t.Fatalf("%s took %d clock readings, want %d", tt.name, got, want)
						}
					})
				}
			}
		})
	}
}

func TestStoreMaxMemoryAccountingOnLegacyMutators(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*testing.T, *Store)
	}{
		{
			name: "Set updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "name", []byte("Stash"), 0)
			},
		},
		{
			name: "Increment updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.Increment(nil, "counter"); err != nil {
					t.Fatalf("Increment() error = %v", err)
				}
			},
		},
		{
			name: "RightPush updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("build")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
		},
		{
			name: "HSet updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.HSet(nil, "profile", []HashFieldValue{{Field: "lang", Value: []byte("go")}}); err != nil {
					t.Fatalf("HSet() error = %v", err)
				}
			},
		},
		{
			name: "SAdd updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.SAdd(nil, "tags", [][]byte{[]byte("fast")}); err != nil {
					t.Fatalf("SAdd() error = %v", err)
				}
			},
		},
		{
			name: "ZAdd updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("alpha"), Score: 1}}); err != nil {
					t.Fatalf("ZAdd() error = %v", err)
				}
			},
		},
		{
			name: "XAdd updates approximate usage",
			mutate: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
					t.Fatalf("XAdd() error = %v", err)
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			store := NewStore()
			store.ConfigureMaxMemory(nil, 1<<30, 16)

			before := store.UsedMemory()
			tt.mutate(t, store)
			after := store.UsedMemory()
			if after <= before {
				t.Fatalf("UsedMemory() after mutation = %d, want > %d", after, before)
			}
		})
	}
}

func TestStoreMaxMemoryAccountingReclaimsExpiredBytesOnLegacyWrite(t *testing.T) {
	store, _ := newStoreWithManualClock()
	store.ConfigureMaxMemory(nil, 1<<30, 16)

	_ = store.Set(nil, "stale", []byte(strings.Repeat("x", 4096)), store.deadlineAfter(-time.Millisecond))
	before := store.UsedMemory()
	if before == 0 {
		t.Fatal("UsedMemory() before expired replacement = 0, want non-zero")
	}

	if _, err := store.ZAdd(nil, "stale", []ZSetEntry{{Member: []byte("fresh"), Score: 1}}); err != nil {
		t.Fatalf("ZAdd() error = %v", err)
	}

	after := store.UsedMemory()
	if after >= before {
		t.Fatalf("UsedMemory() after expired replacement = %d, want < %d", after, before)
	}
}

func TestStoreDropIfStillExpired(t *testing.T) {
	// dropIfStillExpired runs after a reader saw the key expired and released
	// its read lock. Taking the write lock is a separate acquisition, so the
	// key may have been deleted, rewritten or renewed in between and the
	// decision has to be remade from a fresh read rather than trusting the
	// reader. Each case below is one thing that can have happened in that gap.
	tests := []struct {
		name      string
		setup     func(*testing.T, *Store)
		wantFound bool
		wantValue string
	}{
		{
			name: "reclaims a key that is still expired",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "key", []byte("stale"), store.deadlineAfter(-time.Millisecond))
			},
			wantFound: false,
		},
		{
			name: "keeps a key rewritten without an expiry",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "key", []byte("fresh"), 0)
			},
			wantFound: true,
			wantValue: "fresh",
		},
		{
			name: "keeps a key whose expiry moved into the future",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "key", []byte("renewed"), store.deadlineAfter(time.Hour))
			},
			wantFound: true,
			wantValue: "renewed",
		},
		{
			name:      "tolerates a key already deleted",
			setup:     func(t *testing.T, store *Store) { t.Helper() },
			wantFound: false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			store, _ := newStoreWithManualClock()
			store.ConfigureMaxMemory(nil, 1<<30, 16)
			tt.setup(t, store)

			store.dropIfStillExpired(store.shardForKey("key"), "key")

			value, found, err := store.Get("key")
			if err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			if found != tt.wantFound {
				t.Fatalf("Get() found = %v, want %v", found, tt.wantFound)
			}
			if found && string(value) != tt.wantValue {
				t.Fatalf("Get() = %q, want %q", value, tt.wantValue)
			}

			if tt.wantFound {
				return
			}
			// A reclaim must leave no accounting or key-kind residue behind.
			if used := store.UsedMemory(); used != 0 {
				t.Fatalf("UsedMemory() after reclaim = %d, want 0", used)
			}
			if total := store.KeyStats().TotalKeys; total != 0 {
				t.Fatalf("KeyStats().TotalKeys after reclaim = %d, want 0", total)
			}
		})
	}
}

func TestStoreDropIfStillExpiredNeverReclaimsALiveKey(t *testing.T) {
	store := NewStore()
	shard := store.shardForKey("key")

	// Every write below stores a live value, so a correct reclaim can never
	// remove the key no matter how the two goroutines interleave. Run under
	// -race, this also exercises the read-then-write-lock handoff.
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		for i := 0; i < 2000; i++ {
			_ = store.Set(nil, "key", []byte("live"), 0)
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 2000; i++ {
			store.dropIfStillExpired(shard, "key")
		}
	}()
	workers.Wait()

	if _, found, err := store.Get("key"); err != nil || !found {
		t.Fatalf("Get() found = %v, err = %v, want true, nil", found, err)
	}
}

func TestStoreMaxMemoryAccountingAfterExpiredKeyOverwrite(t *testing.T) {
	// Overwriting an expired key must leave exactly the memory the same write
	// would use on an empty Store. A mutator that sizes the expired value after
	// deleting it subtracts those bytes twice, which this comparison catches
	// without depending on the approximation constants.
	tests := []struct {
		name  string
		write func(*testing.T, *Store)
	}{
		{
			name: "Set",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				_ = store.Set(nil, "stale", []byte("fresh"), 0)
			},
		},
		{
			name: "Increment",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.Increment(nil, "stale"); err != nil {
					t.Fatalf("Increment() error = %v", err)
				}
			},
		},
		{
			name: "LeftPush",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.LeftPush(nil, "stale", [][]byte{[]byte("job")}); err != nil {
					t.Fatalf("LeftPush() error = %v", err)
				}
			},
		},
		{
			name: "RightPush",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "stale", [][]byte{[]byte("job")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
		},
		{
			name: "SetBit",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.SetBit(nil, "stale", 0, 1, AllowCreate); err != nil {
					t.Fatalf("SetBit() error = %v", err)
				}
			},
		},
		{
			name: "HSet",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.HSet(nil, "stale", []HashFieldValue{{Field: "lang", Value: []byte("go")}}); err != nil {
					t.Fatalf("HSet() error = %v", err)
				}
			},
		},
		{
			name: "SAdd",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.SAdd(nil, "stale", [][]byte{[]byte("fast")}); err != nil {
					t.Fatalf("SAdd() error = %v", err)
				}
			},
		},
		{
			name: "ZAdd",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.ZAdd(nil, "stale", []ZSetEntry{{Member: []byte("alpha"), Score: 1}}); err != nil {
					t.Fatalf("ZAdd() error = %v", err)
				}
			},
		},
		{
			name: "XAdd",
			write: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.XAdd(nil, "stale", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
					t.Fatalf("XAdd() error = %v", err)
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			baseline, _ := newStoreWithManualClock()
			baseline.ConfigureMaxMemory(nil, 1<<30, 16)
			tt.write(t, baseline)
			want := baseline.UsedMemory()

			store, _ := newStoreWithManualClock()
			store.ConfigureMaxMemory(nil, 1<<30, 16)
			_ = store.Set(nil, "stale", []byte(strings.Repeat("x", 4096)), store.deadlineAfter(-time.Millisecond))
			tt.write(t, store)

			if got := store.UsedMemory(); got != want {
				t.Fatalf("UsedMemory() after overwriting an expired key = %d, want %d", got, want)
			}
		})
	}
}

func TestStoreMaxMemoryAccountingDropsDrainedCollections(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, *Store)
		drain func(*testing.T, *Store)
	}{
		{
			name: "LeftPop subtracts the full drained list size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				value, ok, err := store.LeftPop(nil, "jobs")
				if err != nil {
					t.Fatalf("LeftPop() error = %v", err)
				}
				if !ok || string(value) != "one" {
					t.Fatalf("LeftPop() = (%q, %v), want (%q, true)", string(value), ok, "one")
				}
			},
		},
		{
			name: "RightPop subtracts the full drained list size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				value, ok, err := store.RightPop(nil, "jobs")
				if err != nil {
					t.Fatalf("RightPop() error = %v", err)
				}
				if !ok || string(value) != "one" {
					t.Fatalf("RightPop() = (%q, %v), want (%q, true)", string(value), ok, "one")
				}
			},
		},
		{
			name: "LeftPopN subtracts the full drained list size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one"), []byte("two")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				values, ok, err := store.LeftPopN(nil, "jobs", 2)
				if err != nil {
					t.Fatalf("LeftPopN() error = %v", err)
				}
				if !ok || len(values) != 2 {
					t.Fatalf("LeftPopN() = (%v, %v), want (len=2, true)", values, ok)
				}
			},
		},
		{
			name: "RightPopN subtracts the full drained list size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one"), []byte("two")}); err != nil {
					t.Fatalf("RightPush() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				values, ok, err := store.RightPopN(nil, "jobs", 2)
				if err != nil {
					t.Fatalf("RightPopN() error = %v", err)
				}
				if !ok || len(values) != 2 {
					t.Fatalf("RightPopN() = (%v, %v), want (len=2, true)", values, ok)
				}
			},
		},
		{
			name: "HDel subtracts the full drained hash size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.HSet(nil, "hash", []HashFieldValue{{Field: "field", Value: []byte("value")}}); err != nil {
					t.Fatalf("HSet() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				removed, err := store.HDel(nil, "hash", []string{"field"})
				if err != nil {
					t.Fatalf("HDel() error = %v", err)
				}
				if removed != 1 {
					t.Fatalf("HDel() = %d, want 1", removed)
				}
			},
		},
		{
			name: "SRem subtracts the full drained set size",
			setup: func(t *testing.T, store *Store) {
				t.Helper()
				if _, err := store.SAdd(nil, "set", [][]byte{[]byte("member")}); err != nil {
					t.Fatalf("SAdd() error = %v", err)
				}
			},
			drain: func(t *testing.T, store *Store) {
				t.Helper()
				removed, err := store.SRem(nil, "set", [][]byte{[]byte("member")})
				if err != nil {
					t.Fatalf("SRem() error = %v", err)
				}
				if removed != 1 {
					t.Fatalf("SRem() = %d, want 1", removed)
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			store := NewStore()
			store.ConfigureMaxMemory(nil, 1<<30, 16)

			tt.setup(t, store)
			before := store.UsedMemory()
			if before == 0 {
				t.Fatal("UsedMemory() before drain = 0, want non-zero")
			}

			tt.drain(t, store)

			if got := store.UsedMemory(); got != 0 {
				t.Fatalf("UsedMemory() after drain = %d, want 0", got)
			}
			if got := store.Len(); got != 0 {
				t.Fatalf("Len() after drain = %d, want 0", got)
			}
		})
	}
}

func TestStoreMaxMemoryConcurrentConfiguration(t *testing.T) {
	store := NewStore()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 256; i++ {
			limit := int64(0)
			if i%2 == 1 {
				limit = 1 << 20
			}
			store.ConfigureMaxMemory(nil, limit, 16)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 256; i++ {
			_ = store.MaxMemory()
			_ = store.maxMemoryEnabled()
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 256; i++ {
			if err := store.Set(nil, "key", []byte("value"), 0); err != nil {
				errCh <- fmt.Errorf("Set() error = %w", err)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreActiveEvictionRemovesExpiredKeys(t *testing.T) {
	store, _ := newStoreWithManualClock()
	_ = store.Set(nil, "a", []byte("1"), store.deadlineAfter(-time.Millisecond))
	_ = store.Set(nil, "b", []byte("2"), store.deadlineAfter(-time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store.StartEviction(ctx, 5*time.Millisecond, 10)

	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if store.Len() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("Len() = %d, want 0 after active eviction", store.Len())
}

// TestStoreActiveEvictionKeepsUpWithAKeyspaceFullOfExpiredKeys pins that the
// background loop does not clear expired keys at a fixed 20 per pass: with 50,000
// of them and a 10 ms interval that would take about 25 seconds, all of it spent
// serving expired data. Redis repeats the sample while a quarter of it had
// expired, and so does the loop now.
func TestStoreActiveEvictionKeepsUpWithAKeyspaceFullOfExpiredKeys(t *testing.T) {
	store, _ := newStoreWithManualClock()
	expiredAt := store.deadlineAfter(-time.Second)
	for i := 0; i < 50_000; i++ {
		_ = store.Set(nil, "key-"+strconv.Itoa(i), []byte("v"), expiredAt)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.StartEviction(ctx, 10*time.Millisecond, 20)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if store.Len() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Len() = %d after 3s, want every expired key cleared", store.Len())
}

func TestEvictionPassRepeatsWhileMostOfTheSampleHadExpiredAndStopsAtItsBudget(t *testing.T) {
	store, _ := newStoreWithManualClock()
	expiredAt := store.deadlineAfter(-time.Second)
	for i := 0; i < 200_000; i++ {
		_ = store.Set(nil, "key-"+strconv.Itoa(i), []byte("v"), expiredAt)
	}

	const budget = 20 * time.Millisecond
	started := time.Now()
	samples := store.evictionPass(20, budget)
	elapsed := time.Since(started)

	if samples < 2 {
		t.Fatalf("evictionPass() took %d sample(s), want it to keep sampling while the keys it finds have expired", samples)
	}
	if store.Len() == 200_000 || store.Len() == 0 {
		t.Fatalf("Len() = %d after one pass, want some but not all removed (the budget ends the pass)", store.Len())
	}
	// One sample past the deadline at most, with a wide margin for a loaded machine.
	if elapsed > 10*budget {
		t.Fatalf("evictionPass() took %v, want it to stop near its %v budget", elapsed, budget)
	}
}

func TestEvictionPassTakesOneSampleWhenFewKeysHaveExpired(t *testing.T) {
	store, _ := newStoreWithManualClock()
	for i := 0; i < 5_000; i++ {
		_ = store.Set(nil, "live-"+strconv.Itoa(i), []byte("v"), 0)
	}
	_ = store.Set(nil, "dead", []byte("v"), store.deadlineAfter(-time.Second))

	// At most one key in any sample of 20 can have expired, far below the quarter
	// that would justify sampling again.
	if samples := store.evictionPass(20, time.Second); samples != 1 {
		t.Fatalf("evictionPass() took %d samples, want 1", samples)
	}
}

// TestStoreActiveEvictionReportsExpiredKeys pins that the background loop names
// the keys it removed rather than only counting them: the caller turns them into
// the DEL that reaches replicas, the AOF, and WATCH.
func TestStoreActiveEvictionReportsExpiredKeys(t *testing.T) {
	store, _ := newStoreWithManualClock()
	_ = store.Set(nil, "gone", []byte("1"), store.deadlineAfter(-time.Millisecond))
	_ = store.Set(nil, "kept", []byte("2"), 0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reported := make(chan []string, 8)
	store.SetBackgroundRunner(func(work func(changes Changes)) {
		var expired expiredKeys
		work(&expired)
		if len(expired) > 0 {
			reported <- expired
		}
	})
	store.StartEviction(ctx, 5*time.Millisecond, 10)

	select {
	case keys := <-reported:
		if len(keys) != 1 || keys[0] != "gone" {
			t.Fatalf("expired keys = %v, want [gone]", keys)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active eviction did not report the expired key")
	}
}

// TestStoreActiveEvictionSurvivesAPanickingRunner pins that a panic in one
// pass ends that pass, not the loop. The runner reaches replication and
// durability sinks, so a bug there is the likely source; before, the recover sat
// outside the loop and one panic silently stopped all active expiry for the life
// of the process.
func TestStoreActiveEvictionSurvivesAPanickingRunner(t *testing.T) {
	store, _ := newStoreWithManualClock()
	past := store.deadlineAfter(-time.Millisecond)
	_ = store.Set(nil, "first", []byte("1"), past)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reported := make(chan []string, 8)
	var panicked atomic.Bool
	store.SetBackgroundRunner(func(work func(changes Changes)) {
		var expired expiredKeys
		work(&expired)
		if len(expired) == 0 {
			return
		}
		reported <- expired
		if panicked.CompareAndSwap(false, true) {
			panic("runner bug")
		}
	})
	done := store.StartEviction(ctx, 5*time.Millisecond, 10)

	select {
	case keys := <-reported:
		if len(keys) != 1 || keys[0] != "first" {
			t.Fatalf("first pass reported %v, want [first]", keys)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active eviction did not report the first expired key")
	}

	_ = store.Set(nil, "second", []byte("2"), past)
	select {
	case keys := <-reported:
		if len(keys) != 1 || keys[0] != "second" {
			t.Fatalf("pass after the panic reported %v, want [second]", keys)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active eviction stopped for good after a runner panic")
	}
	select {
	case <-done:
		t.Fatal("the eviction loop exited while its context was still live")
	default:
	}
}

// TestStoreAccountedWriteReportsSweptExpiredKeys pins the second door expiry
// leaves by. With maxmemory on, every accounted write recalculates usage across
// the whole keyspace and drops the expired keys it passes on the way. That is a
// sweep, not this write's business, and it has to be reported like the
// background loop's. Otherwise, the deletions reach nobody whenever maxmemory is
// the thing driving them.
func TestStoreAccountedWriteReportsSweptExpiredKeys(t *testing.T) {
	store, _ := newStoreWithManualClock()
	store.ConfigureMaxMemory(nil, 1<<20, 16)

	// Stored while accounting is already on, so the sweep that removes it is the
	// one the next write runs rather than anything this one did.
	var swept expiredKeys
	if err := store.Set(&swept, "stale", []byte("value"), store.deadlineAfter(-time.Minute)); err != nil {
		t.Fatalf("Set(stale) error = %v", err)
	}
	if len(swept) != 0 {
		t.Fatalf("expired keys reported = %v, want none before the key is swept", swept)
	}

	if err := store.Set(&swept, "live", []byte("value"), 0); err != nil {
		t.Fatalf("Set(live) error = %v", err)
	}

	if len(swept) != 1 || swept[0] != "stale" {
		t.Fatalf("expired keys = %v, want [stale]", swept)
	}
}

func TestStoreKeyStatsTracksMutations(t *testing.T) {
	store, _ := newStoreWithManualClock()
	_ = store.Set(nil, "name", []byte("Stash"), 0)
	if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("build")}); err != nil {
		t.Fatalf("RightPush() error = %v", err)
	}
	if _, err := store.HSet(nil, "profile", []HashFieldValue{{Field: "lang", Value: []byte("go")}}); err != nil {
		t.Fatalf("HSet() error = %v", err)
	}
	if _, err := store.SAdd(nil, "tags", [][]byte{[]byte("fast")}); err != nil {
		t.Fatalf("SAdd() error = %v", err)
	}
	if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("alpha"), Score: 1}}); err != nil {
		t.Fatalf("ZAdd() error = %v", err)
	}
	if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
		t.Fatalf("XAdd() error = %v", err)
	}

	assertKeyStats(t, store, 6, map[ValueKind]int{
		ValueKindString: 1,
		ValueKindList:   1,
		ValueKindHash:   1,
		ValueKindSet:    1,
		ValueKindZSet:   1,
		ValueKindStream: 1,
	})

	_ = store.Set(nil, "name", []byte("database"), 0)
	store.Delete(nil, "jobs")
	if _, err := store.HDel(nil, "profile", []string{"lang"}); err != nil {
		t.Fatalf("HDel() error = %v", err)
	}
	if _, err := store.SRem(nil, "tags", [][]byte{[]byte("fast")}); err != nil {
		t.Fatalf("SRem() error = %v", err)
	}

	assertKeyStats(t, store, 3, map[ValueKind]int{
		ValueKindString: 1,
		ValueKindZSet:   1,
		ValueKindStream: 1,
	})

	_ = store.Set(nil, "soon-gone", []byte("ttl"), store.deadlineAfter(-time.Millisecond))
	if _, ok, err := store.Get("soon-gone"); err != nil {
		t.Fatalf("Get() error = %v", err)
	} else if ok {
		t.Fatal("Get() ok = true for expired key, want false")
	}

	assertKeyStats(t, store, 3, map[ValueKind]int{
		ValueKindString: 1,
		ValueKindZSet:   1,
		ValueKindStream: 1,
	})
}

func TestStoreKeyStatsRecalculatesAfterReplaceWith(t *testing.T) {
	store := NewStore()
	_ = store.Set(nil, "old", []byte("value"), 0)

	replacement := NewStore()
	if _, err := replacement.RightPush(nil, "jobs", [][]byte{[]byte("build")}); err != nil {
		t.Fatalf("RightPush() error = %v", err)
	}
	if _, err := replacement.SAdd(nil, "tags", [][]byte{[]byte("fast")}); err != nil {
		t.Fatalf("SAdd() error = %v", err)
	}

	if err := store.ReplaceWith(nil, replacement); err != nil {
		t.Fatal(err)
	}

	assertKeyStats(t, store, 2, map[ValueKind]int{
		ValueKindList: 1,
		ValueKindSet:  1,
	})
}

func assertKeyStats(t *testing.T, store *Store, total int, byKind map[ValueKind]int) {
	t.Helper()

	stats := store.KeyStats()
	if stats.TotalKeys != total {
		t.Fatalf("KeyStats().TotalKeys = %d, want %d", stats.TotalKeys, total)
	}
	for _, kind := range ValueKinds() {
		if stats.Count(kind) != byKind[kind] {
			t.Fatalf("KeyStats().Count(%s) = %d, want %d (all stats: %+v)", kind, stats.Count(kind), byKind[kind], stats)
		}
	}
}

// TestStoreSnapshotStringsIfCopiesOnlyAnAdmittedSnapshot measures a keyspace
// with a live string, an expiring one, an expired one and a list. measure sees
// the two entries a snapshot holds, by their lengths, before admit is asked.
// An admitted snapshot is the one SnapshotStrings returns; a refused one has
// no entries and the same stats.
func TestStoreSnapshotStringsIfCopiesOnlyAnAdmittedSnapshot(t *testing.T) {
	type measured struct {
		keyBytes, valueBytes int
		expires              bool
	}
	tests := []struct {
		name  string
		admit bool
	}{
		{name: "an admitted snapshot is copied", admit: true},
		{name: "a refused snapshot is not", admit: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, _ := newStoreWithManualClock()
			_ = store.Set(nil, "alive", []byte("yes"), 0)
			_ = store.Set(nil, "expiring", []byte("later"), store.deadlineAfter(time.Hour))
			_ = store.Set(nil, "expired", []byte("gone"), store.deadlineAfter(-time.Millisecond))
			if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one")}); err != nil {
				t.Fatalf("RightPush() error = %v", err)
			}
			wantEntries, wantStats := store.SnapshotStrings()

			var seen []measured
			seenAtAdmit := -1
			entries, stats, copied := store.SnapshotStringsIf(
				func(keyBytes, valueBytes int, expires bool) {
					seen = append(seen, measured{keyBytes, valueBytes, expires})
				},
				func() bool {
					seenAtAdmit = len(seen)
					return tt.admit
				},
			)

			sort.Slice(seen, func(i, j int) bool { return seen[i].keyBytes < seen[j].keyBytes })
			if want := []measured{{5, 3, false}, {8, 5, true}}; !reflect.DeepEqual(seen, want) {
				t.Fatalf("measure saw %+v, want %+v", seen, want)
			}
			if seenAtAdmit != 2 {
				t.Fatalf("admit was asked after %d entries were measured, want 2", seenAtAdmit)
			}
			if copied != tt.admit || stats != wantStats {
				t.Fatalf("SnapshotStringsIf() = copied %v with stats %+v, want %v with %+v", copied, stats, tt.admit, wantStats)
			}
			if !tt.admit {
				if entries != nil {
					t.Fatalf("a refused snapshot returned entries %#v", entries)
				}
				return
			}
			byKey := func(e []StringSnapshotEntry) {
				sort.Slice(e, func(i, j int) bool { return e[i].Key < e[j].Key })
			}
			byKey(entries)
			byKey(wantEntries)
			if !reflect.DeepEqual(entries, wantEntries) {
				t.Fatalf("SnapshotStringsIf() entries = %#v, want what SnapshotStrings returns, %#v", entries, wantEntries)
			}
		})
	}
}

func TestStoreSnapshotStrings(t *testing.T) {
	t.Run("returns defensive copies for supported string keys", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "name", []byte("Stash"), 0)

		entries, stats := store.SnapshotStrings()
		if stats.TotalKeys != 1 {
			t.Fatalf("stats.TotalKeys = %d, want 1", stats.TotalKeys)
		}
		if stats.ExportedKeys != 1 {
			t.Fatalf("stats.ExportedKeys = %d, want 1", stats.ExportedKeys)
		}
		if len(entries) != 1 {
			t.Fatalf("len(entries) = %d, want 1", len(entries))
		}

		entries[0].Value[0] = 'r'
		got, ok, err := store.Get("name")
		if err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if !ok {
			t.Fatal("Get() ok = false, want true")
		}
		if string(got) != "Stash" {
			t.Fatalf("Get() value = %q, want %q", string(got), "Stash")
		}
	})

	t.Run("skips expired and unsupported keys", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		_ = store.Set(nil, "alive", []byte("yes"), 0)
		_ = store.Set(nil, "expired", []byte("gone"), store.deadlineAfter(-time.Millisecond))
		if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		entries, stats := store.SnapshotStrings()
		if len(entries) != 1 || entries[0].Key != "alive" {
			t.Fatalf("SnapshotStrings() entries = %#v, want only alive string key", entries)
		}
		if stats.SkippedExpiredKeys != 1 {
			t.Fatalf("stats.SkippedExpiredKeys = %d, want 1", stats.SkippedExpiredKeys)
		}
		if stats.SkippedUnsupportedKeys != 1 {
			t.Fatalf("stats.SkippedUnsupportedKeys = %d, want 1", stats.SkippedUnsupportedKeys)
		}
	})
}

func TestStoreImage(t *testing.T) {
	t.Run("holds detached string copies that do not alias their neighbours", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "first", []byte("one"), 0)
		_ = store.Set(nil, "second", []byte("two"), 0)

		img := store.Image(nil)
		if stats := img.Stats(); stats.TotalKeys != 2 || stats.ExportedKeys != 2 {
			t.Fatalf("Image().Stats() = %+v, want total/exported 2", stats)
		}

		commands := map[string][]byte{}
		if _, err := img.Recreate(func(args [][]byte) error {
			commands[string(args[1])] = args[2]
			return nil
		}); err != nil {
			t.Fatalf("Recreate() error = %v", err)
		}
		if string(commands["first"]) != "one" || string(commands["second"]) != "two" {
			t.Fatalf("recreated strings = %q, want first=one and second=two", commands)
		}

		commands["first"][0] = 'O'
		if got := string(commands["second"]); got != "two" {
			t.Fatalf("second value after editing the first = %q, want %q", got, "two")
		}

		got, ok, err := store.Get("first")
		if err != nil {
			t.Fatalf("Get(first) error = %v", err)
		}
		if !ok {
			t.Fatal("Get(first) ok = false, want true")
		}
		if string(got) != "one" {
			t.Fatalf("Get(first) value = %q, want %q", string(got), "one")
		}
	})

	t.Run("runs the barrier before writes resume and leaves expired keys out", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		_ = store.Set(nil, "live", []byte("v"), store.deadlineAfter(time.Hour))
		_ = store.Set(nil, "stale", []byte("v"), store.deadlineAfter(-time.Millisecond))

		ran := false
		img := store.Image(func() { ran = true })
		if !ran {
			t.Fatal("Image() did not run its barrier")
		}
		if stats := img.Stats(); stats.TotalKeys != 2 || stats.ExportedKeys != 1 || stats.SkippedExpiredKeys != 1 {
			t.Fatalf("Image().Stats() = %+v, want 2 keys, 1 exported, 1 expired", stats)
		}
		assertRecreationCommands(t, store, fmt.Sprintf("SET live v PXAT %d", store.deadlineAfter(time.Hour)))
	})
}

// TestRecreateRefusesACollectionWithATTL covers a state no command reaches
// today. Recreate has no command that gives a collection a TTL, and dropping the
// TTL without a word would bring the key back for good after a rewrite.
func TestRecreateRefusesACollectionWithATTL(t *testing.T) {
	bulk := [][]byte{[]byte("a"), []byte("b")}
	tests := []struct {
		name  string
		write func(s *Store, key string) error
	}{
		{name: "list", write: func(s *Store, key string) error { _, err := s.RightPush(nil, key, bulk); return err }},
		{name: "hash", write: func(s *Store, key string) error {
			_, err := s.HSet(nil, key, []HashFieldValue{{Field: "f", Value: []byte("v")}})
			return err
		}},
		{name: "set", write: func(s *Store, key string) error { _, err := s.SAdd(nil, key, bulk); return err }},
		{name: "sorted set", write: func(s *Store, key string) error {
			_, err := s.ZAdd(nil, key, []ZSetEntry{{Member: []byte("m"), Score: 1}})
			return err
		}},
		{name: "stream", write: func(s *Store, key string) error { _, err := s.XAdd(nil, key, "1-0", bulk); return err }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const key = "collection"
			store, _ := newStoreWithManualClock()
			if err := tt.write(store, key); err != nil {
				t.Fatalf("write error = %v", err)
			}
			if !store.expireKeyForTest(key, store.deadlineAfter(time.Hour)) {
				t.Fatal("the key was not stored")
			}

			_, err := store.Image(nil).Recreate(func([][]byte) error { return nil })
			if err == nil {
				t.Fatalf("Recreate() error = nil, want a refusal to recreate the TTL of key %q", key)
			}
			if !strings.HasPrefix(err.Error(), "storage: ") || !strings.Contains(err.Error(), strconv.Quote(key)) {
				t.Fatalf("Recreate() error = %q, want a storage: error naming key %q", err, key)
			}
		})
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	store := NewStore()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()

			key := fmt.Sprintf("key-%d", i)
			for j := 0; j < 100; j++ {
				_ = store.Set(nil, key, []byte(strconv.Itoa(j)), 0)
				if _, ok, err := store.Get(key); err != nil {
					t.Errorf("Get(%q) error = %v", key, err)
					return
				} else if !ok {
					t.Errorf("Get(%q) ok = false, want true", key)
					return
				}
			}
		}()
	}

	wg.Wait()

	if store.Len() == 0 {
		t.Fatal("Len() = 0, want at least one stored key")
	}
}

func TestStoreDeleteMany(t *testing.T) {
	t.Run("removes present keys across distinct shards", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		keys := keysInDistinctShards(t, store, 3)

		_ = store.Set(nil, keys[0], []byte("one"), 0)
		_ = store.Set(nil, keys[1], []byte("two"), 0)
		_ = store.Set(nil, keys[2], []byte("stale"), store.deadlineAfter(-time.Millisecond))

		removed := store.DeleteMany(nil, []string{keys[0], "missing", keys[1], keys[0], keys[2]})
		if len(removed) != 2 {
			t.Fatalf("len(DeleteMany()) = %d, want 2", len(removed))
		}

		removedSet := make(map[string]struct{}, len(removed))
		for _, key := range removed {
			removedSet[key] = struct{}{}
		}
		for _, key := range keys[:2] {
			if _, ok := removedSet[key]; !ok {
				t.Fatalf("DeleteMany() removed = %v, want key %q", removed, key)
			}
			if _, ok, err := store.Get(key); err != nil {
				t.Fatalf("Get(%q) error = %v", key, err)
			} else if ok {
				t.Fatalf("Get(%q) ok = true, want false after delete", key)
			}
		}
		if _, ok, err := store.Get(keys[2]); err != nil {
			t.Fatalf("Get(%q) error = %v", keys[2], err)
		} else if ok {
			t.Fatalf("Get(%q) ok = true, want false for expired key", keys[2])
		}
	})

	t.Run("is safe under overlapping concurrent shard deletes", func(t *testing.T) {
		store := NewStore()
		keys := keysInDistinctShards(t, store, 4)
		for _, key := range keys {
			_ = store.Set(nil, key, []byte(key), 0)
		}

		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if i%2 == 0 {
					_ = store.DeleteMany(nil, []string{keys[0], keys[1], keys[2]})
					return
				}
				_ = store.DeleteMany(nil, []string{keys[2], keys[1], keys[3]})
			}(i)
		}
		wg.Wait()

		if got := store.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0 after concurrent cross-shard deletes", got)
		}
	})
}

func TestStoreListBehavior(t *testing.T) {
	t.Run("LeftPush and RightPush preserve Redis-style ordering", func(t *testing.T) {
		store := NewStore()

		length, err := store.LeftPush(nil, "letters", [][]byte{[]byte("a"), []byte("b")})
		if err != nil {
			t.Fatalf("LeftPush() error = %v", err)
		}
		if length != 2 {
			t.Fatalf("LeftPush() length = %d, want 2", length)
		}

		length, err = store.RightPush(nil, "letters", [][]byte{[]byte("c"), []byte("d")})
		if err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}
		if length != 4 {
			t.Fatalf("RightPush() length = %d, want 4", length)
		}

		values, err := store.ListRange("letters", 0, -1)
		if err != nil {
			t.Fatalf("ListRange() error = %v", err)
		}

		want := []string{"b", "a", "c", "d"}
		if len(values) != len(want) {
			t.Fatalf("len(ListRange()) = %d, want %d", len(values), len(want))
		}
		for i, got := range values {
			if string(got) != want[i] {
				t.Fatalf("ListRange()[%d] = %q, want %q", i, string(got), want[i])
			}
		}
	})

	t.Run("ListRange supports negative indexes", func(t *testing.T) {
		store := NewStore()
		if _, err := store.RightPush(nil, "numbers", [][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		values, err := store.ListRange("numbers", -2, -1)
		if err != nil {
			t.Fatalf("ListRange() error = %v", err)
		}
		want := []string{"3", "4"}
		for i, got := range values {
			if string(got) != want[i] {
				t.Fatalf("ListRange()[%d] = %q, want %q", i, string(got), want[i])
			}
		}
	})

	t.Run("ListRange returns defensive copies", func(t *testing.T) {
		store := NewStore()
		if _, err := store.RightPush(nil, "letters", [][]byte{[]byte("a"), []byte("b")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		values, err := store.ListRange("letters", 0, -1)
		if err != nil {
			t.Fatalf("ListRange() error = %v", err)
		}

		values[0][0] = 'A'
		values[1] = []byte("changed")

		again, err := store.ListRange("letters", 0, -1)
		if err != nil {
			t.Fatalf("second ListRange() error = %v", err)
		}
		if got := string(again[0]); got != "a" {
			t.Fatalf("second ListRange()[0] = %q, want %q", got, "a")
		}
		if got := string(again[1]); got != "b" {
			t.Fatalf("second ListRange()[1] = %q, want %q", got, "b")
		}
	})

	t.Run("LeftPop removes head and clears empty list key", func(t *testing.T) {
		store := NewStore()
		if _, err := store.RightPush(nil, "jobs", [][]byte{[]byte("one")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		value, ok, err := store.LeftPop(nil, "jobs")
		if err != nil {
			t.Fatalf("LeftPop() error = %v", err)
		}
		if !ok || string(value) != "one" {
			t.Fatalf("LeftPop() = (%q, %v), want (%q, true)", string(value), ok, "one")
		}
		if store.Len() != 0 {
			t.Fatalf("Len() = %d, want 0 after popping final list element", store.Len())
		}
	})

	t.Run("List push notifies one waiter and unsubscribe stops notifications", func(t *testing.T) {
		store := NewStore()
		waiter := store.SubscribeListPush("events")

		if _, err := store.RightPush(nil, "events", [][]byte{[]byte("first")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		select {
		case <-waiter:
		case <-time.After(200 * time.Millisecond):
			t.Fatal("waiter did not receive notification")
		}

		waiter = store.SubscribeListPush("events")
		store.UnsubscribeListPush("events", waiter)
		if _, err := store.RightPush(nil, "events", [][]byte{[]byte("second")}); err != nil {
			t.Fatalf("RightPush() error = %v", err)
		}

		select {
		case <-waiter:
			t.Fatal("received notification after unsubscribe")
		case <-time.After(50 * time.Millisecond):
		}
	})
}

func TestStoreSortedSetBehavior(t *testing.T) {
	t.Run("ZAdd and ZRange order by score then member", func(t *testing.T) {
		store := NewStore()

		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{
			{Member: []byte("beta"), Score: 2},
			{Member: []byte("alpha"), Score: 1},
			{Member: []byte("aardvark"), Score: 2},
		})
		if err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}
		if added != 3 {
			t.Fatalf("ZAdd() added = %d, want 3", added)
		}

		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() error = %v", err)
		}

		wantMembers := []string{"alpha", "aardvark", "beta"}
		wantScores := []float64{1, 2, 2}
		if len(values) != len(wantMembers) {
			t.Fatalf("len(ZRange()) = %d, want %d", len(values), len(wantMembers))
		}
		for i, got := range values {
			if got.Member != wantMembers[i] {
				t.Fatalf("ZRange()[%d].Member = %q, want %q", i, got.Member, wantMembers[i])
			}
			if got.Score != wantScores[i] {
				t.Fatalf("ZRange()[%d].Score = %v, want %v", i, got.Score, wantScores[i])
			}
		}
	})

	t.Run("ZAdd updates existing members without increasing added count", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("alpha"), Score: 1}, {Member: []byte("beta"), Score: 2}}); err != nil {
			t.Fatalf("ZAdd() initial error = %v", err)
		}

		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("beta"), Score: 0.5}})
		if err != nil {
			t.Fatalf("ZAdd() update error = %v", err)
		}
		if added != 0 {
			t.Fatalf("ZAdd() added = %d, want 0", added)
		}

		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() error = %v", err)
		}
		want := []string{"beta", "alpha"}
		for i, got := range values {
			if got.Member != want[i] {
				t.Fatalf("ZRange()[%d].Member = %q, want %q", i, got.Member, want[i])
			}
		}
	})

	t.Run("ZRange supports negative indexes", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{
			{Member: []byte("alpha"), Score: 1},
			{Member: []byte("beta"), Score: 2},
			{Member: []byte("charlie"), Score: 3},
		}); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}

		values, err := store.ZRange("leaders", -2, -1)
		if err != nil {
			t.Fatalf("ZRange() error = %v", err)
		}
		want := []string{"beta", "charlie"}
		for i, got := range values {
			if got.Member != want[i] {
				t.Fatalf("ZRange()[%d].Member = %q, want %q", i, got.Member, want[i])
			}
		}
	})

	t.Run("ZRange rejects wrong value type", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "leaders", []byte("hello"), 0)

		if _, err := store.ZRange("leaders", 0, -1); !errors.Is(err, ErrWrongType) {
			t.Fatalf("ZRange() error = %v, want ErrWrongType", err)
		}
	})

	t.Run("ZRangeByScores honors bounds across encodings", func(t *testing.T) {
		compactEntries := make([]ZSetEntry, 0, compactZSetMaxEntries)
		generalEntries := make([]ZSetEntry, 0, compactZSetMaxEntries*2)
		for i := 0; i < compactZSetMaxEntries; i++ {
			compactEntries = append(compactEntries, ZSetEntry{Member: []byte{'m', byte('0' + i)}, Score: float64(i)})
		}
		for i := 0; i < compactZSetMaxEntries*2; i++ {
			generalEntries = append(generalEntries, ZSetEntry{Member: []byte{'m', 'a' + byte(i)}, Score: float64(i)})
		}

		encodings := []struct {
			name    string
			entries []ZSetEntry
		}{
			{name: "compact", entries: compactEntries},
			{name: "general", entries: generalEntries},
		}
		for _, encoding := range encodings {
			t.Run(encoding.name, func(t *testing.T) {
				store := NewStore()
				if _, err := store.ZAdd(nil, "leaders", encoding.entries); err != nil {
					t.Fatalf("ZAdd() error = %v", err)
				}

				tests := []struct {
					name       string
					scoreRange ScoreRange
					want       []float64
				}{
					{name: "inclusive bounds", scoreRange: ScoreRange{Min: 2, Max: 4}, want: []float64{2, 3, 4}},
					{name: "exclusive bounds", scoreRange: ScoreRange{Min: 2, Max: 4, MinExclusive: true, MaxExclusive: true}, want: []float64{3}},
					{name: "unbounded", scoreRange: ScoreRange{Min: math.Inf(-1), Max: math.Inf(1)}, want: scoresOfEntries(encoding.entries)},
					{name: "empty interval", scoreRange: ScoreRange{Min: 2.5, Max: 2.75}, want: []float64{}},
					{name: "beyond maximum", scoreRange: ScoreRange{Min: 1000, Max: math.Inf(1)}, want: []float64{}},
				}
				for _, tt := range tests {
					values, err := store.ZRangeByScores("leaders", tt.scoreRange)
					if err != nil {
						t.Fatalf("ZRangeByScores(%s) error = %v", tt.name, err)
					}
					if len(values) != len(tt.want) {
						t.Fatalf("len(ZRangeByScores(%s)) = %d, want %d", tt.name, len(values), len(tt.want))
					}
					for i, got := range values {
						if got.Score != tt.want[i] {
							t.Fatalf("ZRangeByScores(%s)[%d].Score = %v, want %v", tt.name, i, got.Score, tt.want[i])
						}
					}
				}
			})
		}
	})

	t.Run("ZRangeByScores orders equal scores by member", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{
			{Member: []byte("beta"), Score: 2},
			{Member: []byte("alpha"), Score: 2},
			{Member: []byte("omega"), Score: 3},
		}); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}

		values, err := store.ZRangeByScores("leaders", ScoreRange{Min: 2, Max: 2})
		if err != nil {
			t.Fatalf("ZRangeByScores() error = %v", err)
		}
		want := []string{"alpha", "beta"}
		if len(values) != len(want) {
			t.Fatalf("len(ZRangeByScores()) = %d, want %d", len(values), len(want))
		}
		for i, got := range values {
			if got.Member != want[i] {
				t.Fatalf("ZRangeByScores()[%d].Member = %q, want %q", i, got.Member, want[i])
			}
		}
	})

	t.Run("ZRangeByScores concatenates disjoint ranges in order", func(t *testing.T) {
		store := NewStore()
		entries := make([]ZSetEntry, 0, 10)
		for i := 0; i < 10; i++ {
			entries = append(entries, ZSetEntry{Member: []byte{'m', byte('0' + i)}, Score: float64(i)})
		}
		if _, err := store.ZAdd(nil, "leaders", entries); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}

		values, err := store.ZRangeByScores("leaders",
			ScoreRange{Min: math.Inf(-1), Max: 2, MaxExclusive: true},
			ScoreRange{Min: 5, Max: 6},
			ScoreRange{Min: 9, Max: math.Inf(1)},
		)
		if err != nil {
			t.Fatalf("ZRangeByScores() error = %v", err)
		}
		want := []float64{0, 1, 5, 6, 9}
		if len(values) != len(want) {
			t.Fatalf("len(ZRangeByScores()) = %d, want %d", len(values), len(want))
		}
		for i, got := range values {
			if got.Score != want[i] {
				t.Fatalf("ZRangeByScores()[%d].Score = %v, want %v", i, got.Score, want[i])
			}
		}
	})

	t.Run("ZRangeByScores returns empty for missing key", func(t *testing.T) {
		store := NewStore()

		values, err := store.ZRangeByScores("missing", ScoreRange{Min: math.Inf(-1), Max: math.Inf(1)})
		if err != nil {
			t.Fatalf("ZRangeByScores() error = %v", err)
		}
		if len(values) != 0 {
			t.Fatalf("len(ZRangeByScores()) = %d, want 0", len(values))
		}
	})

	t.Run("ZRangeByScores rejects wrong value type", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "leaders", []byte("hello"), 0)

		if _, err := store.ZRangeByScores("leaders", ScoreRange{Min: 0, Max: 1}); !errors.Is(err, ErrWrongType) {
			t.Fatalf("ZRangeByScores() error = %v, want ErrWrongType", err)
		}
	})

	t.Run("ZScores returns scores across encodings", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("alpha"), Score: 1.5}}); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}

		scores, found, err := store.ZScores("leaders", [][]byte{[]byte("alpha")})
		if err != nil {
			t.Fatalf("ZScores() compact error = %v", err)
		}
		if !found[0] || scores[0] != 1.5 {
			t.Fatalf("ZScores() compact = %v, %v, want 1.5, true", scores[0], found[0])
		}

		entries := make([]ZSetEntry, 0, compactZSetMaxEntries+1)
		for i := 0; i <= compactZSetMaxEntries; i++ {
			entries = append(entries, ZSetEntry{Member: []byte{'m', byte('0' + i)}, Score: float64(i)})
		}
		if _, err := store.ZAdd(nil, "leaders", entries); err != nil {
			t.Fatalf("ZAdd() upgrade error = %v", err)
		}

		scores, found, err = store.ZScores("leaders", [][]byte{[]byte("alpha")})
		if err != nil {
			t.Fatalf("ZScores() general error = %v", err)
		}
		if !found[0] || scores[0] != 1.5 {
			t.Fatalf("ZScores() general = %v, %v, want 1.5, true", scores[0], found[0])
		}
	})

	t.Run("ZScores reports missing members and keys", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("alpha"), Score: 1}}); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}

		scores, found, err := store.ZScores("leaders", [][]byte{[]byte("alpha"), []byte("beta")})
		if err != nil {
			t.Fatalf("ZScores() error = %v", err)
		}
		if !found[0] || scores[0] != 1 {
			t.Fatalf("ZScores()[0] = %v, %v, want 1, true", scores[0], found[0])
		}
		if found[1] {
			t.Fatalf("ZScores()[1] found = true, want false")
		}

		if _, found, err := store.ZScores("missing", [][]byte{[]byte("alpha")}); err != nil || found[0] {
			t.Fatalf("ZScores() missing key = %v, %v, want false, nil", found[0], err)
		}
	})

	t.Run("ZScores rejects wrong value type", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "leaders", []byte("hello"), 0)

		if _, _, err := store.ZScores("leaders", [][]byte{[]byte("alpha")}); !errors.Is(err, ErrWrongType) {
			t.Fatalf("ZScores() error = %v, want ErrWrongType", err)
		}
	})

	t.Run("ZAdd recreates expired key", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		_ = store.Set(nil, "leaders", []byte("stale"), store.deadlineAfter(-time.Millisecond))

		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("fresh"), Score: 1}})
		if err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}
		if added != 1 {
			t.Fatalf("ZAdd() added = %d, want 1", added)
		}

		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() error = %v", err)
		}
		if len(values) != 1 || string(values[0].Member) != "fresh" {
			t.Fatalf("ZRange() = %#v, want fresh member", values)
		}
	})

	t.Run("Small sorted set uses compact encoding across commands and snapshots", func(t *testing.T) {
		store := NewStore()
		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{
			{Member: []byte("beta"), Score: 2},
			{Member: []byte("alpha"), Score: 1},
			{Member: []byte("aardvark"), Score: 2},
		})
		if err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}
		if added != 3 {
			t.Fatalf("ZAdd() added = %d, want 3", added)
		}
		if got := store.encodingForTest("leaders"); got != "zset:compact" {
			t.Fatalf("encodingForTest(leaders) = %q, want zset:compact", got)
		}

		added, err = store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("beta"), Score: 0.5}})
		if err != nil || added != 0 {
			t.Fatalf("ZAdd() update = (%d, %v), want (0, nil)", added, err)
		}
		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() error = %v", err)
		}
		want := []string{"beta", "alpha", "aardvark"}
		for i, value := range values {
			if value.Member != want[i] {
				t.Fatalf("ZRange()[%d].Member = %q, want %q", i, value.Member, want[i])
			}
		}

		if stats := store.Image(nil).Stats(); stats.TotalKeys != 1 || stats.ExportedKeys != 1 {
			t.Fatalf("Image().Stats() = %+v, want total/exported 1", stats)
		}
		assertRecreationCommands(t, store, "ZADD leaders 0.5 beta 1 alpha 2 aardvark")
	})

	t.Run("Sorted set creation chooses compact encoding by distinct members", func(t *testing.T) {
		store := NewStore()
		entries := make([]ZSetEntry, compactZSetMaxEntries+1)
		for i := range entries {
			entries[i] = ZSetEntry{Member: []byte("same"), Score: float64(i)}
		}

		if _, err := store.ZAdd(nil, "leaders", entries); err != nil {
			t.Fatalf("ZAdd() error = %v", err)
		}
		if got := store.encodingForTest("leaders"); got != "zset:compact" {
			t.Fatalf("encodingForTest(leaders) = %q, want zset:compact", got)
		}
	})

	t.Run("Compact sorted set upgrades when member count exceeds threshold", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		for i := 0; i < compactZSetMaxEntries; i++ {
			member := fmt.Appendf(nil, "m%d", i)
			if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: member, Score: float64(i)}}); err != nil {
				t.Fatalf("ZAdd() seed error = %v", err)
			}
		}
		expiresAt := store.deadlineAfter(time.Hour)
		if ok := store.expireKeyForTest("leaders", expiresAt); !ok {
			t.Fatal("expireKeyForTest() ok = false, want true")
		}

		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("overflow"), Score: 99}})
		if err != nil || added != 1 {
			t.Fatalf("ZAdd() overflow = (%d, %v), want (1, nil)", added, err)
		}
		if got := store.encodingForTest("leaders"); got != "zset:general" {
			t.Fatalf("encodingForTest(leaders) = %q, want zset:general", got)
		}
		if got := store.expiresAtForTest("leaders"); got != expiresAt {
			t.Fatalf("upgraded zset expires at %d, want %d", got, expiresAt)
		}
		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() after upgrade error = %v", err)
		}
		if len(values) != compactZSetMaxEntries+1 || values[len(values)-1].Member != "overflow" {
			t.Fatalf("ZRange() after upgrade = %#v, want preserved members plus overflow", values)
		}
	})

	t.Run("Compact sorted set upgrades when member length exceeds threshold", func(t *testing.T) {
		store := NewStore()
		if _, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: []byte("short"), Score: 1}}); err != nil {
			t.Fatalf("ZAdd() seed error = %v", err)
		}
		longMember := make([]byte, compactZSetMaxMemberLen+1)
		for i := range longMember {
			longMember[i] = 'x'
		}

		added, err := store.ZAdd(nil, "leaders", []ZSetEntry{{Member: longMember, Score: 2}})
		if err != nil || added != 1 {
			t.Fatalf("ZAdd() long member = (%d, %v), want (1, nil)", added, err)
		}
		if got := store.encodingForTest("leaders"); got != "zset:general" {
			t.Fatalf("encodingForTest(leaders) = %q, want zset:general", got)
		}
		values, err := store.ZRange("leaders", 0, -1)
		if err != nil {
			t.Fatalf("ZRange() after long member error = %v", err)
		}
		if len(values) != 2 || values[1].Member != string(longMember) {
			t.Fatalf("ZRange() after long member = %#v, want long member preserved", values)
		}
	})
}

func keysInDistinctShards(t *testing.T, store *Store, count int) []string {
	t.Helper()
	if count <= 0 {
		t.Fatal("keysInDistinctShards() count must be positive")
	}
	if count > len(store.shards) {
		t.Fatalf("keysInDistinctShards() count = %d, want <= shard count %d", count, len(store.shards))
	}

	keys := make([]string, 0, count)
	seen := make(map[int]struct{}, count)
	for i := 0; len(keys) < count; i++ {
		key := fmt.Sprintf("shard-key-%d", i)
		shardID := store.shardIndex(key)
		if _, ok := seen[shardID]; ok {
			continue
		}

		seen[shardID] = struct{}{}
		keys = append(keys, key)
	}

	return keys
}

func TestStoreStreamBehavior(t *testing.T) {
	t.Run("XAdd and XRead preserve append order and field values", func(t *testing.T) {
		store := NewStore()

		firstID, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("type"), []byte("start")})
		if err != nil {
			t.Fatalf("XAdd() first error = %v", err)
		}
		if firstID != "1-0" {
			t.Fatalf("XAdd() first ID = %q, want %q", firstID, "1-0")
		}

		secondID, err := store.XAdd(nil, "events", "2-0", [][]byte{[]byte("type"), []byte("finish"), []byte("user"), []byte("42")})
		if err != nil {
			t.Fatalf("XAdd() second error = %v", err)
		}
		if secondID != "2-0" {
			t.Fatalf("XAdd() second ID = %q, want %q", secondID, "2-0")
		}

		entries, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}
		if len(entries) != 2 {
			t.Fatalf("len(XRead()) = %d, want 2", len(entries))
		}
		if entries[0].ID != "1-0" || entries[1].ID != "2-0" {
			t.Fatalf("XRead() IDs = [%q, %q], want [%q, %q]", entries[0].ID, entries[1].ID, "1-0", "2-0")
		}
		if got := string(entries[1].Values[0]); got != "type" {
			t.Fatalf("entries[1].Values[0] = %q, want %q", got, "type")
		}
		if got := string(entries[1].Values[1]); got != "finish" {
			t.Fatalf("entries[1].Values[1] = %q, want %q", got, "finish")
		}
		if got := string(entries[1].Values[2]); got != "user" {
			t.Fatalf("entries[1].Values[2] = %q, want %q", got, "user")
		}
		if got := string(entries[1].Values[3]); got != "42" {
			t.Fatalf("entries[1].Values[3] = %q, want %q", got, "42")
		}
	})

	t.Run("XAdd auto generated IDs increment sequence in same millisecond", func(t *testing.T) {
		stream := newStream()

		firstID, err := stream.add("*", [][]byte{[]byte("field"), []byte("one")}, 100)
		if err != nil {
			t.Fatalf("stream.add() first error = %v", err)
		}
		secondID, err := stream.add("*", [][]byte{[]byte("field"), []byte("two")}, 100)
		if err != nil {
			t.Fatalf("stream.add() second error = %v", err)
		}
		thirdID, err := stream.add("*", [][]byte{[]byte("field"), []byte("three")}, 101)
		if err != nil {
			t.Fatalf("stream.add() third error = %v", err)
		}

		if firstID != "100-0" {
			t.Fatalf("first auto ID = %q, want %q", firstID, "100-0")
		}
		if secondID != "100-1" {
			t.Fatalf("second auto ID = %q, want %q", secondID, "100-1")
		}
		if thirdID != "101-0" {
			t.Fatalf("third auto ID = %q, want %q", thirdID, "101-0")
		}
	})

	t.Run("XRead supports dollar special ID and bare millisecond IDs", func(t *testing.T) {
		store := NewStore()
		if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("one")}); err != nil {
			t.Fatalf("XAdd() first error = %v", err)
		}
		if _, err := store.XAdd(nil, "events", "2-0", [][]byte{[]byte("field"), []byte("two")}); err != nil {
			t.Fatalf("XAdd() second error = %v", err)
		}

		entries, err := store.XRead("events", "$")
		if err != nil {
			t.Fatalf("XRead($) error = %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("len(XRead($)) = %d, want 0", len(entries))
		}

		entries, err = store.XRead("events", "1")
		if err != nil {
			t.Fatalf("XRead(1) error = %v", err)
		}
		if len(entries) != 1 || entries[0].ID != "2-0" {
			t.Fatalf("XRead(1) = %#v, want one entry with ID 2-0", entries)
		}
	})

	t.Run("XAdd rejects malformed or non monotonic IDs", func(t *testing.T) {
		store := NewStore()

		if _, err := store.XAdd(nil, "events", "not-an-id", [][]byte{[]byte("field"), []byte("value")}); !errors.Is(err, ErrInvalidStreamID) {
			t.Fatalf("XAdd() invalid ID error = %v, want ErrInvalidStreamID", err)
		}
		if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
			t.Fatalf("XAdd() initial error = %v", err)
		}
		if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); !errors.Is(err, ErrStreamIDTooSmall) {
			t.Fatalf("XAdd() non monotonic error = %v, want ErrStreamIDTooSmall", err)
		}
	})

	t.Run("XRead rejects wrong value type", func(t *testing.T) {
		store := NewStore()
		_ = store.Set(nil, "events", []byte("plain"), 0)

		if _, err := store.XRead("events", "0-0"); !errors.Is(err, ErrWrongType) {
			t.Fatalf("XRead() error = %v, want ErrWrongType", err)
		}
	})

	t.Run("XAdd recreates expired stream key", func(t *testing.T) {
		store, _ := newStoreWithManualClock()
		if _, err := store.XAdd(nil, "events", "9-0", [][]byte{[]byte("old"), []byte("entry")}); err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}
		store.expireKeyForTest("events", store.deadlineAfter(-time.Millisecond))

		id, err := store.XAdd(nil, "events", "5-0", [][]byte{[]byte("field"), []byte("value")})
		if err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}
		if id != "5-0" {
			t.Fatalf("XAdd() ID = %q, want %q", id, "5-0")
		}

		entries, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}
		if len(entries) != 1 || entries[0].ID != "5-0" {
			t.Fatalf("XRead() = %#v, want single fresh entry", entries)
		}
	})

	t.Run("concurrent XAdd keeps stream IDs strictly increasing", func(t *testing.T) {
		store := NewStore()

		const writers = 32
		var wg sync.WaitGroup
		ids := make(chan string, writers)
		errs := make(chan error, writers)

		for i := 0; i < writers; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				id, err := store.XAdd(nil, "events", "*", [][]byte{[]byte("writer"), []byte(strconv.Itoa(i))})
				if err != nil {
					errs <- err
					return
				}
				ids <- id
			}()
		}

		wg.Wait()
		close(ids)
		close(errs)

		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent XAdd() error = %v", err)
			}
		}

		seen := map[string]struct{}{}
		for id := range ids {
			if _, ok := seen[id]; ok {
				t.Fatalf("duplicate ID generated: %q", id)
			}
			seen[id] = struct{}{}
		}

		entries, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}
		if len(entries) != writers {
			t.Fatalf("len(XRead()) = %d, want %d", len(entries), writers)
		}

		last := streamID{}
		for i, entry := range entries {
			current, err := parseStreamAddID(entry.ID)
			if err != nil {
				t.Fatalf("parseStreamAddID(%q) error = %v", entry.ID, err)
			}
			if i > 0 && compareStreamIDs(current, last) <= 0 {
				t.Fatalf("entry ID %q is not greater than previous ID %q", entry.ID, last.String())
			}
			last = current
		}
	})

	t.Run("concurrent XAdd and XRead do not race", func(t *testing.T) {
		store := NewStore()

		var wg sync.WaitGroup
		start := make(chan struct{})
		errCh := make(chan error, 2)

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 128; i++ {
				if _, err := store.XAdd(nil, "events", "*", [][]byte{[]byte("field"), []byte(strconv.Itoa(i))}); err != nil {
					errCh <- err
					return
				}
			}
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 128; i++ {
				if _, err := store.XRead("events", "0-0"); err != nil {
					errCh <- err
					return
				}
			}
		}()

		close(start)
		wg.Wait()
		close(errCh)

		for err := range errCh {
			if err != nil {
				t.Fatalf("concurrent stream access error = %v", err)
			}
		}
	})

	t.Run("XAdd copies caller provided values", func(t *testing.T) {
		store := NewStore()
		payload := [][]byte{[]byte("field"), []byte("value")}

		if _, err := store.XAdd(nil, "events", "1-0", payload); err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}
		payload[0][0] = 'F'
		payload[1][0] = 'V'

		entries, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}
		if got := string(entries[0].Values[0]); got != "field" {
			t.Fatalf("entries[0].Values[0] = %q, want %q", got, "field")
		}
		if got := string(entries[0].Values[1]); got != "value" {
			t.Fatalf("entries[0].Values[1] = %q, want %q", got, "value")
		}
	})

	t.Run("XRead returns defensive copies", func(t *testing.T) {
		store := NewStore()
		if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}

		entries, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}

		entries[0].Values[0][0] = 'F'
		entries[0].Values[1] = []byte("changed")

		again, err := store.XRead("events", "0-0")
		if err != nil {
			t.Fatalf("second XRead() error = %v", err)
		}
		if got := string(again[0].Values[0]); got != "field" {
			t.Fatalf("second XRead()[0].Values[0] = %q, want %q", got, "field")
		}
		if got := string(again[0].Values[1]); got != "value" {
			t.Fatalf("second XRead()[0].Values[1] = %q, want %q", got, "value")
		}
	})

	t.Run("XRead returns empty for missing stream", func(t *testing.T) {
		store := NewStore()

		entries, err := store.XRead("missing", "0-0")
		if err != nil {
			t.Fatalf("XRead() error = %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("len(XRead()) = %d, want 0", len(entries))
		}
	})

	t.Run("XRead rejects malformed IDs", func(t *testing.T) {
		store := NewStore()
		if _, err := store.XAdd(nil, "events", "1-0", [][]byte{[]byte("field"), []byte("value")}); err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}

		_, err := store.XRead("events", "bad-id")
		if !errors.Is(err, ErrInvalidStreamID) {
			t.Fatalf("XRead() error = %v, want ErrInvalidStreamID", err)
		}
	})

	t.Run("XAdd returns full millisecond sequence IDs", func(t *testing.T) {
		store := NewStore()
		id, err := store.XAdd(nil, "events", "*", [][]byte{[]byte("field"), []byte("value")})
		if err != nil {
			t.Fatalf("XAdd() error = %v", err)
		}
		if parts := strings.Split(id, "-"); len(parts) != 2 {
			t.Fatalf("generated ID = %q, want <milliseconds>-<sequence>", id)
		}
	})
}

// TestImageCopiesValuesIntactAcrossArenaChunks images values of every
// size around the arena's chunk boundaries and checks each comes back byte for
// byte, and that entries do not share room to grow into one another.
func TestImageCopiesValuesIntactAcrossArenaChunks(t *testing.T) {
	sizes := []int{0, 1, 7, snapshotArenaMinChunk - 1, snapshotArenaMinChunk, snapshotArenaMinChunk + 1, 3000, 9000, 70_000, snapshotArenaMaxChunk - 1, snapshotArenaMaxChunk, snapshotArenaMaxChunk + 1, 2*snapshotArenaMaxChunk + 5}

	store := NewStore()
	want := make(map[string][]byte)
	for round := 0; round < 3; round++ {
		for _, size := range sizes {
			key := fmt.Sprintf("k-%d-%d", round, size)
			value := make([]byte, size)
			for i := range value {
				value[i] = byte(i*31 + size + round)
			}
			want[key] = value
			if err := store.Set(nil, key, value, 0); err != nil {
				t.Fatalf("Set(%s) error = %v", key, err)
			}
		}
	}
	if _, err := store.RightPush(nil, "list", [][]byte{[]byte("a"), make([]byte, 5000), []byte("c")}); err != nil {
		t.Fatalf("RightPush() error = %v", err)
	}

	seen := 0
	_, err := store.Image(nil).Recreate(func(args [][]byte) error {
		key, value := string(args[1]), args[2]
		if key == "list" {
			if len(args) != 5 || string(args[2]) != "a" || len(args[3]) != 5000 || string(args[4]) != "c" {
				t.Fatalf("list command carries %d values, want the three pushed", len(args)-2)
			}
			return nil
		}
		expected, ok := want[key]
		if !ok {
			t.Fatalf("the image has unexpected key %q", key)
		}
		seen++
		if !bytes.Equal(value, expected) {
			t.Fatalf("value of %q differs from what was stored (%d bytes, want %d)", key, len(value), len(expected))
		}
		if cap(value) != len(value) {
			t.Fatalf("value of %q has spare capacity %d, so appending to it would overwrite a neighbour", key, cap(value)-len(value))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Recreate() error = %v", err)
	}
	if seen != len(want) {
		t.Fatalf("the image has %d string keys, want %d", seen, len(want))
	}
}

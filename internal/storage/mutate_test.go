package storage

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// shrinkingWrite is a Store operation that goes through mutateKey.
type shrinkingWrite struct {
	name string
	// setup stores a value of the kind the write works on, with three values,
	// fields or members, at key.
	setup func(s *Store, key string) error
	// write runs the operation on key, which it leaves holding at least one
	// value unless it deletes the key, and reports whether it found a value to
	// work on.
	write func(s *Store, key string) (found bool, err error)
	// anyKind is set for a write that accepts a value of every kind.
	anyKind bool
	// deletes is set for a write that removes the key whatever it holds.
	deletes bool
}

func shrinkingWrites() []shrinkingWrite {
	a, b, c := []byte("a"), []byte("b"), []byte("c")
	list := func(s *Store, key string) error { _, err := s.RightPush(nil, key, [][]byte{a, b, c}); return err }
	hash := func(s *Store, key string) error {
		_, err := s.HSet(nil, key, []HashFieldValue{{Field: "f1", Value: a}, {Field: "f2", Value: b}, {Field: "f3", Value: c}})
		return err
	}
	set := func(s *Store, key string) error { _, err := s.SAdd(nil, key, [][]byte{a, b, c}); return err }

	return []shrinkingWrite{
		{name: "LPOP", setup: list, write: func(s *Store, key string) (bool, error) {
			_, ok, err := s.LeftPop(nil, key)
			return ok, err
		}},
		{name: "RPOP", setup: list, write: func(s *Store, key string) (bool, error) {
			_, ok, err := s.RightPop(nil, key)
			return ok, err
		}},
		{name: "LPOP with a count", setup: list, write: func(s *Store, key string) (bool, error) {
			_, ok, err := s.LeftPopN(nil, key, 2)
			return ok, err
		}},
		{name: "RPOP with a count", setup: list, write: func(s *Store, key string) (bool, error) {
			_, ok, err := s.RightPopN(nil, key, 2)
			return ok, err
		}},
		{name: "HDEL", setup: hash, write: func(s *Store, key string) (bool, error) {
			removed, err := s.HDel(nil, key, []string{"f1"})
			return removed > 0, err
		}},
		{name: "SREM", setup: set, write: func(s *Store, key string) (bool, error) {
			removed, err := s.SRem(nil, key, [][]byte{a})
			return removed > 0, err
		}},
		{name: "DEL", setup: list, anyKind: true, deletes: true, write: func(s *Store, key string) (bool, error) {
			return s.Delete(nil, key), nil
		}},
		{name: "DEL of several keys", setup: list, anyKind: true, deletes: true, write: func(s *Store, key string) (bool, error) {
			// The other key is absent and lives on key's shard, so the write
			// needs no shard lock but key's own.
			return len(s.DeleteMany(nil, []string{key, anotherKeyOnShardOf(s, key)})) > 0, nil
		}},
	}
}

// anotherKeyOnShardOf returns a key other than key that the store places on
// key's shard.
func anotherKeyOnShardOf(store *Store, key string) string {
	index := store.shardIndex(key)
	for i := 0; ; i++ {
		if candidate := "other" + strconv.Itoa(i); store.shardIndex(candidate) == index {
			return candidate
		}
	}
}

// growingWrite is a growing Store operation: one that goes through mutateKey
// as mayGrow, or a write of a string through replaceKey or mutateString.
type growingWrite struct {
	name string
	// setup stores a value of the kind the write works on at key.
	setup func(s *Store, key string) error
	// write runs the operation on key, which it grows unless sameSize is set,
	// and returns its reply as text with the keys it evicted.
	write func(s *Store, key string) (reply string, evicted []string, err error)
	// onString is set for a write that works on a string.
	onString bool
	// anyKind is set for a write that replaces a value of every kind.
	anyKind bool
	// sameSize is set for a write that leaves an existing key's size as it was,
	// which therefore needs no room.
	sameSize bool
}

func growingWrites() []growingWrite {
	bulks := func(items ...string) [][]byte {
		out := make([][]byte, len(items))
		for i, item := range items {
			out[i] = []byte(item)
		}
		return out
	}
	long := strings.Repeat("l", compactHashMaxStringSize+1) // too long for a compact hash or sorted set
	// reply runs a write with a Changes that keeps the keys it evicted.
	reply := func(write func(changes Changes) (int64, error)) (string, []string, error) {
		var evicted evictedKeys
		n, err := write(&evicted)
		return strconv.FormatInt(n, 10), evicted, err
	}

	rpush := func(items ...string) func(*Store, string) error {
		return func(s *Store, key string) error { _, err := s.RightPush(nil, key, bulks(items...)); return err }
	}
	hset := func(pairs ...string) func(*Store, string) error {
		return func(s *Store, key string) error {
			fields := make([]HashFieldValue, 0, len(pairs)/2)
			for i := 0; i < len(pairs); i += 2 {
				fields = append(fields, HashFieldValue{Field: pairs[i], Value: []byte(pairs[i+1])})
			}
			_, err := s.HSet(nil, key, fields)
			return err
		}
	}
	sadd := func(members ...string) func(*Store, string) error {
		return func(s *Store, key string) error { _, err := s.SAdd(nil, key, bulks(members...)); return err }
	}
	zadd := func(members ...string) func(*Store, string) error {
		return func(s *Store, key string) error {
			entries := make([]ZSetEntry, len(members))
			for i, member := range members {
				entries[i] = ZSetEntry{Member: []byte(member), Score: float64(i)}
			}
			_, err := s.ZAdd(nil, key, entries)
			return err
		}
	}
	// then runs setups in turn, so that a row can shape a value with a
	// shrinking write after creating it.
	then := func(setups ...func(*Store, string) error) func(*Store, string) error {
		return func(s *Store, key string) error {
			for _, setup := range setups {
				if err := setup(s, key); err != nil {
					return err
				}
			}
			return nil
		}
	}
	lpop := func(s *Store, key string) error { _, _, err := s.LeftPop(nil, key); return err }
	rpop := func(s *Store, key string) error { _, _, err := s.RightPop(nil, key); return err }
	tenFields := make([]string, 0, 20)  // more fields than a compact hash holds
	tenMembers := make([]string, 0, 10) // more members than a compact sorted set holds
	for i := 0; i < 10; i++ {
		tenFields = append(tenFields, "f"+strconv.Itoa(i), "v")
		tenMembers = append(tenMembers, "m"+strconv.Itoa(i))
	}

	lpushX := func(s *Store, key string) (string, []string, error) {
		return reply(func(c Changes) (int64, error) { return s.LeftPush(c, key, bulks("x")) })
	}
	rpushX := func(s *Store, key string) (string, []string, error) {
		return reply(func(c Changes) (int64, error) { return s.RightPush(c, key, bulks("x")) })
	}
	hsetX := func(field, value string) func(*Store, string) (string, []string, error) {
		return func(s *Store, key string) (string, []string, error) {
			return reply(func(c Changes) (int64, error) {
				return s.HSet(c, key, []HashFieldValue{{Field: field, Value: []byte(value)}})
			})
		}
	}
	saddX := func(member string) func(*Store, string) (string, []string, error) {
		return func(s *Store, key string) (string, []string, error) {
			return reply(func(c Changes) (int64, error) { return s.SAdd(c, key, bulks(member)) })
		}
	}
	zaddX := func(member string) func(*Store, string) (string, []string, error) {
		return func(s *Store, key string) (string, []string, error) {
			return reply(func(c Changes) (int64, error) {
				return s.ZAdd(c, key, []ZSetEntry{{Member: []byte(member), Score: 0.5}})
			})
		}
	}
	set := func(value string) func(*Store, string) error {
		return func(s *Store, key string) error { return s.Set(nil, key, []byte(value), 0) }
	}
	setX := func(value string) func(*Store, string) (string, []string, error) {
		return func(s *Store, key string) (string, []string, error) {
			var evicted evictedKeys
			err := s.Set(&evicted, key, []byte(value), 0)
			return "OK", evicted, err
		}
	}
	incr := func(s *Store, key string) (string, []string, error) {
		return reply(func(c Changes) (int64, error) {
			result, err := s.Increment(c, key)
			return result.Value, err
		})
	}
	setbit := func(offset, bit int64) func(*Store, string) (string, []string, error) {
		return func(s *Store, key string) (string, []string, error) {
			return reply(func(c Changes) (int64, error) {
				result, err := s.SetBit(c, key, offset, bit, AllowCreate)
				return result.Value, err
			})
		}
	}
	pfadd := func(elements ...string) func(*Store, string) error {
		return func(s *Store, key string) error {
			_, err := s.PFAdd(nil, key, bulks(elements...), AllowCreate)
			return err
		}
	}
	pfaddX := func(s *Store, key string) (string, []string, error) {
		return reply(func(c Changes) (int64, error) {
			result, err := s.PFAdd(c, key, bulks("x"), AllowCreate)
			return result.Value, err
		})
	}

	return []growingWrite{
		{name: "LPUSH", setup: rpush("a", "b", "c"), write: lpushX},
		{name: "LPUSH into the dead slots ahead of a list", setup: then(rpush("a", "b", "c", "d"), lpop, lpop), write: lpushX},
		{name: "RPUSH", setup: rpush("a", "b", "c"), write: rpushX},
		{name: "RPUSH into the spare room behind a list", setup: then(rpush("a", "b", "c", "d"), rpop), write: rpushX},
		{name: "HSET of a new field on a compact hash", setup: hset("f1", "a", "f2", "b"), write: hsetX("f3", "x")},
		{name: "HSET of a longer value on a compact hash", setup: hset("f1", "a", "f2", "b"), write: hsetX("f1", "xxxx")},
		{name: "HSET that turns a compact hash into a table", setup: hset("f1", "a"), write: hsetX("f2", long)},
		{name: "HSET of a new field on a hash table", setup: hset(tenFields...), write: hsetX("f99", "x")},
		{name: "SADD to an integer set", setup: sadd("1", "2", "3"), write: saddX("4")},
		{name: "SADD that turns an integer set into a hash set", setup: sadd("1", "2", "3"), write: saddX("x")},
		{name: "SADD to a hash set", setup: sadd("a", "b", "c"), write: saddX("x")},
		{name: "ZADD to a compact sorted set", setup: zadd("a", "b"), write: zaddX("x")},
		{name: "ZADD that turns a compact sorted set into a skip list", setup: zadd("a"), write: zaddX(long)},
		{name: "ZADD to a skip-list sorted set", setup: zadd(tenMembers...), write: zaddX("x")},
		{
			name: "XADD",
			setup: func(s *Store, key string) error {
				_, err := s.XAdd(nil, key, "1-1", bulks("f", "v"))
				return err
			},
			write: func(s *Store, key string) (string, []string, error) {
				var evicted evictedKeys
				id, err := s.XAdd(&evicted, key, "2-1", bulks("f", "x"))
				return id, evicted, err
			},
		},
		{name: "SET of a longer value", setup: set("abc"), write: setX("abcdef"), onString: true, anyKind: true},
		{name: "INCR that adds a digit", setup: set("9"), write: incr, onString: true},
		{name: "INCR of the same length", setup: set("11"), write: incr, onString: true, sameSize: true},
		{name: "SETBIT past the end", setup: set("a"), write: setbit(64, 1), onString: true},
		{name: "SETBIT within the string", setup: set("a"), write: setbit(7, 0), onString: true, sameSize: true},
		{name: "PFADD", setup: pfadd("a", "b"), write: pfaddX, onString: true, sameSize: true},
	}
}

// describeValueForTest renders the value stored at key, with its encoding and
// TTL deadline, so that two values can be compared as text.
func describeValueForTest(store *Store, key string) string {
	shard := store.shardForKey(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	v := shard.data[key]
	if v == nil {
		return "absent"
	}
	var b strings.Builder
	kind := kindNames[v.kind()]
	fmt.Fprintf(&b, "%s, expires at %d: ", kind, v.ExpiresAt)
	switch kind {
	case ValueKindString:
		fmt.Fprintf(&b, "%q", v.String)
	case ValueKindList:
		list, _ := listOf(v)
		fmt.Fprintf(&b, "%q", list.live())
	case ValueKindHash:
		hash, _ := hashOf(v)
		entries := hash.entries()
		pairs := make([]string, 0, len(entries))
		for _, entry := range entries {
			pairs = append(pairs, entry.Field+"="+string(entry.Value))
		}
		sort.Strings(pairs)
		fmt.Fprintf(&b, "compact %v %q", hash.compact != nil, pairs)
	case ValueKindSet:
		set, _ := setOf(v)
		members := set.members()
		names := make([]string, 0, len(members))
		for _, member := range members {
			names = append(names, string(member))
		}
		sort.Strings(names)
		fmt.Fprintf(&b, "integers %v %q", set.ints != nil, names)
	case ValueKindZSet:
		zset, _ := zsetOf(v)
		fmt.Fprintf(&b, "compact %v %v", zset.compact != nil, zset.rangeByRank(0, zset.len()-1))
	case ValueKindStream:
		stream, _ := streamOf(v)
		fmt.Fprintf(&b, "last ID %s", stream.lastID)
		for _, record := range stream.entries {
			fmt.Fprintf(&b, ", %s %q", record.idText, record.values)
		}
	}
	return b.String()
}

// requireExactUsedMemory fails the test when the store accounts for memory and
// its counter differs from a fresh measurement of the keyspace.
func requireExactUsedMemory(t *testing.T, store *Store) {
	t.Helper()
	if !store.maxMemoryEnabled() {
		return
	}
	if used, want := store.UsedMemory(), recountUsedMemory(store); used != want {
		t.Fatalf("UsedMemory() = %d, recount = %d", used, want)
	}
}

func TestAWriteToAnExpiredKeySeesNoValue(t *testing.T) {
	const key = "k"
	for _, w := range shrinkingWrites() {
		w := w
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", w.name, maxMemory), func(t *testing.T) {
				store, clock := newStoreWithManualClock()
				if maxMemory {
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}
				if err := w.setup(store, key); err != nil {
					t.Fatalf("setup error = %v", err)
				}
				expireForTest(store, clock, key)

				found, err := w.write(store, key)
				if err != nil {
					t.Fatalf("%s error = %v", w.name, err)
				}
				if found {
					t.Fatalf("%s found a value under a key whose TTL had passed", w.name)
				}
				if store.holdsKeyForTest(key) {
					t.Fatalf("%s left the expired key stored", w.name)
				}
				requireExactUsedMemory(t, store)
			})
		}
	}

	// A growing write to a key whose TTL has passed must do what it does to a
	// key that was never written: reply the same and leave the same value, with
	// no TTL.
	for _, w := range growingWrites() {
		w := w
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", w.name, maxMemory), func(t *testing.T) {
				fresh, _ := newStoreWithManualClock()
				store, clock := newStoreWithManualClock()
				if maxMemory {
					fresh.ConfigureMaxMemory(nil, 1<<30, 16)
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}
				if err := w.setup(store, key); err != nil {
					t.Fatalf("setup error = %v", err)
				}
				expireForTest(store, clock, key)

				want, _, err := w.write(fresh, key)
				if err != nil {
					t.Fatalf("%s on a new key error = %v", w.name, err)
				}
				got, _, err := w.write(store, key)
				if err != nil {
					t.Fatalf("%s error = %v", w.name, err)
				}
				if got != want {
					t.Fatalf("%s on an expired key replied %s, want %s as on a new key", w.name, got, want)
				}
				if got, want := describeValueForTest(store, key), describeValueForTest(fresh, key); got != want {
					t.Fatalf("%s on an expired key left %s, want %s as on a new key", w.name, got, want)
				}
				requireExactUsedMemory(t, store)
			})
		}
	}
}

func TestAWriteToAKeyOfAnotherKindChangesNothing(t *testing.T) {
	const key = "k"
	type write struct {
		name string
		run  func(s *Store, key string) error
	}
	var writes []write
	for _, w := range shrinkingWrites() {
		if w.anyKind {
			continue
		}
		w := w
		writes = append(writes, write{name: w.name, run: func(s *Store, key string) error { _, err := w.write(s, key); return err }})
	}
	var onString []write
	for _, w := range growingWrites() {
		if w.anyKind {
			continue
		}
		w := w
		run := write{name: w.name, run: func(s *Store, key string) error { _, _, err := w.write(s, key); return err }}
		if w.onString {
			onString = append(onString, run)
		} else {
			writes = append(writes, run)
		}
	}

	check := func(t *testing.T, w write, setup func(*Store) error) {
		t.Helper()
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", w.name, maxMemory), func(t *testing.T) {
				store, clock := newStoreWithManualClock()
				if maxMemory {
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}
				if err := setup(store); err != nil {
					t.Fatalf("setup error = %v", err)
				}
				before := store.valueObjectForTest(key)
				described := describeValueForTest(store, key)
				stampedAt := store.lastAccessedAtForTest(key)
				clock.advance(time.Millisecond)

				if err := w.run(store, key); !errors.Is(err, ErrWrongType) {
					t.Fatalf("%s on %s error = %v, want ErrWrongType", w.name, described, err)
				}
				if after := store.valueObjectForTest(key); after != before || describeValueForTest(store, key) != described {
					t.Fatalf("%s left %s under the key, want %s unchanged", w.name, describeValueForTest(store, key), described)
				}
				if got := store.lastAccessedAtForTest(key); got != stampedAt {
					t.Fatalf("%s stamped its key at %d, want it left at %d", w.name, got, stampedAt)
				}
				requireExactUsedMemory(t, store)
			})
		}
	}
	for _, w := range writes {
		check(t, w, func(s *Store) error { err := s.Set(nil, key, []byte("text"), 0); return err })
	}
	for _, w := range onString {
		check(t, w, func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{[]byte("a")}); return err })
	}
}

func TestAnEmptiedCollectionIsDeletedAndAnEmptyStringIsKept(t *testing.T) {
	const key = "k"
	a, b := []byte("a"), []byte("b")
	tenFields := make([]HashFieldValue, 10) // more than a compact hash holds
	tenNames := make([]string, len(tenFields))
	for i := range tenFields {
		tenNames[i] = "f" + strconv.Itoa(i)
		tenFields[i] = HashFieldValue{Field: tenNames[i], Value: a}
	}
	unchanged := func(cur *ValueObject, _ int64) (*ValueObject, struct{}, error) { return cur, struct{}{}, nil }

	tests := []struct {
		name  string
		setup func(*Store) error
		write func(*Store) error
		kept  bool
	}{
		{
			name:  "LPOP of the last value",
			setup: func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a}); return err },
			write: func(s *Store) error { _, _, err := s.LeftPop(nil, key); return err },
		},
		{
			name:  "RPOP of the last value",
			setup: func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a}); return err },
			write: func(s *Store) error { _, _, err := s.RightPop(nil, key); return err },
		},
		{
			name:  "LPOP with a count past the end",
			setup: func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a, b}); return err },
			write: func(s *Store) error { _, _, err := s.LeftPopN(nil, key, 5); return err },
		},
		{
			name:  "RPOP with a count of the list's length",
			setup: func(s *Store) error { _, err := s.RightPush(nil, key, [][]byte{a, b}); return err },
			write: func(s *Store) error { _, _, err := s.RightPopN(nil, key, 2); return err },
		},
		{
			name: "HDEL of every field of a compact hash",
			setup: func(s *Store) error {
				_, err := s.HSet(nil, key, []HashFieldValue{{Field: "f1", Value: a}, {Field: "f2", Value: b}})
				return err
			},
			write: func(s *Store) error { _, err := s.HDel(nil, key, []string{"f1", "f2"}); return err },
		},
		{
			name:  "HDEL of every field of a hash table",
			setup: func(s *Store) error { _, err := s.HSet(nil, key, tenFields); return err },
			write: func(s *Store) error { _, err := s.HDel(nil, key, tenNames); return err },
		},
		{
			name:  "SREM of every member of an integer set",
			setup: func(s *Store) error { _, err := s.SAdd(nil, key, [][]byte{[]byte("1"), []byte("2")}); return err },
			write: func(s *Store) error { _, err := s.SRem(nil, key, [][]byte{[]byte("1"), []byte("2")}); return err },
		},
		{
			name:  "SREM of every member of a hash set",
			setup: func(s *Store) error { _, err := s.SAdd(nil, key, [][]byte{a, b}); return err },
			write: func(s *Store) error { _, err := s.SRem(nil, key, [][]byte{a, b}); return err },
		},
		{
			// No command removes a sorted-set member yet, so this stores an empty
			// sorted set and runs a mutation that leaves it as it is.
			name: "a mutation of an empty sorted set",
			setup: func(s *Store) error {
				s.setValueObjectForTest(key, newKindValue(ValueObject{}, newZSetValueForEntries(nil)))
				return nil
			},
			write: func(s *Store) error {
				_, err := mutateKey(s, nil, key, kindZSet, shrinks, unchanged)
				return err
			},
		},
		{
			name:  "a mutation that empties a string",
			setup: func(s *Store) error { err := s.Set(nil, key, []byte("text"), 0); return err },
			write: func(s *Store) error {
				_, err := mutateKey(s, nil, key, kindString, shrinks, func(cur *ValueObject, _ int64) (*ValueObject, struct{}, error) {
					cur.String = cur.String[:0]
					return cur, struct{}{}, nil
				})
				return err
			},
			kept: true,
		},
	}

	for _, tt := range tests {
		tt := tt
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", tt.name, maxMemory), func(t *testing.T) {
				store, _ := newStoreWithManualClock()
				if err := tt.setup(store); err != nil {
					t.Fatalf("setup error = %v", err)
				}
				if maxMemory {
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}

				if err := tt.write(store); err != nil {
					t.Fatalf("write error = %v", err)
				}
				value := store.valueObjectForTest(key)
				if tt.kept {
					if value == nil || len(value.String) != 0 {
						t.Fatalf("the key holds %+v, want an empty string kept", value)
					}
				} else if value != nil {
					t.Fatalf("the key still holds %+v, want the emptied collection deleted", value)
				}
				requireExactUsedMemory(t, store)
			})
		}
	}
}

func TestWritesStampTheirKeyWithTheStoreClock(t *testing.T) {
	const key = "k"
	writes := shrinkingWrites()
	writes = append(writes,
		shrinkingWrite{
			name: "HDEL of a missing field",
			setup: func(s *Store, key string) error {
				_, err := s.HSet(nil, key, []HashFieldValue{{Field: "f1", Value: []byte("v")}})
				return err
			},
			write: func(s *Store, key string) (bool, error) {
				_, err := s.HDel(nil, key, []string{"missing"})
				return true, err
			},
		},
		shrinkingWrite{
			name:  "SREM of a missing member",
			setup: func(s *Store, key string) error { _, err := s.SAdd(nil, key, [][]byte{[]byte("a")}); return err },
			write: func(s *Store, key string) (bool, error) {
				_, err := s.SRem(nil, key, [][]byte{[]byte("missing")})
				return true, err
			},
		},
	)

	// stamped is a write that leaves its key holding a value; setup is nil for
	// a write to a new key.
	type stamped struct {
		name  string
		setup func(s *Store, key string) error
		run   func(s *Store, key string) error
	}
	var stampedWrites []stamped
	for _, w := range writes {
		if w.deletes {
			continue
		}
		w := w
		stampedWrites = append(stampedWrites, stamped{name: w.name, setup: w.setup, run: func(s *Store, key string) error { _, err := w.write(s, key); return err }})
	}
	for _, w := range growingWrites() {
		w := w
		run := func(s *Store, key string) error { _, _, err := w.write(s, key); return err }
		stampedWrites = append(stampedWrites,
			stamped{name: w.name, setup: w.setup, run: run},
			stamped{name: w.name + " to a new key", run: run},
		)
	}

	for _, w := range stampedWrites {
		w := w
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", w.name, maxMemory), func(t *testing.T) {
				store, clock := newStoreWithManualClock()
				if maxMemory {
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}
				if w.setup != nil {
					if err := w.setup(store, key); err != nil {
						t.Fatalf("setup error = %v", err)
					}
				}

				writtenAt := clock.advance(time.Millisecond)
				if err := w.run(store, key); err != nil {
					t.Fatalf("%s error = %v", w.name, err)
				}
				if got := store.lastAccessedAtForTest(key); got != writtenAt {
					t.Fatalf("%s stamped its key at %d, want its clock reading %d", w.name, got, writtenAt)
				}
				requireExactUsedMemory(t, store)
			})
		}
	}
}

// TestARefusedGrowingWriteLeavesTheStoredValueAsItWas pins why an accounted
// growing write edits a copy of its key's value. At the limit, with nothing else
// to evict, every growing write of every collection kind and encoding is
// refused, and the value stored under its key keeps its contents, its encoding
// and its access stamp.
func TestARefusedGrowingWriteLeavesTheStoredValueAsItWas(t *testing.T) {
	const key = "k"
	for _, w := range growingWrites() {
		if w.sameSize {
			continue
		}
		w := w
		t.Run(w.name, func(t *testing.T) {
			store, clock := newStoreWithManualClock()
			if err := w.setup(store, key); err != nil {
				t.Fatalf("setup error = %v", err)
			}
			store.ConfigureMaxMemory(nil, 1<<30, 16)
			store.ConfigureMaxMemory(nil, store.UsedMemory(), 16) // at the limit
			before := describeValueForTest(store, key)
			stampedAt := store.lastAccessedAtForTest(key)
			clock.advance(time.Millisecond)

			_, evicted, err := w.write(store, key)
			if !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("%s at the limit error = %v, want ErrMemoryLimitExceeded", w.name, err)
			}
			if len(evicted) != 0 {
				t.Fatalf("%s was refused yet reported evicting %v", w.name, evicted)
			}
			if after := describeValueForTest(store, key); after != before {
				t.Fatalf("a refused %s left %s, want %s as it was", w.name, after, before)
			}
			if got := store.lastAccessedAtForTest(key); got != stampedAt {
				t.Fatalf("a refused %s stamped its key at %d, want it left at %d", w.name, got, stampedAt)
			}
			requireExactUsedMemory(t, store)
		})
	}
}

// TestGrowingWritesEvictTheStalestKeyToMakeRoom pins the other half of the
// growth class: under maxmemory, at the limit, every growing write makes room
// for itself by evicting the stalest other key, and leaves the counter within
// the limit.
func TestGrowingWritesEvictTheStalestKeyToMakeRoom(t *testing.T) {
	const key, victim = "k", "victim"
	for _, w := range growingWrites() {
		if w.sameSize {
			continue
		}
		w := w
		t.Run(w.name, func(t *testing.T) {
			store, clock := newStoreWithManualClock()
			if err := store.Set(nil, victim, bytes.Repeat([]byte("v"), 512), 0); err != nil {
				t.Fatalf("Set(%s) error = %v", victim, err)
			}
			clock.advance(time.Millisecond) // so that the victim is the stalest key
			if err := w.setup(store, key); err != nil {
				t.Fatalf("setup error = %v", err)
			}
			store.ConfigureMaxMemory(nil, 1<<30, 16)
			limit := store.UsedMemory()
			store.ConfigureMaxMemory(nil, limit, 16)

			_, evicted, err := w.write(store, key)
			if err != nil {
				t.Fatalf("%s at the limit error = %v", w.name, err)
			}
			if len(evicted) != 1 || evicted[0] != victim {
				t.Fatalf("%s at the limit evicted %v, want [%s]", w.name, evicted, victim)
			}
			if store.holdsKeyForTest(victim) {
				t.Fatalf("%s reported evicting %s but left it stored", w.name, victim)
			}
			if used := store.UsedMemory(); used > limit {
				t.Fatalf("UsedMemory() = %d after %s, over the limit %d", used, w.name, limit)
			}
			requireExactUsedMemory(t, store)
		})
	}
}

// TestAStringEditedInPlaceLeavesWhatWasReadBeforeAsItWas pins what makes an
// in-place string edit safe: nothing read from a stored string outlives the
// shard lock. GET's reply and the snapshots that an RDB file and an AOF rewrite
// are written from each hold a copy, so an INCR, SETBIT or PFADD that edits the
// stored buffer where it lies leaves them as they were.
func TestAStringEditedInPlaceLeavesWhatWasReadBeforeAsItWas(t *testing.T) {
	const key = "k"
	tests := []struct {
		name  string
		setup func(*Store) error
		write func(*Store) error
	}{
		{
			name:  "INCR of the same length",
			setup: func(s *Store) error { err := s.Set(nil, key, []byte("11"), 0); return err },
			write: func(s *Store) error { _, err := s.Increment(nil, key); return err },
		},
		{
			name:  "SETBIT within the string",
			setup: func(s *Store) error { err := s.Set(nil, key, []byte("a"), 0); return err },
			write: func(s *Store) error { _, err := s.SetBit(nil, key, 7, 0, AllowCreate); return err },
		},
		{
			name:  "PFADD",
			setup: func(s *Store) error { _, err := s.PFAdd(nil, key, [][]byte{[]byte("a")}, AllowCreate); return err },
			write: func(s *Store) error { _, err := s.PFAdd(nil, key, [][]byte{[]byte("b")}, AllowCreate); return err },
		},
	}

	snapshotted := func(t *testing.T, store *Store) (fromStrings, fromAll []byte) {
		t.Helper()
		stringEntries, _ := store.SnapshotStrings()
		for _, entry := range stringEntries {
			if entry.Key == key {
				fromStrings = entry.Value
			}
		}
		_, err := store.Image(nil).Recreate(func(args [][]byte) error {
			if string(args[1]) == key {
				fromAll = args[2]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Recreate() error = %v", err)
		}
		return fromStrings, fromAll
	}

	for _, tt := range tests {
		tt := tt
		for _, maxMemory := range []bool{false, true} {
			maxMemory := maxMemory
			t.Run(fmt.Sprintf("%s, maxmemory %v", tt.name, maxMemory), func(t *testing.T) {
				store, _ := newStoreWithManualClock()
				if maxMemory {
					store.ConfigureMaxMemory(nil, 1<<30, 16)
				}
				if err := tt.setup(store); err != nil {
					t.Fatalf("setup error = %v", err)
				}
				got, _, err := store.Get(key)
				if err != nil {
					t.Fatalf("Get() error = %v", err)
				}
				want := string(got)
				fromStrings, fromAll := snapshotted(t, store)
				stored := &store.valueObjectForTest(key).String[0]

				if err := tt.write(store); err != nil {
					t.Fatalf("write error = %v", err)
				}
				if now, _, _ := store.Get(key); string(now) == want {
					t.Fatal("the write left the string as it was, so it tests nothing")
				}
				if &store.valueObjectForTest(key).String[0] != stored {
					t.Fatal("the write did not edit the stored buffer in place, so it tests nothing")
				}
				if string(got) != want {
					t.Fatalf("an earlier GET reply now reads %q, want %q", got, want)
				}
				if string(fromStrings) != want {
					t.Fatalf("an earlier string snapshot now reads %q, want %q", fromStrings, want)
				}
				if string(fromAll) != want {
					t.Fatalf("an earlier full snapshot now reads %q, want %q", fromAll, want)
				}
			})
		}
	}
}

// TestShrinkingWritesLockOnlyTheirOwnShardAndNeverEvict pins what makes a write
// shrinking: under maxmemory, at the limit, with an expired key elsewhere that a
// growing write would sweep, it still takes only its own key's shard lock, and
// it neither evicts nor sweeps. The test holds every other shard's lock while
// the write runs, so a write that took them all could not finish.
func TestShrinkingWritesLockOnlyTheirOwnShardAndNeverEvict(t *testing.T) {
	for _, w := range shrinkingWrites() {
		w := w
		t.Run(w.name, func(t *testing.T) {
			store, clock := newStoreWithManualClock()
			key := keyOnShard(store, len(store.shards)-1)
			stale := keyOnShard(store, 0)
			if err := w.setup(store, key); err != nil {
				t.Fatalf("setup error = %v", err)
			}
			if err := store.Set(nil, stale, []byte("v"), 0); err != nil {
				t.Fatalf("Set(%s) error = %v", stale, err)
			}
			store.ConfigureMaxMemory(nil, 1<<30, 16)
			store.ConfigureMaxMemory(nil, store.UsedMemory(), 16) // at the limit
			expireForTest(store, clock, stale)                    // after the recount, which would sweep it

			own := store.shardIndex(key)
			for i := range store.shards {
				if i != own {
					store.shards[i].mu.Lock()
				}
			}
			done := make(chan error, 1)
			go func() {
				_, err := w.write(store, key)
				done <- err
			}()
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s did not finish while the test held every other shard's lock", w.name)
			}
			for i := range store.shards {
				if i != own {
					store.shards[i].mu.Unlock()
				}
			}

			if err != nil {
				t.Fatalf("%s error = %v", w.name, err)
			}
			if !store.holdsKeyForTest(stale) {
				t.Fatalf("%s swept %s from another shard; a shrinking write sweeps nothing", w.name, stale)
			}
			requireExactUsedMemory(t, store)
		})
	}
}

// keyOnShard returns a key that the store places on the shard at index.
func keyOnShard(store *Store, index int) string {
	for i := 0; ; i++ {
		if candidate := "k" + strconv.Itoa(i); store.shardIndex(candidate) == index {
			return candidate
		}
	}
}

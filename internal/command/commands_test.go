package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/record"
	"github.com/maltemindedal/stash/internal/record/recordtest"
	"github.com/maltemindedal/stash/internal/replication"
	"github.com/maltemindedal/stash/internal/server"
	"github.com/maltemindedal/stash/internal/server/output"
	"github.com/maltemindedal/stash/internal/storage"
)

func TestExecutorExecute(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(*testing.T, *Executor)
		request protocol.Value
		wait    time.Duration
		assert  func(*testing.T, protocol.Value, error)
	}{
		{
			name:    "PING returns PONG",
			request: requestValue("PING"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.SimpleString{Value: "PONG"})
			},
		},
		{
			name:    "PING with message echoes as bulk string",
			request: requestValue("PING", "hello"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.BulkString{Data: []byte("hello")})
			},
		},
		{
			name:    "ECHO returns payload",
			request: requestValue("ECHO", "hello"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.BulkString{Data: []byte("hello")})
			},
		},
		{
			name: "GET returns stored value",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SET", "name", "Stash")); err != nil {
					t.Fatalf("SET error = %v", err)
				}
			},
			request: requestValue("GET", "name"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.BulkString{Data: []byte("Stash")})
			},
		},
		{
			name: "GET returns null after PX expiration",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SET", "temp", "1", "PX", "10")); err != nil {
					t.Fatalf("SET error = %v", err)
				}
			},
			request: requestValue("GET", "temp"),
			wait:    20 * time.Millisecond,
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.BulkString{Null: true})
			},
		},
		{
			name: "GET rejects list values with wrong type",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("RPUSH", "queue", "job-1")); err != nil {
					t.Fatalf("RPUSH error = %v", err)
				}
			},
			request: requestValue("GET", "queue"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrWrongType) {
					t.Fatalf("Execute() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name:    "GETBIT returns zero for missing keys",
			request: requestValue("GETBIT", "missing", "12"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name: "SETBIT sets sparse bits and returns previous bit",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				value, err := executor.Execute(clientContext(executor), requestValue("SETBIT", "bitmap", "16", "1"))
				if err != nil {
					t.Fatalf("SETBIT error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
			request: requestValue("GET", "bitmap"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.BulkString{Data: []byte{0, 0, 0x80}})
			},
		},
		{
			name: "SETBIT returns overwritten bit",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SETBIT", "bitmap", "7", "1")); err != nil {
					t.Fatalf("SETBIT setup error = %v", err)
				}
			},
			request: requestValue("SETBIT", "bitmap", "7", "0"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 1})
			},
		},
		{
			name: "GETBIT reads existing and unset bits",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SETBIT", "bitmap", "0", "1")); err != nil {
					t.Fatalf("SETBIT setup error = %v", err)
				}
			},
			request: requestValue("GETBIT", "bitmap", "1"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name: "BITCOUNT counts full and ranged strings",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "bitmap", []byte{0xff, 0x00, 0x0f}, 0)
			},
			request: requestValue("BITCOUNT", "bitmap", "1", "2"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 4})
			},
		},
		{
			name:    "BITCOUNT returns zero for missing keys",
			request: requestValue("BITCOUNT", "missing"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name:    "SETBIT rejects invalid bit value",
			request: requestValue("SETBIT", "bitmap", "0", "2"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("Execute() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name:    "GETBIT rejects negative offset",
			request: requestValue("GETBIT", "bitmap", "-1"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("Execute() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name:    "BITCOUNT rejects invalid range argument",
			request: requestValue("BITCOUNT", "bitmap", "0", "bad"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("Execute() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name: "Bitmap commands reject wrong value type",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("RPUSH", "queue", "job-1")); err != nil {
					t.Fatalf("RPUSH error = %v", err)
				}
			},
			request: requestValue("BITCOUNT", "queue"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrWrongType) {
					t.Fatalf("Execute() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name: "PFADD reports changed estimate and PFCOUNT counts unique elements",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				value, err := executor.Execute(clientContext(executor), requestValue("PFADD", "visitors", "alice", "bob", "alice"))
				if err != nil {
					t.Fatalf("PFADD error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 1})
			},
			request: requestValue("PFCOUNT", "visitors"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 2})
			},
		},
		{
			name: "PFADD returns zero for repeated elements",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("PFADD", "visitors", "alice")); err != nil {
					t.Fatalf("PFADD setup error = %v", err)
				}
			},
			request: requestValue("PFADD", "visitors", "alice"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name:    "PFCOUNT returns zero for missing keys",
			request: requestValue("PFCOUNT", "missing", "also-missing"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name: "PFCOUNT unions multiple HyperLogLog keys",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("PFADD", "morning", "alice", "bob")); err != nil {
					t.Fatalf("PFADD morning error = %v", err)
				}
				if _, err := executor.Execute(clientContext(executor), requestValue("PFADD", "evening", "bob", "carol")); err != nil {
					t.Fatalf("PFADD evening error = %v", err)
				}
			},
			request: requestValue("PFCOUNT", "morning", "evening"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 3})
			},
		},
		{
			name:    "PFADD rejects missing key argument",
			request: requestValue("PFADD"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "wrong number of arguments") {
					t.Fatalf("Execute() error = %v, want wrong number of arguments", err)
				}
			},
		},
		{
			name: "HyperLogLog commands reject wrong value type",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("RPUSH", "queue", "job-1")); err != nil {
					t.Fatalf("RPUSH error = %v", err)
				}
			},
			request: requestValue("PFADD", "queue", "alice"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrWrongType) {
					t.Fatalf("Execute() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name: "HyperLogLog commands reject plain string values",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SET", "greeting", "hello")); err != nil {
					t.Fatalf("SET error = %v", err)
				}
			},
			request: requestValue("PFCOUNT", "greeting"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrNotHyperLogLog) {
					t.Fatalf("Execute() error = %v, want ErrNotHyperLogLog", err)
				}
			},
		},
		{
			name: "DEL removes existing keys and returns count",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("SET", "one", "1")); err != nil {
					t.Fatalf("SET one error = %v", err)
				}
				if _, err := executor.Execute(clientContext(executor), requestValue("SET", "two", "2")); err != nil {
					t.Fatalf("SET two error = %v", err)
				}
			},
			request: requestValue("DEL", "one", "missing", "two"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 2})
			},
		},
		{
			name: "DEL ignores expired keys",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "expired", []byte("gone"), time.Now().Add(-time.Millisecond).UnixMilli())
			},
			request: requestValue("DEL", "expired"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 0})
			},
		},
		{
			name: "LPUSH and LRANGE return list contents",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("LPUSH", "letters", "a", "b")); err != nil {
					t.Fatalf("LPUSH error = %v", err)
				}
				if _, err := executor.Execute(clientContext(executor), requestValue("RPUSH", "letters", "c")); err != nil {
					t.Fatalf("RPUSH error = %v", err)
				}
			},
			request: requestValue("LRANGE", "letters", "0", "-1"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
					protocol.BulkString{Data: []byte("b")},
					protocol.BulkString{Data: []byte("a")},
					protocol.BulkString{Data: []byte("c")},
				}})
			},
		},
		{
			name: "ZADD and ZRANGE WITHSCORES return sorted contents",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("ZADD", "leaders", "2", "beta", "1", "alpha", "2", "aardvark")); err != nil {
					t.Fatalf("ZADD error = %v", err)
				}
			},
			request: requestValue("ZRANGE", "leaders", "0", "-1", "WITHSCORES"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
					protocol.BulkString{Data: []byte("alpha")},
					protocol.BulkString{Data: []byte("1")},
					protocol.BulkString{Data: []byte("aardvark")},
					protocol.BulkString{Data: []byte("2")},
					protocol.BulkString{Data: []byte("beta")},
					protocol.BulkString{Data: []byte("2")},
				}})
			},
		},
		{
			name: "ZADD returns count of newly added members only",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("ZADD", "leaders", "1", "alpha")); err != nil {
					t.Fatalf("initial ZADD error = %v", err)
				}
			},
			request: requestValue("ZADD", "leaders", "2", "alpha", "3", "beta"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 1})
			},
		},
		{
			name:    "ZADD rejects invalid score",
			request: requestValue("ZADD", "leaders", "oops", "alpha"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrValueNotFloat) {
					t.Fatalf("Execute() error = %v, want ErrValueNotFloat", err)
				}
			},
		},
		{
			name: "XADD and XREAD return stream entries",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("XADD", "events", "1-0", "type", "start")); err != nil {
					t.Fatalf("first XADD error = %v", err)
				}
				if _, err := executor.Execute(clientContext(executor), requestValue("XADD", "events", "2-0", "type", "finish", "user", "42")); err != nil {
					t.Fatalf("second XADD error = %v", err)
				}
			},
			request: requestValue("XREAD", "STREAMS", "events", "0-0"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
					protocol.Array{Elements: []protocol.Value{
						protocol.BulkString{Data: []byte("events")},
						protocol.Array{Elements: []protocol.Value{
							protocol.Array{Elements: []protocol.Value{
								protocol.BulkString{Data: []byte("1-0")},
								protocol.Array{Elements: []protocol.Value{
									protocol.BulkString{Data: []byte("type")},
									protocol.BulkString{Data: []byte("start")},
								}},
							}},
							protocol.Array{Elements: []protocol.Value{
								protocol.BulkString{Data: []byte("2-0")},
								protocol.Array{Elements: []protocol.Value{
									protocol.BulkString{Data: []byte("type")},
									protocol.BulkString{Data: []byte("finish")},
									protocol.BulkString{Data: []byte("user")},
									protocol.BulkString{Data: []byte("42")},
								}},
							}},
						}},
					}},
				}})
			},
		},
		{
			name:    "XREAD returns empty array for missing stream",
			request: requestValue("XREAD", "STREAMS", "missing", "0-0"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{}})
			},
		},
		{
			name:    "XADD rejects malformed IDs",
			request: requestValue("XADD", "events", "bad-id", "field", "value"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrInvalidStreamID) {
					t.Fatalf("Execute() error = %v, want ErrInvalidStreamID", err)
				}
			},
		},
		{
			name: "XADD rejects non monotonic explicit IDs",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				if _, err := executor.Execute(clientContext(executor), requestValue("XADD", "events", "1-0", "field", "value")); err != nil {
					t.Fatalf("initial XADD error = %v", err)
				}
			},
			request: requestValue("XADD", "events", "1-0", "field", "value"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrStreamIDTooSmall) {
					t.Fatalf("Execute() error = %v, want ErrStreamIDTooSmall", err)
				}
			},
		},
		{
			name: "XREAD rejects wrong value type",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "events", []byte("plain"), 0)
			},
			request: requestValue("XREAD", "STREAMS", "events", "0-0"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrWrongType) {
					t.Fatalf("Execute() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name:    "XREAD rejects invalid syntax",
			request: requestValue("XREAD", "COUNT", "2", "STREAMS", "events", "0-0"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrSyntax) {
					t.Fatalf("Execute() error = %v, want ErrSyntax", err)
				}
			},
		},
		{
			name:    "ZRANGE rejects invalid trailing option",
			request: requestValue("ZRANGE", "leaders", "0", "-1", "REV"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrSyntax) {
					t.Fatalf("Execute() error = %v, want ErrSyntax", err)
				}
			},
		},
		{
			name: "LPUSH rejects wrong value type",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "letters", []byte("hello"), 0)
			},
			request: requestValue("LPUSH", "letters", "a"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrWrongType) {
					t.Fatalf("Execute() error = %v, want ErrWrongType", err)
				}
			},
		},
		{
			name:    "INCR initializes missing key",
			request: requestValue("INCR", "counter"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 1})
			},
		},
		{
			name: "INCR increments existing integer",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "counter", []byte("41"), 0)
			},
			request: requestValue("INCR", "counter"),
			assert: func(t *testing.T, value protocol.Value, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("Execute() error = %v", err)
				}
				assertValueEqual(t, value, protocol.Integer{Value: 42})
			},
		},
		{
			name: "INCR rejects non-integer strings",
			setup: func(t *testing.T, executor *Executor) {
				t.Helper()
				_ = executor.store.Set(nil, "counter", []byte("hello"), 0)
			},
			request: requestValue("INCR", "counter"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrValueNotInteger) {
					t.Fatalf("Execute() error = %v, want ErrValueNotInteger", err)
				}
			},
		},
		{
			name:    "unknown command returns error",
			request: requestValue("NOPE"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if err == nil {
					t.Fatal("Execute() error = nil, want unknown command error")
				}
				if got := err.Error(); got != "unknown command \"NOPE\"" {
					t.Fatalf("error = %q, want %q", got, "unknown command \"NOPE\"")
				}
			},
		},
		{
			name:    "SET with invalid PX returns sentinel error",
			request: requestValue("SET", "temp", "1", "PX", "0"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrInvalidExpireTime) {
					t.Fatalf("Execute() error = %v, want ErrInvalidExpireTime", err)
				}
			},
		},
		{
			name:    "SET with an EX that overflows returns the invalid-expire sentinel",
			request: requestValue("SET", "temp", "1", "EX", "9223372036854775807"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrInvalidExpireTime) {
					t.Fatalf("Execute() error = %v, want ErrInvalidExpireTime (the deadline used to wrap into the past)", err)
				}
			},
		},
		{
			name:    "SET with a PX that overflows returns the invalid-expire sentinel",
			request: requestValue("SET", "temp", "1", "PX", "9223372036854775807"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrInvalidExpireTime) {
					t.Fatalf("Execute() error = %v, want ErrInvalidExpireTime (the deadline used to wrap into the past)", err)
				}
			},
		},
		{
			name:    "SET with invalid option returns syntax sentinel",
			request: requestValue("SET", "temp", "1", "NX", "10"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if !errors.Is(err, ErrSyntax) {
					t.Fatalf("Execute() error = %v, want ErrSyntax", err)
				}
			},
		},
		{
			name:    "ECHO wrong number of arguments returns error",
			request: requestValue("ECHO"),
			assert: func(t *testing.T, _ protocol.Value, err error) {
				t.Helper()
				if err == nil {
					t.Fatal("Execute() error = nil, want wrong-argument-count error")
				}
				if got := err.Error(); got != "wrong number of arguments for 'ECHO' command" {
					t.Fatalf("error = %q, want %q", got, "wrong number of arguments for 'ECHO' command")
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutor()
			if tt.setup != nil {
				tt.setup(t, executor)
			}
			if tt.wait > 0 {
				time.Sleep(tt.wait)
			}

			value, err := executor.Execute(clientContext(executor), tt.request)
			tt.assert(t, value, err)
		})
	}
}

func TestOnlyLiveExpiringStringsReceiveRecordedPatches(t *testing.T) {
	for _, name := range []string{"SETBIT", "PFADD"} {
		t.Run(name, func(t *testing.T) {
			e := newTestExecutor()
			ctx := clientContext(e)
			value := []byte("a")
			args := []string{"k", "8", "1"}
			if name == "PFADD" {
				if _, err := e.Execute(ctx, requestValue("PFADD", "source", "one")); err != nil {
					t.Fatal(err)
				}
				var err error
				value, _, err = e.store.Get("source")
				if err != nil {
					t.Fatal(err)
				}
				args = []string{"k", "two"}
			}
			deadline := time.Now().Add(time.Hour).UnixMilli()
			if err := e.store.Set(nil, "k", value, deadline); err != nil {
				t.Fatal(err)
			}
			frame := requestValue(append([]string{name + ".IFTTL"}, args...)...)
			result, err := handle(ctx, e, requestValue(append([]string{name}, args...)...), false)
			if err != nil {
				t.Fatal(err)
			}
			for _, dest := range []record.Dest{record.ToAOF, record.ToReplicas} {
				assertPropagationFrames(t, result.Write.Frames(dest), frame)
			}
			want, _, err := e.store.Get("k")
			if err != nil || bytes.Equal(value, want) {
				t.Fatalf("expected a changed value, error = %v", err)
			}
			if _, err := handle(ctx, e, frame, true); err == nil || !strings.Contains(err.Error(), "unknown command") {
				t.Fatalf("internal patch from client: %v", err)
			}
			for _, origin := range []record.Origin{record.OriginReplay, record.OriginMaster} {
				for _, d := range []int64{deadline, 1, 0} {
					if err := e.store.Set(nil, "k", value, d); err != nil {
						t.Fatal(err)
					}
					replayed, err := handle(withOrigin(context.Background(), origin), e, frame, false)
					if err != nil {
						t.Fatal(err)
					}
					// Even a late replica must never log an unconditional write.
					assertPropagationFrames(t, replayed.Write.Frames(record.ToAOF), frame)
					got, live, err := e.store.Get("k")
					if err != nil || live != (d != 1) || (d == deadline && !bytes.Equal(got, want)) || (d == 0 && !bytes.Equal(got, value)) {
						t.Fatalf("origin %v, deadline %d: unexpected state, live = %v, err = %v", origin, d, live, err)
					}
				}
			}
		})
	}
}

func TestExecutorDetailedPropagation(t *testing.T) {
	t.Run("INCR records the value and the deadline it inherited", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := clientContext(executor)
		deadline := strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)
		if _, err := executor.Execute(ctx, requestValue("SET", "n", "9", "PXAT", deadline)); err != nil {
			t.Fatal(err)
		}
		result, err := handle(ctx, executor, requestValue("INCR", "n"), false)
		if err != nil {
			t.Fatal(err)
		}
		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 10})
		for _, dest := range []record.Dest{record.ToAOF, record.ToReplicas} {
			assertPropagationFrames(t, result.Write.Frames(dest), requestValue("SET", "n", "10", "PXAT", deadline))
		}
	})

	t.Run("SET returns its command frame", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("SET", "name", "Stash"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.SimpleString{Value: "OK"})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("SET", "name", "Stash"))
	})

	t.Run("INCR returns its command frame", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("INCR", "counter"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 1})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("INCR", "counter"))
	})

	t.Run("SETBIT returns its command frame", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("SETBIT", "bitmap", "0", "1"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 0})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("SETBIT", "bitmap", "0", "1"))
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("SETBIT", "bitmap", "0", "1"))
	})

	t.Run("PFADD returns its command frame", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("PFADD", "visitors", "alice"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 1})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("PFADD", "visitors", "alice"))
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("PFADD", "visitors", "alice"))
	})

	t.Run("PUBLISH returns its command frame", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("PUBLISH", "news", "hello"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 0})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("PUBLISH", "news", "hello"))
	})

	t.Run("DEL propagates even when it removes no keys", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(clientContext(executor), executor, requestValue("DEL", "missing"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 0})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("DEL", "missing"))
	})

	t.Run("a command from the Master's stream carries its Origin, which the Recorder never propagates", func(t *testing.T) {
		executor := newTestExecutor()

		result, err := handle(withOrigin(context.Background(), record.OriginMaster), executor, requestValue("PUBLISH", "news", "replica"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if result.Write.Origin != record.OriginMaster {
			t.Fatalf("result.Write.Origin = %d, want OriginMaster (%d)", result.Write.Origin, record.OriginMaster)
		}
	})

	t.Run("EXEC aggregates child SET and DEL propagation", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "name", "Stash")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("DEL", "missing")); err != nil {
			t.Fatalf("queued DEL error = %v", err)
		}

		result, err := handle(ctx, executor, requestValue("EXEC"), false)
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.Integer{Value: 0},
		}})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas),
			requestValue("SET", "name", "Stash"),
			requestValue("DEL", "missing"),
		)
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF),
			requestValue("SET", "name", "Stash"),
			requestValue("DEL", "missing"),
		)
	})

	t.Run("empty EXEC returns no propagation or durability", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 2)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}

		result, err := handle(ctx, executor, requestValue("EXEC"), false)
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Array{Elements: []protocol.Value{}})
		if len(result.Write.Frames(record.ToReplicas)) != 0 {
			t.Fatalf("len(result.Write.Frames(record.ToReplicas)) = %d, want 0", len(result.Write.Frames(record.ToReplicas)))
		}
		if len(result.Write.Frames(record.ToAOF)) != 0 {
			t.Fatalf("len(result.Write.Frames(record.ToAOF)) = %d, want 0", len(result.Write.Frames(record.ToAOF)))
		}
	})

	t.Run("mixed-success EXEC only aggregates successful propagation and durability", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 3)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "bad", "hello")); err != nil {
			t.Fatalf("queued SET bad error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("INCR", "bad")); err != nil {
			t.Fatalf("queued INCR error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "good", "1")); err != nil {
			t.Fatalf("queued SET good error = %v", err)
		}

		result, err := handle(ctx, executor, requestValue("EXEC"), false)
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}

		assertValueEqual(t, result.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.ErrorValue{Message: "ERR value is not an integer or out of range"},
			protocol.SimpleString{Value: "OK"},
		}})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas),
			requestValue("SET", "bad", "hello"),
			requestValue("SET", "good", "1"),
		)
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF),
			requestValue("SET", "bad", "hello"),
			requestValue("SET", "good", "1"),
		)
	})
}

func TestExecutorMaxMemory(t *testing.T) {
	t.Run("SET returns OOM when an oversized protected update cannot fit", func(t *testing.T) {
		executor := newTestExecutor()
		if _, err := executor.Execute(clientContext(executor), requestValue("SET", "item", strings.Repeat("a", 64))); err != nil {
			t.Fatalf("initial SET error = %v", err)
		}

		executor.store.ConfigureMaxMemory(nil, 1<<30, 16)
		baseline := executor.store.UsedMemory()
		executor.store.ConfigureMaxMemory(nil, baseline, 16)

		if _, err := executor.Execute(clientContext(executor), requestValue("SET", "item", strings.Repeat("b", 4096))); !errors.Is(err, ErrOutOfMemory) {
			t.Fatalf("oversized SET error = %v, want ErrOutOfMemory", err)
		}

		value, err := executor.Execute(clientContext(executor), requestValue("GET", "item"))
		if err != nil {
			t.Fatalf("GET after OOM error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte(strings.Repeat("a", 64))})
	})

	t.Run("SET evicts stale keys and emits DEL side effects", func(t *testing.T) {
		executor := newTestExecutor()
		payload := strings.Repeat("x", 96)
		if _, err := executor.Execute(clientContext(executor), requestValue("SET", "cold", payload)); err != nil {
			t.Fatalf("initial SET error = %v", err)
		}

		executor.store.ConfigureMaxMemory(nil, 1<<30, 16)
		baseline := executor.store.UsedMemory()
		executor.store.ConfigureMaxMemory(nil, baseline+baseline/2, 16)
		time.Sleep(2 * time.Millisecond)

		result, err := handle(clientContext(executor), executor, requestValue("SET", "hot!", payload), false)
		if err != nil {
			t.Fatalf("evicting SET error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.SimpleString{Value: "OK"})
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas),
			requestValue("SET", "hot!", payload),
			requestValue("DEL", "cold"),
		)
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF),
			requestValue("SET", "hot!", payload),
			requestValue("DEL", "cold"),
		)

		cold, err := executor.Execute(clientContext(executor), requestValue("GET", "cold"))
		if err != nil {
			t.Fatalf("GET cold error = %v", err)
		}
		assertValueEqual(t, cold, protocol.BulkString{Null: true})

		hot, err := executor.Execute(clientContext(executor), requestValue("GET", "hot!"))
		if err != nil {
			t.Fatalf("GET hot error = %v", err)
		}
		assertValueEqual(t, hot, protocol.BulkString{Data: []byte(payload)})
	})
}

func TestExecutorInfo(t *testing.T) {
	executor := newTestExecutor()
	if _, err := executor.Execute(clientContext(executor), requestValue("SET", "name", "Stash")); err != nil {
		t.Fatalf("SET error = %v", err)
	}
	if _, err := executor.Execute(clientContext(executor), requestValue("LPUSH", "letters", "a")); err != nil {
		t.Fatalf("LPUSH error = %v", err)
	}

	value, err := executor.Execute(clientContext(executor), requestValue("INFO", "memory"))
	if err != nil {
		t.Fatalf("INFO memory error = %v", err)
	}
	text := mustBulkStringText(t, value)
	for _, want := range []string{"# Memory", "used_memory:", "mem_fragmentation_ratio:", "go_heap_alloc:", "key_count:2", "key_count_string:1", "key_count_list:1"} {
		if !strings.Contains(text, want) {
			t.Fatalf("INFO memory = %q, missing %q", text, want)
		}
	}
	// The per-kind counts close the section, in this order.
	if want := "key_count:2\r\nkey_count_string:1\r\nkey_count_list:1\r\nkey_count_hash:0\r\nkey_count_set:0\r\nkey_count_zset:0\r\nkey_count_stream:0\r\n"; !strings.HasSuffix(text, want) {
		t.Fatalf("INFO memory = %q, want it to end with %q", text, want)
	}

	value, err = executor.Execute(clientContext(executor), requestValue("INFO"))
	if err != nil {
		t.Fatalf("INFO error = %v", err)
	}
	text = mustBulkStringText(t, value)
	for _, want := range []string{"# Memory", "# Replication", "# Clients", "role:master"} {
		if !strings.Contains(text, want) {
			t.Fatalf("INFO = %q, missing %q", text, want)
		}
	}
}

func TestExecutorSlowlog(t *testing.T) {
	t.Run("records commands at zero threshold", func(t *testing.T) {
		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.Slowlog = registry
			s.SlowlogThreshold = 0
		})

		if _, err := executor.Execute(clientContext(executor), requestValue("PING")); err != nil {
			t.Fatalf("PING error = %v", err)
		}
		value, err := executor.Execute(clientContext(executor), requestValue("SLOWLOG", "LEN"))
		if err != nil {
			t.Fatalf("SLOWLOG LEN error = %v", err)
		}
		assertValueEqual(t, value, protocol.Integer{Value: 1})

		value, err = executor.Execute(clientContext(executor), requestValue("SLOWLOG", "GET", "1"))
		if err != nil {
			t.Fatalf("SLOWLOG GET error = %v", err)
		}
		array, ok := value.(protocol.Array)
		if !ok || len(array.Elements) != 1 {
			t.Fatalf("SLOWLOG GET response = %#v, want one entry", value)
		}
	})

	t.Run("negative threshold disables recording", func(t *testing.T) {
		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.Slowlog = registry
			s.SlowlogThreshold = -time.Microsecond
		})

		if _, err := executor.Execute(clientContext(executor), requestValue("PING")); err != nil {
			t.Fatalf("PING error = %v", err)
		}
		if got := registry.Len(); got != 0 {
			t.Fatalf("slowlog Len() = %d, want 0", got)
		}
	})

	t.Run("reset clears entries", func(t *testing.T) {
		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.Slowlog = registry
			s.SlowlogThreshold = 0
		})

		if _, err := executor.Execute(clientContext(executor), requestValue("PING")); err != nil {
			t.Fatalf("PING error = %v", err)
		}
		if _, err := executor.Execute(clientContext(executor), requestValue("SLOWLOG", "RESET")); err != nil {
			t.Fatalf("SLOWLOG RESET error = %v", err)
		}
		// RESET itself is recorded at a zero threshold after clearing older entries.
		if got := registry.Len(); got != 1 {
			t.Fatalf("slowlog Len() = %d after RESET at zero threshold, want 1", got)
		}
	})

	t.Run("does not record commands rejected before dispatch", func(t *testing.T) {
		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.RequirePass = "secret"
			s.Slowlog = registry
			s.SlowlogThreshold = 0
		})
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 77)

		if _, err := executor.Execute(ctx, requestValue("SET", "name", "Stash")); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("SET unauthenticated error = %v, want ErrNoAuth", err)
		}
		if got := registry.Len(); got != 0 {
			t.Fatalf("slowlog Len() = %d after rejected SET, want 0", got)
		}
	})

	t.Run("redacts sensitive command arguments", func(t *testing.T) {
		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.RequirePass = "secret"
			s.Slowlog = registry
			s.SlowlogThreshold = 0
		})
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 78)

		if _, err := executor.Execute(ctx, requestValue("AUTH", "secret")); err != nil {
			t.Fatalf("AUTH error = %v", err)
		}
		entries := registry.Entries(1)
		if len(entries) != 1 {
			t.Fatalf("len(slowlog entries) = %d, want 1", len(entries))
		}
		want := []string{"AUTH", "[redacted]"}
		if !reflect.DeepEqual(entries[0].Command, want) {
			t.Fatalf("slowlog command = %#v, want %#v", entries[0].Command, want)
		}
	})
}

func TestInfoPersistence(t *testing.T) {
	info := func(t *testing.T, executor *Executor, args ...string) string {
		t.Helper()

		value, err := executor.Execute(clientContext(executor), requestValue(append([]string{"INFO"}, args...)...))
		if err != nil {
			t.Fatalf("INFO %v error = %v", args, err)
		}
		return mustBulkStringText(t, value)
	}

	t.Run("no server behind the executor reports no AOF and no failure", func(t *testing.T) {
		text := info(t, newTestExecutor(), "persistence")
		if want := "# Persistence\r\naof_enabled:0\r\naof_last_write_status:ok\r\naof_pending_resync:0\r\naof_pending_repair:0\r\naof_buffer_length:0\r\naof_rewrite_buffer_length:0\r\n"; text != want {
			t.Fatalf("INFO persistence = %q, want %q", text, want)
		}
	})

	t.Run("a failed AOF write is reported as err", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) {
			s.Stats = func() server.Stats {
				return server.Stats{Role: "master", AOFEnabled: true, AOFLastWriteOK: false, AOFBufferLength: 41, AOFRewriteBufferLength: 72}
			}
		})

		text := info(t, executor, "persistence")
		for _, want := range []string{"aof_enabled:1", "aof_last_write_status:err", "aof_buffer_length:41", "aof_rewrite_buffer_length:72"} {
			if !strings.Contains(text, want) {
				t.Fatalf("INFO persistence = %q, missing %q", text, want)
			}
		}
	})

	t.Run("the default INFO includes the section after the existing ones", func(t *testing.T) {
		text := info(t, newTestExecutor())
		clients := strings.Index(text, "# Clients")
		persistence := strings.Index(text, "# Persistence")
		if clients < 0 || persistence < clients {
			t.Fatalf("INFO = %q, want # Persistence after # Clients", text)
		}
	})
}

func TestSlowlogTruncatesLargeCommands(t *testing.T) {
	record := func(t *testing.T, args ...string) []string {
		t.Helper()

		registry := server.NewSlowlogRegistry()
		executor := newTestExecutorWith(func(s *server.Services) {
			s.Slowlog = registry
			s.SlowlogThreshold = 0
		})
		if _, err := executor.Execute(clientContext(executor), requestValue(args...)); err != nil {
			t.Fatalf("%s error = %v", args[0], err)
		}
		entries := registry.Entries(1)
		if len(entries) != 1 {
			t.Fatalf("len(slowlog entries) = %d, want 1", len(entries))
		}
		return entries[0].Command
	}

	t.Run("an argument over 128 bytes keeps its first 128 and the count of the rest", func(t *testing.T) {
		value := strings.Repeat("x", 128+172)
		got := record(t, "SET", "key", value)

		want := []string{"SET", "key", strings.Repeat("x", 128) + "... (172 more bytes)"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("slowlog command = %q, want %q", got, want)
		}
	})

	t.Run("an argument of exactly 128 bytes is kept whole", func(t *testing.T) {
		value := strings.Repeat("y", 128)
		got := record(t, "SET", "key", value)

		if want := []string{"SET", "key", value}; !reflect.DeepEqual(got, want) {
			t.Fatalf("slowlog command = %q, want %q", got, want)
		}
	})

	t.Run("more than 32 arguments keep 31 and summarise the rest", func(t *testing.T) {
		request := []string{"RPUSH", "list"}
		for i := 0; i < 48; i++ {
			request = append(request, "v"+strconv.Itoa(i))
		}
		got := record(t, request...)

		// 50 tokens in all (name, key, 48 values): 31 kept, the last slot says
		// how many were dropped, counting the one it replaces.
		if len(got) != 32 {
			t.Fatalf("len(slowlog command) = %d, want 32", len(got))
		}
		if !reflect.DeepEqual(got[:31], request[:31]) {
			t.Fatalf("first 31 tokens = %q, want %q", got[:31], request[:31])
		}
		if want := "... (19 more arguments)"; got[31] != want {
			t.Fatalf("last token = %q, want %q", got[31], want)
		}
	})

	t.Run("exactly 32 arguments are kept whole", func(t *testing.T) {
		request := []string{"RPUSH", "list"}
		for i := 0; i < 30; i++ {
			request = append(request, "v"+strconv.Itoa(i))
		}
		got := record(t, request...)

		if !reflect.DeepEqual(got, request) {
			t.Fatalf("slowlog command = %q, want %q", got, request)
		}
	})

	t.Run("a stored entry does not retain a huge value", func(t *testing.T) {
		got := record(t, "SET", "key", strings.Repeat("z", 8<<20))

		total := 0
		for _, token := range got {
			total += len(token)
		}
		if total > 1024 {
			t.Fatalf("slowlog entry holds %d bytes, want it bounded by the truncation limits", total)
		}
	})
}

func TestExecutorReplicationAcknowledgements(t *testing.T) {
	t.Run("nobody may ask the executor for GETACK", func(t *testing.T) {
		// A Replica's Link answers its Master's GETACK before the executor
		// sees it.
		for _, origin := range []record.Origin{record.OriginClient, record.OriginMaster, record.OriginReplay} {
			executor := newTestExecutor()
			ctx := withOrigin(context.Background(), origin)
			if origin == record.OriginClient {
				ctx = clientContext(executor)
			}

			result, err := handle(ctx, executor, requestValue("REPLCONF", "GETACK", "*"), false)
			if !errors.Is(err, ErrSyntax) || len(result.Responses) != 0 {
				t.Fatalf("GETACK from Origin %d = (%d replies, error %v), want ErrSyntax and no reply", origin, len(result.Responses), err)
			}
		}
	})

	t.Run("ACK updates tracked replica offset", func(t *testing.T) {
		executor := newTestExecutor()
		serverConn, replicaConn := net.Pipe()
		defer func() { _ = serverConn.Close() }()
		defer func() { _ = replicaConn.Close() }()

		state := newReplicaPeerStateForExecutor(executor, 7, serverConn)
		executor.master.Add(replication.Candidate{ID: 7, ListeningPort: 6380, Out: state.Output()})

		ctx := withClient(context.Background(), state)

		result, err := handle(ctx, executor, requestValue("REPLCONF", "ACK", "42"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 0 {
			t.Fatalf("len(result.Responses) = %d, want 0", len(result.Responses))
		}
		if got := executor.master.Acked(42); got != 1 {
			t.Fatalf("Acked(42) = %d, want 1", got)
		}
		if got := executor.master.Acked(43); got != 0 {
			t.Fatalf("Acked(43) = %d, want 0", got)
		}
	})
}

func TestExecutorWait(t *testing.T) {
	t.Run("WAIT requests ACKs and returns once enough replicas catch up", func(t *testing.T) {
		executor := newTestExecutor()

		serverConn, replicaConn := net.Pipe()
		defer func() { _ = serverConn.Close() }()
		defer func() { _ = replicaConn.Close() }()

		// The replica attaches at offset 50 and the client's last write ends at
		// 60, so only an acknowledgement of 10 bytes or more of the replica's own
		// count reaches it. The replica acknowledges exactly 10 below.
		executor.master.Propagate(make([]byte, 50), true)
		executor.master.Add(replication.Candidate{ID: 11, ListeningPort: 6380, Out: newReplicaPeerStateForExecutor(executor, 11, serverConn).Output()})
		writer := newTestClientState(executor, 1)
		writer.SetLastWriteReplicationOffset(60)
		// This WAIT ends when the replica acknowledges, not when a clock says so: the
		// replica acknowledges the moment GETACK reaches it, and WAIT's own timeout
		// is an hour, so a replica goroutine that the machine does not schedule for a
		// while cannot make WAIT answer 0 first. ctx only bounds a WAIT whose
		// acknowledgement never comes, which the replica goroutine cancels when it
		// knows it will not send one.
		ctx, cancel := context.WithTimeout(withClient(context.Background(), writer), 30*time.Second)
		defer cancel()

		replicaDone := make(chan struct{})
		var replicaErr error
		go func() {
			defer close(replicaDone)

			replicaErr = acknowledgeGetAck(replicaConn, executor.master, 11, 10)
			if replicaErr != nil {
				cancel()
			}
		}()

		result, err := handle(ctx, executor, requestValue("WAIT", "1", "3600000"), false)
		// WAIT can only answer 1 after the replica has acknowledged; in any other
		// case the replica may still be reading, so closing its end ends that.
		_ = replicaConn.Close()
		<-replicaDone
		if replicaErr != nil {
			t.Fatalf("replica did not acknowledge: %v (WAIT error = %v)", replicaErr, err)
		}
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}

		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 1})
	})

	t.Run("WAIT times out when replicas do not acknowledge", func(t *testing.T) {
		executor := newTestExecutor()

		executor.master.Propagate(make([]byte, 5), true)
		writer := newTestClientState(executor, 1)
		writer.SetLastWriteReplicationOffset(5)
		ctx := withClient(context.Background(), writer)

		startedAt := time.Now()
		result, err := handle(ctx, executor, requestValue("WAIT", "1", "25"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if time.Since(startedAt) < 20*time.Millisecond {
			t.Fatalf("WAIT returned too quickly: %v", time.Since(startedAt))
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 0})
	})

	t.Run("WAIT with a timeout past what a duration can hold keeps waiting", func(t *testing.T) {
		// 9223372036855 ms overflows time.Duration; it used to wrap negative, so the
		// timer fired at once and WAIT answered without waiting at all.
		executor := newTestExecutor()

		executor.master.Propagate(make([]byte, 5), true)

		writer := newTestClientState(executor, 1)
		writer.SetLastWriteReplicationOffset(5)
		ctx, cancel := context.WithCancel(withClient(context.Background(), writer))
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := handle(ctx, executor, requestValue("WAIT", "1", "9223372036855"), false)
			done <- err
		}()

		select {
		case err := <-done:
			t.Fatalf("WAIT returned at once (error = %v), want it to keep waiting for its huge timeout", err)
		case <-time.After(200 * time.Millisecond):
		}

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("WAIT error after cancel = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("WAIT did not stop when its context was canceled")
		}
	})

	t.Run("WAIT uses the calling client's last write offset", func(t *testing.T) {
		executor := newTestExecutor()

		executor.master.Propagate(make([]byte, 50), true)

		serverConn, replicaConn := net.Pipe()
		defer func() { _ = serverConn.Close() }()
		defer func() { _ = replicaConn.Close() }()

		executor.master.Add(replication.Candidate{ID: 12, ListeningPort: 6380, Out: newReplicaPeerStateForExecutor(executor, 12, serverConn).Output()})

		state := &server.ClientState{ID: 99, Authenticated: true}
		state.SetLastWriteReplicationOffset(0)
		ctx := withClient(context.Background(), state)

		// The replica acknowledged nothing, so it counts only for offset 0, the
		// client's, and WAIT answers 1 at once. Had it waited for the master's offset
		// of 50 it would run out its timeout and answer 0, so the reply says whether
		// it waited and no clock has to.
		result, err := handle(ctx, executor, requestValue("WAIT", "1", "50"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.Integer{Value: 1})
	})
}

func TestExecutorAuth(t *testing.T) {
	t.Run("unauthenticated clients may only use AUTH and PING", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 1)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		pong, err := executor.Execute(ctx, requestValue("PING"))
		if err != nil {
			t.Fatalf("PING error = %v", err)
		}
		assertValueEqual(t, pong, protocol.SimpleString{Value: "PONG"})

		echoed, err := executor.Execute(ctx, requestValue("PING", "hello"))
		if err != nil {
			t.Fatalf("PING hello error = %v", err)
		}
		assertValueEqual(t, echoed, protocol.BulkString{Data: []byte("hello")})

		if _, err := executor.Execute(ctx, requestValue("SET", "name", "Stash")); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("SET error = %v, want ErrNoAuth", err)
		}
		if state.InTransactionActive() {
			t.Fatal("InTransactionActive() = true after rejected MULTI, want false")
		}

		if _, err := executor.Execute(ctx, requestValue("MULTI")); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("MULTI error = %v, want ErrNoAuth", err)
		}
		if state.InTransactionActive() {
			t.Fatal("InTransactionActive() = true after rejected MULTI, want false")
		}

		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("SUBSCRIBE error = %v, want ErrNoAuth", err)
		}
		if state.IsSubscribed() {
			t.Fatal("IsSubscribed() = true after rejected SUBSCRIBE, want false")
		}
	})

	t.Run("AUTH success unlocks subsequent commands on the same connection", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 2)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		value, err := executor.Execute(ctx, requestValue("AUTH", "secret"))
		if err != nil {
			t.Fatalf("AUTH error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})
		if !state.IsAuthenticated() {
			t.Fatal("IsAuthenticated() = false after successful AUTH, want true")
		}

		value, err = executor.Execute(ctx, requestValue("SET", "name", "Stash"))
		if err != nil {
			t.Fatalf("SET after AUTH error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})

		value, err = executor.Execute(ctx, requestValue("GET", "name"))
		if err != nil {
			t.Fatalf("GET after AUTH error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("Stash")})
	})

	t.Run("AUTH failure keeps the client blocked", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 3)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		if _, err := executor.Execute(ctx, requestValue("AUTH", "wrong")); !errors.Is(err, ErrWrongPass) {
			t.Fatalf("AUTH wrong error = %v, want ErrWrongPass", err)
		}
		if state.IsAuthenticated() {
			t.Fatal("IsAuthenticated() = true after failed AUTH, want false")
		}

		if _, err := executor.Execute(ctx, requestValue("GET", "name")); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("GET after failed AUTH error = %v, want ErrNoAuth", err)
		}
	})

	t.Run("AUTH failure after successful AUTH keeps the client authenticated", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 33)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		if _, err := executor.Execute(ctx, requestValue("AUTH", "secret")); err != nil {
			t.Fatalf("AUTH secret error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("AUTH", "wrong")); !errors.Is(err, ErrWrongPass) {
			t.Fatalf("AUTH wrong error = %v, want ErrWrongPass", err)
		}
		if !state.IsAuthenticated() {
			t.Fatal("IsAuthenticated() = false after failed re-auth, want true")
		}

		value, err := executor.Execute(ctx, requestValue("SET", "name", "Stash"))
		if err != nil {
			t.Fatalf("SET after failed re-auth error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})
	})

	t.Run("AUTH without configured password returns an error", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 4)

		if _, err := executor.Execute(ctx, requestValue("AUTH", "secret")); !errors.Is(err, ErrAuthNotConfigured) {
			t.Fatalf("AUTH without requirepass error = %v, want ErrAuthNotConfigured", err)
		}
	})

	t.Run("unauthenticated clients cannot start replica handshake when password protection is enabled", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) {
			s.RequirePass = "secret"
		})
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 5)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		if _, err := handle(ctx, executor, requestValue("REPLCONF", "listening-port", "6380"), false); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("REPLCONF listening-port error = %v, want ErrNoAuth", err)
		}
		if _, err := handle(ctx, executor, requestValue("PSYNC", "?", "-1"), false); !errors.Is(err, ErrNoAuth) {
			t.Fatalf("PSYNC error = %v, want ErrNoAuth", err)
		}
		if state.IsReplica() {
			t.Fatal("IsReplica() = true after rejected handshake, want false")
		}
	})

	t.Run("authenticated clients may perform replica handshake on protected masters", func(t *testing.T) {
		executor := newTestExecutorWith(func(s *server.Services) {
			s.RequirePass = "secret"
		})
		ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 5)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		value, err := executor.Execute(ctx, requestValue("AUTH", "secret"))
		if err != nil {
			t.Fatalf("AUTH error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})

		result, err := handle(ctx, executor, requestValue("REPLCONF", "listening-port", "6380"), false)
		if err != nil {
			t.Fatalf("REPLCONF listening-port error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.SimpleString{Value: "OK"})

		result, err = handle(ctx, executor, requestValue("PSYNC", "?", "-1"), false)
		if err != nil {
			t.Fatalf("PSYNC error = %v", err)
		}
		if len(result.Responses) != 2 {
			t.Fatalf("len(result.Responses) = %d, want 2", len(result.Responses))
		}
		if !state.IsReplica() {
			t.Fatal("IsReplica() = false after PSYNC, want true")
		}
		if got := executor.master.Count(); got != 1 {
			t.Fatalf("%d replicas registered after PSYNC, want 1", got)
		}
		if !state.IsAuthenticated() {
			t.Fatal("IsAuthenticated() = false after authenticated PSYNC, want true")
		}
	})
}

func TestAuthIsRequiredEvenWhenTheExecutorHasNoPassword(t *testing.T) {
	// A server that requires a password creates each client unauthenticated and
	// hands the password to the executor separately. When that hand-off is lost
	// the client is still held to AUTH and PING, and AUTH cannot succeed.
	tests := []struct {
		name    string
		request []string
		want    protocol.Value
		wantErr error
	}{
		{name: "PING is answered", request: []string{"PING"}, want: protocol.SimpleString{Value: "PONG"}},
		{name: "GET is refused", request: []string{"GET", "name"}, wantErr: ErrNoAuth},
		{name: "SET is refused", request: []string{"SET", "name", "Stash"}, wantErr: ErrNoAuth},
		{name: "MULTI is refused", request: []string{"MULTI"}, wantErr: ErrNoAuth},
		{name: "AUTH does not authenticate", request: []string{"AUTH", "secret"}, wantErr: ErrAuthNotConfigured},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutor()
			ctx := withUnauthenticatedClientStateForExecutor(context.Background(), executor, 1)
			state, _ := clientOfContext(ctx)

			value, err := executor.Execute(ctx, requestValue(tt.request...))
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("%s error = %v (reply %#v), want %v", tt.request[0], err, value, tt.wantErr)
				}
			} else {
				if err != nil {
					t.Fatalf("%s error = %v", tt.request[0], err)
				}
				assertValueEqual(t, value, tt.want)
			}
			if state.IsAuthenticated() {
				t.Fatalf("IsAuthenticated() = true after %s, want false", tt.request[0])
			}
			if _, ok, _ := executor.store.Get("name"); ok {
				t.Fatalf("%s stored a key, want nothing to run", tt.request[0])
			}
		})
	}
}

// handleSet runs SET name Stash through Handle with call, as the server runs a
// request, and returns its reply, whether the key was stored, and the error.
func handleSet(t *testing.T, executor *Executor, call server.Call) (protocol.Value, bool, error) {
	t.Helper()

	result, err := executor.Handle(context.Background(), call, requestValue("SET", "name", "Stash"))
	_, stored, _ := executor.store.Get("name")
	var reply protocol.Value
	if len(result.Responses) == 1 {
		reply = result.Responses[0]
	}
	return reply, stored, err
}

func TestAClientRequestWithoutClientStateIsRefused(t *testing.T) {
	for _, requirePass := range []string{"", "secret"} {
		name := "on a server without a password"
		if requirePass != "" {
			name = "on a server with a password"
		}
		t.Run(name, func(t *testing.T) {
			executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = requirePass })

			reply, stored, err := handleSet(t, executor, server.Call{Origin: record.OriginClient})
			if !errors.Is(err, errNoClientState) || stored {
				t.Fatalf("SET = (%#v, stored %v, error %v), want errNoClientState and nothing stored", reply, stored, err)
			}
		})
	}
}

func TestACallWithoutAnOriginIsRefused(t *testing.T) {
	// The zero Origin has none of an Origin's rights, NeedsAuth included, so a
	// Call that forgets to set one must not run as if it needed no AUTH. Nor
	// may a Call claim the server's own Origin, which no request has.
	tests := []struct {
		name string
		call func(*Executor) server.Call
		want error
	}{
		{name: "the zero Call", call: func(*Executor) server.Call { return server.Call{} }, want: errNoOrigin},
		{name: "an authenticated client's Call without its Origin", call: func(executor *Executor) server.Call {
			return server.Call{Client: newTestClientState(executor, 1)}
		}, want: errNoOrigin},
		{name: "a Call with the server's own Origin", call: func(*Executor) server.Call {
			return server.Call{Origin: record.OriginServer}
		}, want: errServerOrigin},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })

			reply, stored, err := handleSet(t, executor, tt.call(executor))
			if !errors.Is(err, tt.want) || stored {
				t.Fatalf("SET = (%#v, stored %v, error %v), want %v and nothing stored", reply, stored, err, tt.want)
			}
		})
	}
}

func TestAnUnauthenticatedClientStateNeverRunsACommand(t *testing.T) {
	// Only the Master's replication stream and AOF replay run without AUTH, and
	// neither comes from a client. A request that carried an unauthenticated
	// Client state used to pass the auth gate when its context also carried the
	// replication-origin flag; a Call has one Origin, and one that is not a
	// client's is refused if it carries a Client state.
	tests := []struct {
		name            string
		origin          record.Origin
		unauthenticated bool
		wantErr         error
	}{
		{name: "a client that has not authenticated is refused", origin: record.OriginClient, unauthenticated: true, wantErr: ErrNoAuth},
		{name: "its Client state lent to the Master's stream is refused", origin: record.OriginMaster, unauthenticated: true, wantErr: errClientStateWithoutClientOrigin},
		{name: "its Client state lent to AOF replay is refused", origin: record.OriginReplay, unauthenticated: true, wantErr: errClientStateWithoutClientOrigin},
		{name: "the Master's stream, which has no Client state, runs", origin: record.OriginMaster},
		{name: "AOF replay, which has no Client state, runs", origin: record.OriginReplay},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutorWith(func(s *server.Services) { s.RequirePass = "secret" })
			call := server.Call{Origin: tt.origin}
			if tt.unauthenticated {
				call.Client = newTestClientState(executor, 6)
				call.Client.SetAuthenticated(false)
			}

			reply, stored, err := handleSet(t, executor, call)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) || stored {
					t.Fatalf("SET = (%#v, stored %v, error %v), want %v and nothing stored", reply, stored, err, tt.wantErr)
				}
				return
			}
			if err != nil || !stored {
				t.Fatalf("SET = (%#v, stored %v, error %v), want it to run", reply, stored, err)
			}
			assertValueEqual(t, reply, protocol.SimpleString{Value: "OK"})
		})
	}
}

func TestExecutorXAddAutoGeneratesIDs(t *testing.T) {
	executor := newTestExecutor()

	first, err := executor.Execute(clientContext(executor), requestValue("XADD", "events", "*", "field", "one"))
	if err != nil {
		t.Fatalf("first XADD error = %v", err)
	}
	second, err := executor.Execute(clientContext(executor), requestValue("XADD", "events", "*", "field", "two"))
	if err != nil {
		t.Fatalf("second XADD error = %v", err)
	}

	firstIDText := mustBulkStringText(t, first)
	secondIDText := mustBulkStringText(t, second)

	firstID, err := storageParseStreamIDForTest(firstIDText)
	if err != nil {
		t.Fatalf("parse first ID error = %v", err)
	}
	secondID, err := storageParseStreamIDForTest(secondIDText)
	if err != nil {
		t.Fatalf("parse second ID error = %v", err)
	}
	if secondID.milliseconds < firstID.milliseconds || (secondID.milliseconds == firstID.milliseconds && secondID.sequence <= firstID.sequence) {
		t.Fatalf("second auto-generated ID %q is not greater than first ID %q", secondIDText, firstIDText)
	}
}

func storageParseStreamIDForTest(raw string) (struct{ milliseconds, sequence int64 }, error) {
	parts := strings.Split(raw, "-")
	if len(parts) != 2 {
		return struct{ milliseconds, sequence int64 }{}, errors.New("invalid stream ID")
	}
	milliseconds, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return struct{ milliseconds, sequence int64 }{}, err
	}
	sequence, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return struct{ milliseconds, sequence int64 }{}, err
	}
	return struct{ milliseconds, sequence int64 }{milliseconds: milliseconds, sequence: sequence}, nil
}

func TestExecutorBLPop(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Executor)
	}{
		{name: "unblocks on regular push"},
		{
			name: "unblocks when maxmemory is enabled",
			configure: func(executor *Executor) {
				executor.store.ConfigureMaxMemory(nil, 1<<20, 16)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutor()
			if tt.configure != nil {
				tt.configure(executor)
			}

			pushErrCh := make(chan error, 1)
			go func() {
				time.Sleep(20 * time.Millisecond)
				_, err := executor.Execute(clientContext(executor), requestValue("RPUSH", "jobs", "build"))
				pushErrCh <- err
			}()

			ctx, cancel := context.WithTimeout(clientContext(executor), time.Second)
			defer cancel()

			value, err := executor.Execute(ctx, requestValue("BLPOP", "jobs"))
			if err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			if pushErr := <-pushErrCh; pushErr != nil {
				t.Fatalf("RPUSH error = %v", pushErr)
			}

			assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
				protocol.BulkString{Data: []byte("jobs")},
				protocol.BulkString{Data: []byte("build")},
			}})
		})
	}
}

func TestOnlyAClientCommandCanInvalidateItsActiveQueue(t *testing.T) {
	executor := newTestExecutor()
	state := newTestClientState(executor, 1)
	call := server.Call{Origin: record.OriginClient, Client: state}
	reject := func(call server.Call) {
		t.Helper()
		if _, err := executor.Handle(context.Background(), call, protocol.Array{}); err == nil {
			t.Fatal("accepted empty command")
		}
	}
	reject(call)
	if state.TransactionDirty() {
		t.Fatal("marked a transaction dirty outside MULTI")
	}
	state.BeginTransaction()
	state.EnqueueCommand("PING", nil)
	reject(server.Call{Origin: record.OriginClient})
	reject(server.Call{Origin: record.OriginReplay, Client: state})
	if state.TransactionDirty() || len(state.TxQueue) != 1 {
		t.Fatal("an invalid call changed the client queue")
	}
	reject(call)
	if !state.TransactionDirty() || state.TxQueue != nil {
		t.Fatal("invalid command left an executable queue")
	}
}

func TestExecutorTransactions(t *testing.T) {
	t.Run("MULTI queues commands until EXEC", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		value, err := executor.Execute(ctx, requestValue("MULTI"))
		if err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})

		value, err = executor.Execute(ctx, requestValue("SET", "name", "Stash"))
		if err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "QUEUED"})

		value, err = executor.Execute(ctx, requestValue("GET", "name"))
		if err != nil {
			t.Fatalf("queued GET error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "QUEUED"})

		value, err = executor.Execute(ctx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.BulkString{Data: []byte("Stash")},
		}})
	})

	t.Run("EXEC includes per-command errors", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "bad", "hello")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("INCR", "bad")); err != nil {
			t.Fatalf("queued INCR error = %v", err)
		}

		value, err := executor.Execute(ctx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.ErrorValue{Message: "ERR value is not an integer or out of range"},
		}})
	})

	t.Run("empty EXEC returns an empty array", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}

		value, err := executor.Execute(ctx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{}})
	})

	t.Run("transaction state errors use Redis-compatible sentinels", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrExecWithoutMulti) {
			t.Fatalf("EXEC error = %v, want ErrExecWithoutMulti", err)
		}
		if _, err := executor.Execute(ctx, requestValue("DISCARD")); !errors.Is(err, ErrDiscardWithoutMulti) {
			t.Fatalf("DISCARD error = %v, want ErrDiscardWithoutMulti", err)
		}
		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("first MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("MULTI")); !errors.Is(err, ErrMultiNested) {
			t.Fatalf("nested MULTI error = %v, want ErrMultiNested", err)
		}
	})

	t.Run("WATCH aborts EXEC after another client modifies a watched key", func(t *testing.T) {
		executor := newTestExecutor()
		watcherCtx := withClientStateForExecutor(context.Background(), executor, 1)
		writerCtx := withClientStateForExecutor(context.Background(), executor, 2)

		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "counter")); err != nil {
			t.Fatalf("WATCH error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("SET", "counter", "2")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("SET", "counter", "1")); err != nil {
			t.Fatalf("writer SET error = %v", err)
		}

		value, err := executor.Execute(watcherCtx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Null: true})

		value, err = executor.Execute(watcherCtx, requestValue("GET", "counter"))
		if err != nil {
			t.Fatalf("GET after aborted EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("1")})
	})

	t.Run("repeated WATCH calls accumulate watched keys", func(t *testing.T) {
		executor := newTestExecutor()
		watcherCtx := withClientStateForExecutor(context.Background(), executor, 1)
		writerCtx := withClientStateForExecutor(context.Background(), executor, 2)

		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "alpha")); err != nil {
			t.Fatalf("WATCH alpha error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "beta")); err != nil {
			t.Fatalf("WATCH beta error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("SET", "beta", "1")); err != nil {
			t.Fatalf("writer SET beta error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("SET", "alpha", "2")); err != nil {
			t.Fatalf("queued SET alpha error = %v", err)
		}

		value, err := executor.Execute(watcherCtx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Null: true})
	})

	t.Run("WATCH on an untouched missing key still allows EXEC", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("WATCH", "missing")); err != nil {
			t.Fatalf("WATCH error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "missing", "1")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}

		value, err := executor.Execute(ctx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{protocol.SimpleString{Value: "OK"}}})

		value, err = executor.Execute(ctx, requestValue("GET", "missing"))
		if err != nil {
			t.Fatalf("GET after EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("1")})
	})

	t.Run("DISCARD clears queued state so later commands execute immediately", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "temp", "discarded")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		value, err := executor.Execute(ctx, requestValue("DISCARD"))
		if err != nil {
			t.Fatalf("DISCARD error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})

		if state.InTransactionActive() {
			t.Fatal("InTransactionActive() = true after DISCARD, want false")
		}
		if state.TxQueue != nil {
			t.Fatalf("TxQueue = %#v after DISCARD, want nil", state.TxQueue)
		}

		value, err = executor.Execute(ctx, requestValue("SET", "after-discard", "1"))
		if err != nil {
			t.Fatalf("SET after DISCARD error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})

		value, err = executor.Execute(ctx, requestValue("GET", "temp"))
		if err != nil {
			t.Fatalf("GET temp error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Null: true})

		value, err = executor.Execute(ctx, requestValue("GET", "after-discard"))
		if err != nil {
			t.Fatalf("GET after-discard error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("1")})
	})

	t.Run("DISCARD clears dirty transaction state for the next MULTI", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)
		state, ok := clientOfContext(ctx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no state")
		}

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("first MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("NOPE")); err == nil {
			t.Fatal("NOPE error = nil, want unknown command error")
		}
		if !state.TransactionDirty() {
			t.Fatal("TransactionDirty() = false after queue-time error, want true")
		}

		value, err := executor.Execute(ctx, requestValue("DISCARD"))
		if err != nil {
			t.Fatalf("DISCARD error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})
		if state.TransactionDirty() {
			t.Fatal("TransactionDirty() = true after DISCARD, want false")
		}

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("second MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "clean", "1")); err != nil {
			t.Fatalf("queued clean SET error = %v", err)
		}

		value, err = executor.Execute(ctx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{protocol.SimpleString{Value: "OK"}}})
	})

	t.Run("DISCARD clears failed watch state for the next transaction", func(t *testing.T) {
		executor := newTestExecutor()
		watcherCtx := withClientStateForExecutor(context.Background(), executor, 1)
		writerCtx := withClientStateForExecutor(context.Background(), executor, 2)
		state, ok := clientOfContext(watcherCtx)
		if !ok || state == nil {
			t.Fatal("clientOfContext() returned no watcher state")
		}

		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "counter")); err != nil {
			t.Fatalf("WATCH error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("SET", "counter", "1")); err != nil {
			t.Fatalf("writer SET error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("SET", "counter", "2")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		if !state.TransactionFailed() {
			t.Fatal("TransactionFailed() = false before DISCARD, want true")
		}

		value, err := executor.Execute(watcherCtx, requestValue("DISCARD"))
		if err != nil {
			t.Fatalf("DISCARD error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "OK"})
		if state.TransactionFailed() {
			t.Fatal("TransactionFailed() = true after DISCARD, want false")
		}

		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("second MULTI error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("SET", "counter", "3")); err != nil {
			t.Fatalf("queued SET after DISCARD error = %v", err)
		}

		value, err = executor.Execute(watcherCtx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC after DISCARD error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{protocol.SimpleString{Value: "OK"}}})

		value, err = executor.Execute(watcherCtx, requestValue("GET", "counter"))
		if err != nil {
			t.Fatalf("GET counter error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("3")})
	})

	t.Run("WATCH invalidation before MULTI still aborts EXEC", func(t *testing.T) {
		executor := newTestExecutor()
		watcherCtx := withClientStateForExecutor(context.Background(), executor, 1)
		writerCtx := withClientStateForExecutor(context.Background(), executor, 2)

		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "counter")); err != nil {
			t.Fatalf("WATCH error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("SET", "counter", "1")); err != nil {
			t.Fatalf("writer SET error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}

		value, err := executor.Execute(watcherCtx, requestValue("SET", "counter", "2"))
		if err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "QUEUED"})

		value, err = executor.Execute(watcherCtx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Null: true})

		value, err = executor.Execute(watcherCtx, requestValue("GET", "counter"))
		if err != nil {
			t.Fatalf("GET after aborted EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("1")})
	})

	t.Run("multi-key DEL only touches watchers for removed keys", func(t *testing.T) {
		executor := newTestExecutor()
		watcherCtx := withClientStateForExecutor(context.Background(), executor, 1)
		writerCtx := withClientStateForExecutor(context.Background(), executor, 2)

		if _, err := executor.Execute(watcherCtx, requestValue("WATCH", "watched")); err != nil {
			t.Fatalf("WATCH error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(watcherCtx, requestValue("SET", "watched", "2")); err != nil {
			t.Fatalf("queued SET error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("SET", "other", "1")); err != nil {
			t.Fatalf("writer SET error = %v", err)
		}
		if _, err := executor.Execute(writerCtx, requestValue("DEL", "other", "watched")); err != nil {
			t.Fatalf("writer DEL error = %v", err)
		}

		value, err := executor.Execute(watcherCtx, requestValue("EXEC"))
		if err != nil {
			t.Fatalf("EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.Array{Elements: []protocol.Value{protocol.SimpleString{Value: "OK"}}})

		value, err = executor.Execute(watcherCtx, requestValue("GET", "watched"))
		if err != nil {
			t.Fatalf("GET after EXEC error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Data: []byte("2")})
	})

	t.Run("WATCH is rejected inside MULTI", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("WATCH", "counter")); !errors.Is(err, ErrWatchInsideMulti) {
			t.Fatalf("WATCH error = %v, want ErrWatchInsideMulti", err)
		}
	})

	t.Run("queue-time validation errors abort EXEC", func(t *testing.T) {
		executor := newTestExecutor()
		state := newTestClientState(executor, 1)
		ctx := withClient(context.Background(), state)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "before", "discard")); err != nil {
			t.Fatal(err)
		}
		if len(state.TxQueue) != 1 {
			t.Fatal("expected a command queued before the error")
		}
		if _, err := executor.Execute(ctx, requestValue("NOPE")); err == nil || err.Error() != "unknown command \"NOPE\"" {
			t.Fatalf("unknown command error = %v, want unknown command \"NOPE\"", err)
		}
		if state.TxQueue != nil {
			t.Error("queue retained after validation error")
		}
		value, err := executor.Execute(ctx, requestValue("SET", "name", "Stash"))
		if err != nil {
			t.Fatalf("queued SET after invalid command error = %v", err)
		}
		assertValueEqual(t, value, protocol.SimpleString{Value: "QUEUED"})
		if state.TxQueue != nil {
			t.Error("aborted transaction retained later arguments")
		}

		if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrExecAbort) {
			t.Fatalf("EXEC error = %v, want ErrExecAbort", err)
		}

		value, err = executor.Execute(ctx, requestValue("GET", "name"))
		if err != nil {
			t.Fatalf("GET after EXECABORT error = %v", err)
		}
		assertValueEqual(t, value, protocol.BulkString{Null: true})
	})

	t.Run("queue-time syntax errors are returned immediately", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := executor.Execute(ctx, requestValue("SET", "temp", "1", "NX", "10")); !errors.Is(err, ErrSyntax) {
			t.Fatalf("queued SET syntax error = %v, want ErrSyntax", err)
		}
		if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrExecAbort) {
			t.Fatalf("EXEC error = %v, want ErrExecAbort", err)
		}
	})

	t.Run("PSYNC is refused inside a transaction, which then aborts", func(t *testing.T) {
		tests := []struct {
			name string
			args []string
		}{
			{name: "the arguments a replica sends", args: []string{"?", "-1"}},
			// Redis checks only the arity of a NO_MULTI command inside MULTI.
			{name: "arguments PSYNC would reject outside MULTI", args: []string{"a", "b"}},
		}

		for _, tt := range tests {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				executor := newTestExecutor()
				ctx := withClientStateForExecutor(context.Background(), executor, 1)
				state, _ := clientOfContext(ctx)

				if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
					t.Fatalf("MULTI error = %v", err)
				}
				_, err := handle(ctx, executor, requestValue(append([]string{"PSYNC"}, tt.args...)...), false)
				if !errors.Is(err, ErrNotAllowedInTransaction) || err.Error() != "Command not allowed inside a transaction" {
					t.Fatalf("queued PSYNC %v error = %v, want ErrNotAllowedInTransaction", tt.args, err)
				}
				if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrExecAbort) {
					t.Fatalf("EXEC error = %v, want ErrExecAbort", err)
				}
				if state.IsReplica() {
					t.Fatal("IsReplica() = true after a refused PSYNC, want false")
				}
			})
		}
	})

	t.Run("queue-time malformed stream IDs abort EXEC", func(t *testing.T) {
		tests := []struct {
			name    string
			request protocol.Value
		}{
			{
				name:    "XADD malformed ID",
				request: requestValue("XADD", "events", "bad-id", "field", "value"),
			},
			{
				name:    "XREAD malformed ID",
				request: requestValue("XREAD", "STREAMS", "events", "bad-id"),
			},
		}

		for _, tt := range tests {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				executor := newTestExecutor()
				ctx := withClientStateForExecutor(context.Background(), executor, 1)

				if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
					t.Fatalf("MULTI error = %v", err)
				}
				if _, err := executor.Execute(ctx, tt.request); !errors.Is(err, ErrInvalidStreamID) {
					t.Fatalf("queued stream validation error = %v, want ErrInvalidStreamID", err)
				}
				if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrExecAbort) {
					t.Fatalf("EXEC error = %v, want ErrExecAbort", err)
				}
			})
		}
	})
}

func TestExecutorPubSub(t *testing.T) {
	t.Run("SUBSCRIBE then PUBLISH delivers message and returns subscriber count", func(t *testing.T) {
		executor := newTestExecutor()
		state := newTestClientState(executor, 1)
		outbound, subscriber := net.Pipe()
		defer func() { _ = subscriber.Close() }()
		state.BindOutput(output.New(outbound))
		defer state.Output().Close(nil)
		ctx := withClient(context.Background(), state)

		result, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false)
		if err != nil {
			t.Fatalf("SUBSCRIBE error = %v", err)
		}
		// The connection replies, which lets the messages held behind the
		// acknowledgement through.
		if err := state.Output().Reply(result.Responses...); err != nil {
			t.Fatalf("Reply() error = %v", err)
		}
		if len(result.Responses) != 1 {
			t.Fatalf("len(result.Responses) = %d, want 1", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "subscribe"},
			protocol.BulkString{Data: []byte("news")},
			protocol.Integer{Value: 1},
		}})

		published, err := executor.Execute(clientContext(executor), requestValue("PUBLISH", "news", "hello"))
		if err != nil {
			t.Fatalf("PUBLISH error = %v", err)
		}
		assertValueEqual(t, published, protocol.Integer{Value: 1})

		parser := protocol.NewParser(subscriber)
		if _, err := parser.Parse(); err != nil {
			t.Fatalf("Parse() acknowledgement error = %v", err)
		}
		message, err := parser.Parse()
		if err != nil {
			t.Fatalf("Parse() pushed message error = %v", err)
		}
		assertValueEqual(t, message, protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "message"},
			protocol.BulkString{Data: []byte("news")},
			protocol.BulkString{Data: []byte("hello")},
		}})
	})

	t.Run("duplicate SUBSCRIBE does not increase subscription count", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		first, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false)
		if err != nil {
			t.Fatalf("first SUBSCRIBE error = %v", err)
		}
		second, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false)
		if err != nil {
			t.Fatalf("second SUBSCRIBE error = %v", err)
		}

		assertValueEqual(t, first.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "subscribe"},
			protocol.BulkString{Data: []byte("news")},
			protocol.Integer{Value: 1},
		}})
		assertValueEqual(t, second.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "subscribe"},
			protocol.BulkString{Data: []byte("news")},
			protocol.Integer{Value: 1},
		}})
	})

	t.Run("UNSUBSCRIBE with no arguments removes all channels in sorted order", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "zulu", "alpha"), false); err != nil {
			t.Fatalf("SUBSCRIBE error = %v", err)
		}

		result, err := handle(ctx, executor, requestValue("UNSUBSCRIBE"), false)
		if err != nil {
			t.Fatalf("UNSUBSCRIBE error = %v", err)
		}
		if len(result.Responses) != 2 {
			t.Fatalf("len(result.Responses) = %d, want 2", len(result.Responses))
		}
		assertValueEqual(t, result.Responses[0], protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "unsubscribe"},
			protocol.BulkString{Data: []byte("alpha")},
			protocol.Integer{Value: 1},
		}})
		assertValueEqual(t, result.Responses[1], protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "unsubscribe"},
			protocol.BulkString{Data: []byte("zulu")},
			protocol.Integer{Value: 0},
		}})
	})

	t.Run("subscribed clients only allow PING SUBSCRIBE and UNSUBSCRIBE", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); err != nil {
			t.Fatalf("SUBSCRIBE error = %v", err)
		}

		pong, err := executor.Execute(ctx, requestValue("PING", "hello"))
		if err != nil {
			t.Fatalf("PING error = %v", err)
		}
		assertValueEqual(t, pong, protocol.BulkString{Data: []byte("hello")})

		if _, err := executor.Execute(ctx, requestValue("GET", "news")); !errors.Is(err, ErrSubscribedModeOnly) {
			t.Fatalf("GET error = %v, want ErrSubscribedModeOnly", err)
		}
		if _, err := executor.Execute(ctx, requestValue("MULTI")); !errors.Is(err, ErrSubscribedModeOnly) {
			t.Fatalf("MULTI error = %v, want ErrSubscribedModeOnly", err)
		}
		if _, err := executor.Execute(ctx, requestValue("WATCH", "news")); !errors.Is(err, ErrSubscribedModeOnly) {
			t.Fatalf("WATCH error = %v, want ErrSubscribedModeOnly", err)
		}
		if _, err := executor.Execute(ctx, requestValue("EXEC")); !errors.Is(err, ErrSubscribedModeOnly) {
			t.Fatalf("EXEC error = %v, want ErrSubscribedModeOnly", err)
		}
		if _, err := executor.Execute(ctx, requestValue("DISCARD")); !errors.Is(err, ErrSubscribedModeOnly) {
			t.Fatalf("DISCARD error = %v, want ErrSubscribedModeOnly", err)
		}
	})

	t.Run("PUBLISH skips disconnected subscribers and prunes the registry", func(t *testing.T) {
		executor := newTestExecutor()
		state := newTestClientState(executor, 1)
		ctx := withClient(context.Background(), state)

		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); err != nil {
			t.Fatalf("SUBSCRIBE error = %v", err)
		}

		state.Abandon()

		published, err := executor.Execute(clientContext(executor), requestValue("PUBLISH", "news", "hello"))
		if err != nil {
			t.Fatalf("PUBLISH error = %v", err)
		}
		assertValueEqual(t, published, protocol.Integer{Value: 0})
		if got := len(executor.pubSubRegistry.Subscribers("news")); got != 0 {
			t.Fatalf("len(Subscribers(news)) = %d after disconnected publish, want 0", got)
		}
		if state.IsSubscribed() {
			t.Fatal("IsSubscribed() = true after disconnected publish cleanup, want false")
		}
	})

	t.Run("SUBSCRIBE is rejected inside MULTI", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 1)

		if _, err := executor.Execute(ctx, requestValue("MULTI")); err != nil {
			t.Fatalf("MULTI error = %v", err)
		}
		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); !errors.Is(err, ErrSubscribeInsideMulti) {
			t.Fatalf("SUBSCRIBE error = %v, want ErrSubscribeInsideMulti", err)
		}
	})

	t.Run("SUBSCRIBE rejects empty channel names", func(t *testing.T) {
		executor := newTestExecutor()
		state := newTestClientState(executor, 1)
		ctx := withClient(context.Background(), state)

		_, err := handle(ctx, executor, requestValue("SUBSCRIBE", ""), false)
		if !errors.Is(err, ErrSyntax) {
			t.Fatalf("SUBSCRIBE empty channel error = %v, want ErrSyntax", err)
		}
		if state.IsSubscribed() {
			t.Fatal("IsSubscribed() = true after rejected empty-channel SUBSCRIBE, want false")
		}
	})

	t.Run("PUBLISH rejects empty channel names", func(t *testing.T) {
		executor := newTestExecutor()

		_, err := executor.Execute(clientContext(executor), requestValue("PUBLISH", "", "hello"))
		if !errors.Is(err, ErrSyntax) {
			t.Fatalf("PUBLISH empty channel error = %v, want ErrSyntax", err)
		}
	})

	t.Run("UNSUBSCRIBE rejects empty channel names without altering state", func(t *testing.T) {
		executor := newTestExecutor()
		state := newTestClientState(executor, 1)
		ctx := withClient(context.Background(), state)

		if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); err != nil {
			t.Fatalf("SUBSCRIBE news error = %v", err)
		}

		_, err := handle(ctx, executor, requestValue("UNSUBSCRIBE", ""), false)
		if !errors.Is(err, ErrSyntax) {
			t.Fatalf("UNSUBSCRIBE empty channel error = %v, want ErrSyntax", err)
		}
		if got := state.SubscriptionCount(); got != 1 {
			t.Fatalf("SubscriptionCount() = %d after rejected empty-channel UNSUBSCRIBE, want 1", got)
		}
	})
}

func BenchmarkExecutorPublish(b *testing.B) {
	for _, subscriberCount := range []int{1, 32, 256} {
		b.Run(fmt.Sprintf("subscribers=%d", subscriberCount), func(b *testing.B) {
			executor := newTestExecutor()
			for i := 0; i < subscriberCount; i++ {
				state := newTestClientState(executor, uint64(i+1))
				state.BindOutput(output.New(io.Discard))
				ctx := withClient(context.Background(), state)
				if _, err := handle(ctx, executor, requestValue("SUBSCRIBE", "news"), false); err != nil {
					b.Fatalf("SUBSCRIBE error = %v", err)
				}
				// Replying lets the messages held behind the acknowledgement through.
				if err := state.Output().Reply(); err != nil {
					b.Fatalf("Reply() error = %v", err)
				}
			}

			publishRequest := requestValue("PUBLISH", "news", "hello")
			publisher := clientContext(executor)
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				value, err := executor.Execute(publisher, publishRequest)
				if err != nil {
					b.Fatalf("PUBLISH error = %v", err)
				}
				if got, ok := value.(protocol.Integer); !ok || got.Value != int64(subscriberCount) {
					b.Fatalf("PUBLISH result = %#v, want %d subscribers", value, subscriberCount)
				}
			}
		})
	}
}

func BenchmarkExecutorDetailedPropagation(b *testing.B) {
	executor := newTestExecutor()
	request := requestValue("SET", "name", "Stash")
	ctx := clientContext(executor)
	call := callFromContext(ctx)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		result, err := executor.executeCall(ctx, call, request)
		if err != nil {
			b.Fatalf("executeCall() error = %v", err)
		}
		if len(result.Write.Frames(record.ToReplicas)) != 1 {
			b.Fatalf("len(result.Write.Frames(record.ToReplicas)) = %d, want 1", len(result.Write.Frames(record.ToReplicas)))
		}
	}
}

func TestDecodeRequest(t *testing.T) {
	tests := []struct {
		name   string
		value  protocol.Value
		want   *Request
		assert func(*testing.T, error)
	}{
		{
			name:  "bulk string command",
			value: requestValue("SET", "name", "Stash"),
			want:  &Request{Name: "SET", Args: [][]byte{[]byte("name"), []byte("Stash")}},
			assert: func(t *testing.T, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("DecodeRequest() error = %v", err)
				}
			},
		},
		{
			name: "mixed simple string and integer tokens",
			value: protocol.Array{Elements: []protocol.Value{
				protocol.SimpleString{Value: "PING"},
				protocol.Integer{Value: 42},
			}},
			want: &Request{Name: "PING", Args: [][]byte{[]byte("42")}},
			assert: func(t *testing.T, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("DecodeRequest() error = %v", err)
				}
			},
		},
		{
			name:  "null array rejected",
			value: protocol.Array{Null: true},
			assert: func(t *testing.T, err error) {
				t.Helper()
				var protocolErr ProtocolError
				if !errors.As(err, &protocolErr) {
					t.Fatalf("DecodeRequest() error = %v, want ProtocolError", err)
				}
			},
		},
		{
			name: "null bulk string token rejected",
			value: protocol.Array{Elements: []protocol.Value{
				protocol.BulkString{Data: []byte("GET")},
				protocol.BulkString{Null: true},
			}},
			assert: func(t *testing.T, err error) {
				t.Helper()
				var protocolErr ProtocolError
				if !errors.As(err, &protocolErr) {
					t.Fatalf("DecodeRequest() error = %v, want ProtocolError", err)
				}
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			request, err := DecodeRequest(tt.value)
			tt.assert(t, err)
			if tt.want == nil || err != nil {
				return
			}

			if request.Name != tt.want.Name {
				t.Fatalf("request.Name = %q, want %q", request.Name, tt.want.Name)
			}
			if len(request.Args) != len(tt.want.Args) {
				t.Fatalf("len(request.Args) = %d, want %d", len(request.Args), len(tt.want.Args))
			}
			for i := range request.Args {
				if string(request.Args[i]) != string(tt.want.Args[i]) {
					t.Fatalf("request.Args[%d] = %q, want %q", i, string(request.Args[i]), string(tt.want.Args[i]))
				}
			}
		})
	}
}

func TestSetRelativeExpiryPropagatesAsPXAT(t *testing.T) {
	extract := func(v protocol.Value) string {
		t.Helper()
		switch typed := v.(type) {
		case protocol.TextBulkString:
			return typed.Value
		case protocol.BulkString:
			return string(typed.Data)
		default:
			t.Fatalf("frame element type = %T, want bulk string", v)
			return ""
		}
	}

	t.Run("EX is rewritten to absolute PXAT for propagation and durability", func(t *testing.T) {
		executor := newTestExecutor()

		before := time.Now().UnixMilli()
		result, err := handle(clientContext(executor), executor, requestValue("SET", "name", "Stash", "EX", "100"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		after := time.Now().UnixMilli()

		// The rewritten PXAT must equal the deadline the handler actually stored,
		// not a value re-derived from a later clock read.
		storedExpiry := storedExpiryMillis(t, executor, "name")

		for name, frames := range map[string][]protocol.Value{"propagation": result.Write.Frames(record.ToReplicas), "durability": result.Write.Frames(record.ToAOF)} {
			if len(frames) != 1 {
				t.Fatalf("%s frames = %d, want 1", name, len(frames))
			}
			array, ok := frames[0].(protocol.Array)
			if !ok {
				t.Fatalf("%s frame type = %T, want Array", name, frames[0])
			}
			if len(array.Elements) != 5 {
				t.Fatalf("%s frame arity = %d, want 5 (SET key value PXAT ms)", name, len(array.Elements))
			}
			if got := extract(array.Elements[0]); got != "SET" {
				t.Fatalf("%s frame[0] = %q, want SET", name, got)
			}
			if got := extract(array.Elements[3]); got != "PXAT" {
				t.Fatalf("%s frame[3] = %q, want PXAT (relative EX must not be propagated verbatim)", name, got)
			}
			pxat, err := strconv.ParseInt(extract(array.Elements[4]), 10, 64)
			if err != nil {
				t.Fatalf("%s PXAT value not an integer: %v", name, err)
			}
			if pxat < before+100_000 || pxat > after+100_000 {
				t.Fatalf("%s PXAT = %d, want within [%d, %d]", name, pxat, before+100_000, after+100_000)
			}
			if pxat != storedExpiry {
				t.Fatalf("%s PXAT = %d, want exactly the stored deadline %d (no clock drift)", name, pxat, storedExpiry)
			}
		}
	})

	t.Run("SET without expiry keeps its verbatim frame", func(t *testing.T) {
		executor := newTestExecutor()
		result, err := handle(clientContext(executor), executor, requestValue("SET", "name", "Stash"), false)
		if err != nil {
			t.Fatalf("handle() error = %v", err)
		}
		assertPropagationFrames(t, result.Write.Frames(record.ToReplicas), requestValue("SET", "name", "Stash"))
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("SET", "name", "Stash"))
	})

	t.Run("rewritten PXAT frame is accepted on replay and preserves the value", func(t *testing.T) {
		executor := newTestExecutor()
		future := strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)
		result, err := handle(clientContext(executor), executor, requestValue("SET", "k", "v", "PXAT", future), false)
		if err != nil {
			t.Fatalf("handle(SET PXAT) error = %v", err)
		}
		assertValueEqual(t, result.Responses[0], protocol.SimpleString{Value: "OK"})

		got, err := handle(clientContext(executor), executor, requestValue("GET", "k"), false)
		if err != nil {
			t.Fatalf("handle(GET) error = %v", err)
		}
		assertValueEqual(t, got.Responses[0], protocol.BulkString{Data: []byte("v")})
	})
}

func TestXAddAutoIDIsLoggedAsTheGeneratedID(t *testing.T) {
	// The command frame in the AOF is replayed at startup. Logging XADD's "*"
	// verbatim makes replay mint a fresh ID from the clock at that moment, so
	// every auto-ID entry came back under a different ID after a restart.
	t.Run("auto ID is replaced by the ID that was generated", func(t *testing.T) {
		executor := newTestExecutor()
		result, err := handle(clientContext(executor), executor, requestValue("XADD", "events", "*", "type", "start"), false)
		if err != nil {
			t.Fatalf("handle(XADD *) error = %v", err)
		}
		id, ok := result.Responses[0].(protocol.TextBulkString)
		if !ok || id.Value == "" || id.Value == "*" {
			t.Fatalf("XADD * reply = %#v, want the generated ID", result.Responses[0])
		}
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("XADD", "events", id.Value, "type", "start"))

		// Replaying the logged frame recreates the entry under the same ID.
		replayed := newTestExecutor()
		frame, ok := result.Write.Frames(record.ToAOF)[0].(protocol.Array)
		if !ok {
			t.Fatalf("AOF command frame = %#v, want an array", result.Write.Frames(record.ToAOF)[0])
		}
		if _, err := handle(withOrigin(context.Background(), record.OriginReplay), replayed, frame, false); err != nil {
			t.Fatalf("replaying the logged frame: %v", err)
		}
		entries, err := replayed.store.XRead("events", "0-0")
		if err != nil || len(entries) != 1 || entries[0].ID != id.Value {
			t.Fatalf("XRead after replay = (%#v, %v), want one entry with ID %q", entries, err, id.Value)
		}
	})

	t.Run("an XADD queued in a transaction is logged with its generated ID", func(t *testing.T) {
		executor := newTestExecutor()
		ctx := withClientStateForExecutor(context.Background(), executor, 3)
		for _, step := range []protocol.Value{
			requestValue("MULTI"),
			requestValue("XADD", "events", "*", "type", "start"),
		} {
			if _, err := handle(ctx, executor, step, false); err != nil {
				t.Fatalf("handle(%v) error = %v", step, err)
			}
		}
		result, err := handle(ctx, executor, requestValue("EXEC"), false)
		if err != nil {
			t.Fatalf("handle(EXEC) error = %v", err)
		}
		replies, ok := result.Responses[0].(protocol.Array)
		if !ok || len(replies.Elements) != 1 {
			t.Fatalf("EXEC reply = %#v, want one queued reply", result.Responses[0])
		}
		id, ok := replies.Elements[0].(protocol.TextBulkString)
		if !ok || id.Value == "" || id.Value == "*" {
			t.Fatalf("queued XADD reply = %#v, want the generated ID", replies.Elements[0])
		}
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("XADD", "events", id.Value, "type", "start"))
	})

	t.Run("an explicit ID keeps its verbatim frame", func(t *testing.T) {
		executor := newTestExecutor()
		result, err := handle(clientContext(executor), executor, requestValue("XADD", "events", "5-1", "type", "start"), false)
		if err != nil {
			t.Fatalf("handle(XADD 5-1) error = %v", err)
		}
		assertPropagationFrames(t, result.Write.Frames(record.ToAOF), requestValue("XADD", "events", "5-1", "type", "start"))
	})
}

func TestARequestExecutedAgainLogsOnlyItsOwnEffects(t *testing.T) {
	// A request's effects belong to one execution. A request executed a second
	// time, as a pooled or retried one would be, must not log the evictions of
	// the first a second time.
	executor := newTestExecutor()
	ctx := clientContext(executor)
	payload := strings.Repeat("x", 96)
	if _, err := executor.Execute(ctx, requestValue("SET", "cold", payload)); err != nil {
		t.Fatalf("initial SET error = %v", err)
	}
	executor.store.ConfigureMaxMemory(nil, 1<<30, 16)
	baseline := executor.store.UsedMemory()
	executor.store.ConfigureMaxMemory(nil, baseline+baseline/2, 16)
	time.Sleep(2 * time.Millisecond)

	request, err := decodeCall(callFromContext(ctx), requestValue("SET", "hot!", payload))
	if err != nil {
		t.Fatalf("decodeCall() error = %v", err)
	}
	if _, err := executor.executeRequestDetailed(ctx, request, true); err != nil {
		t.Fatalf("first SET error = %v", err)
	}
	assertPropagationFrames(t, request.write.Frames(record.ToAOF), requestValue("SET", "hot!", payload), requestValue("DEL", "cold"))

	if _, err := executor.executeRequestDetailed(ctx, request, true); err != nil {
		t.Fatalf("second SET error = %v", err)
	}
	assertPropagationFrames(t, request.write.Frames(record.ToReplicas), requestValue("SET", "hot!", payload))
	assertPropagationFrames(t, request.write.Frames(record.ToAOF), requestValue("SET", "hot!", payload))
}

func TestPSyncThatEXECRunsIsRefused(t *testing.T) {
	// Queueing refuses PSYNC, so EXEC never runs one. Should it, the attach cut
	// would wait forever for the gate EXEC holds, so PSYNC refuses itself too.
	executor := newTestExecutor()
	ctx := withClientStateForExecutor(context.Background(), executor, 1)
	state, _ := clientOfContext(ctx)

	request := &Request{Name: "PSYNC", Args: [][]byte{[]byte("?"), []byte("-1")}, client: state, inTransaction: true, origin: record.OriginClient}
	_, err := executor.executeRequestDetailed(ctx, request, false)
	if !errors.Is(err, ErrNotAllowedInTransaction) {
		t.Fatalf("PSYNC run by EXEC error = %v, want ErrNotAllowedInTransaction", err)
	}
	if state.IsReplica() || executor.master.Count() != 0 {
		t.Fatalf("after a refused PSYNC IsReplica() = %v with %d replicas registered, want false and 0", state.IsReplica(), executor.master.Count())
	}
}

func TestAReplicaIsNeitherSubscribedNorMadeAMonitor(t *testing.T) {
	// A replica's connection carries the replication stream alone, which a
	// pushed message or MONITOR event would corrupt. As in Redis, MONITOR from a
	// replica is ignored without a reply, and SUBSCRIBE closes the replica, as
	// Redis closes a replica whose command produces a reply.
	tests := []struct {
		name        string
		request     []string
		wantErr     error
		wantReplies int
	}{
		{name: "SUBSCRIBE", request: []string{"SUBSCRIBE", "news"}, wantErr: server.ErrCloseConnection},
		{name: "MONITOR", request: []string{"MONITOR"}},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutorWith(func(*server.Services) {})
			ctx := withClientStateForExecutor(context.Background(), executor, 1)
			state, _ := clientOfContext(ctx)
			state.PromoteToReplica()

			result, err := handle(ctx, executor, requestValue(tt.request...), true)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("%v from a replica error = %v, want %v", tt.request, err, tt.wantErr)
			}
			if len(result.Responses) != tt.wantReplies {
				t.Fatalf("%v from a replica: %d replies, want %d", tt.request, len(result.Responses), tt.wantReplies)
			}
			if state.IsSubscribed() || state.IsMonitoring() {
				t.Fatalf("%v from a replica left it subscribed = %v, monitoring = %v; want neither", tt.request, state.IsSubscribed(), state.IsMonitoring())
			}
		})
	}
}

func TestPSyncFromAConnectionThatIsAlreadyAReplicaIsIgnored(t *testing.T) {
	// As in Redis, whose syncCommand returns without a reply for a client that
	// is already a replica, whatever it asks for. It used to be attached a
	// second time. Any other client is still refused the partial resync Stash
	// does not support.
	tests := []struct {
		name    string
		replica bool
		args    []string
		wantErr error
	}{
		{name: "a replica asking for a full resync", replica: true, args: []string{"?", "-1"}},
		{name: "a replica asking for a partial resync", replica: true, args: []string{"8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb", "100"}},
		{name: "a client asking for a partial resync", args: []string{"8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb", "100"}, wantErr: ErrSyntax},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			executor := newTestExecutor()
			ctx := withClientStateForExecutor(context.Background(), executor, 1)
			state, _ := clientOfContext(ctx)
			if tt.replica {
				state.PromoteToReplica()
			}

			result, err := handle(ctx, executor, requestValue(append([]string{"PSYNC"}, tt.args...)...), true)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("PSYNC %v error = %v, want %v", tt.args, err, tt.wantErr)
			}
			if len(result.Responses) != 0 || executor.master.Count() != 0 {
				t.Fatalf("PSYNC %v: %d replies, %d replicas registered; want none and 0", tt.args, len(result.Responses), executor.master.Count())
			}
		})
	}
}

// testServices is a Services whose every collaborator is a working stand-in:
// a new store and registries, a logger that discards, INFO's view of a lone
// master, no AOF, a Slowlog that records nothing, and a Recorder whose stand-in
// append-only file is always open, so writes are always ordered.
func testServices() server.Services {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := storage.NewStore()
	master := replication.NewMaster(store, nil, logger)
	recorder := record.New(master, logger)
	recorder.SetLog(&recordtest.Log{})
	return server.Services{
		Store:            store,
		Logger:           logger,
		Watches:          server.NewWatchRegistry(),
		PubSub:           server.NewPubSubRegistry(),
		Slowlog:          server.NewSlowlogRegistry(),
		SlowlogThreshold: -1,
		Master:           master,
		Stats: func() server.Stats {
			return server.Stats{Role: "master", AOFLastWriteOK: true}
		},
		RewriteAOF: func(context.Context) error {
			return errors.New("append only file persistence is not enabled")
		},
		Recorder: recorder,
	}
}

// newRecordingTestExecutor builds an executor whose Recorder writes to
// stand-ins for the append-only file and the replication stream, and returns
// them, after configure has changed what a test needs.
func newRecordingTestExecutor(configure func(*server.Services)) (*Executor, *recordtest.Log, *recordtest.Stream) {
	log, stream := &recordtest.Log{}, &recordtest.Stream{}
	executor := newTestExecutorWith(func(s *server.Services) {
		s.Recorder = record.New(stream, s.Logger)
		s.Recorder.SetLog(log)
		if configure != nil {
			configure(s)
		}
	})
	return executor, log, stream
}

func newTestExecutor() *Executor {
	return newTestExecutorWith(nil)
}

// newTestExecutorWith builds an executor from testServices, after configure has
// changed what a test needs.
func newTestExecutorWith(configure func(*server.Services)) *Executor {
	services := testServices()
	if configure != nil {
		configure(&services)
	}
	executor, err := New(services)
	if err != nil {
		panic(err)
	}
	return executor
}

// clientContext is the context of a request from a client that has
// authenticated, or that needs no AUTH: it carries the Client state the server
// gives every connection, as every client request does. Each call is a new
// client, numbered 0 so that it shares no ID with the clients a test makes.
func clientContext(executor *Executor) context.Context {
	return withClientStateForExecutor(context.Background(), executor, 0)
}

// callContextKey carries the Call of a request a test runs through Execute or
// handle. Only tests use it: the server passes every Call to Handle, and no
// request state travels in the context.
type callContextKey struct{}

func callFromContext(ctx context.Context) server.Call {
	call, _ := ctx.Value(callContextKey{}).(server.Call)
	return call
}

// Execute runs a parsed RESP frame, unordered, with the Call that ctx carries,
// and returns its single reply: the way the command tests run a request.
func (e *Executor) Execute(ctx context.Context, value protocol.Value) (protocol.Value, error) {
	result, err := e.executeCall(ctx, callFromContext(ctx), value)
	if err != nil {
		return nil, err
	}
	if len(result.Responses) == 1 {
		return result.Responses[0], nil
	}

	return nil, fmt.Errorf("command: expected single response, got %d", len(result.Responses))
}

// testResult is what a test reads of a request it ran: its result and, when
// the request ran without Handle, the command frames its execution produced,
// which Handle would have recorded.
type testResult struct {
	server.ExecuteResult
	Write record.Write
}

// executeCall runs a parsed RESP frame as call describes it, admitted as Handle
// admits it but neither ordered against other requests nor recorded.
func (e *Executor) executeCall(ctx context.Context, call server.Call, value protocol.Value) (testResult, error) {
	request, err := decodeCall(call, value)
	if err != nil {
		return testResult{}, err
	}
	if err := e.admit(request); err != nil {
		return testResult{}, err
	}

	result, err := e.executeRequestDetailed(ctx, request, true)
	return testResult{ExecuteResult: result, Write: request.write}, err
}

// handle runs request with the Call ctx carries: through Handle, ordered and
// recorded as the server runs it (sequenced), or neither (not sequenced). Only
// a request that was not sequenced returns its Write.
func handle(ctx context.Context, executor *Executor, request protocol.Value, sequenced bool) (testResult, error) {
	call := callFromContext(ctx)
	if sequenced {
		result, err := executor.Handle(ctx, call, request)
		return testResult{ExecuteResult: result}, err
	}
	return executor.executeCall(ctx, call, request)
}

// withCall is ctx carrying call, for Execute and handle.
func withCall(ctx context.Context, call server.Call) context.Context {
	return context.WithValue(ctx, callContextKey{}, call)
}

// withClient is the context of a request from the client whose Client state is
// state.
func withClient(ctx context.Context, state *server.ClientState) context.Context {
	return withCall(ctx, server.Call{Client: state, Origin: record.OriginClient})
}

// withOrigin is the context of a request from origin, which carries no Client
// state: the Master's replication stream or AOF replay.
func withOrigin(ctx context.Context, origin record.Origin) context.Context {
	return withCall(ctx, server.Call{Origin: origin})
}

// clientOfContext returns the Client state of the request ctx carries.
func clientOfContext(ctx context.Context) (*server.ClientState, bool) {
	state := callFromContext(ctx).Client
	return state, state != nil
}

func withClientStateForExecutor(ctx context.Context, executor *Executor, id uint64) context.Context {
	return withClient(ctx, newTestClientState(executor, id))
}

func withUnauthenticatedClientStateForExecutor(ctx context.Context, executor *Executor, id uint64) context.Context {
	state := newTestClientState(executor, id)
	state.SetAuthenticated(false)
	return withClient(ctx, state)
}

func newTestClientState(executor *Executor, id uint64) *server.ClientState {
	state := &server.ClientState{ID: id, Authenticated: true}
	state.SetWatchRegistry(executor.watchRegistry)
	state.SetPubSubRegistry(executor.pubSubRegistry)
	return state
}

func newReplicaPeerStateForExecutor(executor *Executor, id uint64, conn net.Conn) *server.ClientState {
	state := newTestClientState(executor, id)
	state.PromoteToReplica()
	state.BindOutput(output.New(conn))
	return state
}

// acknowledgeGetAck is the replica at the far end of conn: it reads the next
// request, requires it to be REPLCONF GETACK *, and acknowledges offset for
// replica id in registry as soon as it has, which is what a replica does with
// GETACK.
func acknowledgeGetAck(conn net.Conn, registry *replication.Master, id uint64, offset int64) error {
	value, err := protocol.NewParser(conn).Parse()
	if err != nil {
		return fmt.Errorf("read GETACK: %w", err)
	}
	request, err := DecodeRequest(value)
	if err != nil {
		return fmt.Errorf("decode GETACK: %w", err)
	}
	if request.Name != "REPLCONF" || len(request.Args) != 2 || string(request.Args[0]) != "GETACK" || string(request.Args[1]) != "*" {
		return fmt.Errorf("request = %s %q, want REPLCONF GETACK *", request.Name, request.Args)
	}
	if !registry.Ack(id, offset) {
		return fmt.Errorf("replica %d is not registered", id)
	}
	return nil
}

// storedExpiryMillis returns the TTL deadline stored for a string key, or 0 for
// a key without one, read from the recreation commands of the keyspace image.
func storedExpiryMillis(t *testing.T, executor *Executor, key string) int64 {
	t.Helper()

	found, deadline := false, int64(0)
	_, err := executor.store.Image(nil).Recreate(func(args [][]byte) error {
		if string(args[1]) != key {
			return nil
		}
		found = true
		if len(args) == 5 && string(args[0]) == "SET" && string(args[3]) == "PXAT" {
			parsed, err := strconv.ParseInt(string(args[4]), 10, 64)
			deadline = parsed
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Recreate() error = %v", err)
	}
	if !found {
		t.Fatalf("key %q not found in the keyspace image", key)
	}
	return deadline
}

func requestValue(parts ...string) protocol.Value {
	elements := make([]protocol.Value, 0, len(parts))
	for _, part := range parts {
		elements = append(elements, protocol.BulkString{Data: []byte(part)})
	}
	return protocol.Array{Elements: elements}
}

func assertValueEqual(t *testing.T, got protocol.Value, want protocol.Value) {
	t.Helper()

	switch typedWant := want.(type) {
	case protocol.SimpleString:
		typedGot, ok := got.(protocol.SimpleString)
		if !ok {
			t.Fatalf("value type = %T, want %T", got, want)
		}
		if typedGot.Value != typedWant.Value {
			t.Fatalf("simple string = %q, want %q", typedGot.Value, typedWant.Value)
		}
	case protocol.BulkString:
		gotText, gotNull, ok := bulkStringContent(got)
		if !ok {
			t.Fatalf("value type = %T, want bulk-string-compatible type", got)
		}
		if gotNull != typedWant.Null {
			t.Fatalf("bulk string null = %v, want %v", gotNull, typedWant.Null)
		}
		if gotText != string(typedWant.Data) {
			t.Fatalf("bulk string = %q, want %q", gotText, string(typedWant.Data))
		}
	case protocol.TextBulkString:
		gotText, gotNull, ok := bulkStringContent(got)
		if !ok {
			t.Fatalf("value type = %T, want bulk-string-compatible type", got)
		}
		if gotNull != typedWant.Null {
			t.Fatalf("bulk string null = %v, want %v", gotNull, typedWant.Null)
		}
		if gotText != typedWant.Value {
			t.Fatalf("bulk string = %q, want %q", gotText, typedWant.Value)
		}
	case protocol.Integer:
		typedGot, ok := got.(protocol.Integer)
		if !ok {
			t.Fatalf("value type = %T, want %T", got, want)
		}
		if typedGot.Value != typedWant.Value {
			t.Fatalf("integer = %d, want %d", typedGot.Value, typedWant.Value)
		}
	case protocol.Array:
		typedGot, ok := got.(protocol.Array)
		if !ok {
			t.Fatalf("value type = %T, want %T", got, want)
		}
		if typedGot.Null != typedWant.Null {
			t.Fatalf("array null = %v, want %v", typedGot.Null, typedWant.Null)
		}
		if len(typedGot.Elements) != len(typedWant.Elements) {
			t.Fatalf("len(array) = %d, want %d", len(typedGot.Elements), len(typedWant.Elements))
		}
		for i := range typedWant.Elements {
			assertValueEqual(t, typedGot.Elements[i], typedWant.Elements[i])
		}
	case protocol.ErrorValue:
		typedGot, ok := got.(protocol.ErrorValue)
		if !ok {
			t.Fatalf("value type = %T, want %T", got, want)
		}
		if typedGot.Message != typedWant.Message {
			t.Fatalf("error message = %q, want %q", typedGot.Message, typedWant.Message)
		}
	default:
		t.Fatalf("unsupported wanted type %T", want)
	}
}

func mustBulkStringText(t *testing.T, value protocol.Value) string {
	t.Helper()

	text, isNull, ok := bulkStringContent(value)
	if !ok {
		t.Fatalf("value type = %T, want bulk-string-compatible type", value)
	}
	if isNull {
		t.Fatal("bulk string unexpectedly null")
	}

	return text
}

func bulkStringContent(value protocol.Value) (string, bool, bool) {
	switch typed := value.(type) {
	case protocol.BulkString:
		return string(typed.Data), typed.Null, true
	case protocol.TextBulkString:
		return typed.Value, typed.Null, true
	default:
		return "", false, false
	}
}

func assertPropagationFrames(t *testing.T, got []protocol.Value, want ...protocol.Value) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("len(propagation) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		assertValueEqual(t, got[i], want[i])
	}
}

// TestCommandSpecsAlwaysValidate locks the invariant the handlers rely on:
// executeRequestDetailed runs spec.validate before spec.handler/spec.detailed, so an
// executable command must register a validator. Handlers may then read their
// arguments without repeating the arity check. A new command registered with a
// handler but no validate would reach that handler unvalidated.
func TestCommandSpecsAlwaysValidate(t *testing.T) {
	executor := newTestExecutor()

	for name, spec := range executor.commands {
		t.Run(name, func(t *testing.T) {
			if spec.handler == nil && spec.detailed == nil {
				t.Skip("command has no executable handler")
			}
			if spec.validate == nil {
				t.Errorf("command %q registers a handler but no validate function", name)
			}
		})
	}
}

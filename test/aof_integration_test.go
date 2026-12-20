package test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/maltemindedal/stash/internal/config"
	stashlogger "github.com/maltemindedal/stash/internal/logger"
	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/record/recordtest"
	"github.com/maltemindedal/stash/internal/server"
	"github.com/maltemindedal/stash/internal/storage"
)

func TestIncrementKeepsItsOriginalDeadlineAcrossRestarts(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		cfg := aofConfig(base, filepath.Join(t.TempDir(), "counter.aof"))
		cfg.RequirePass = "secret"
		cfg.EvictionInterval = time.Hour // No background DEL to mask a replay error.
		ok := protocol.SimpleString{Value: "OK"}
		addr, stop, errCh := startTestServer(t, cfg)
		defer stop()
		conn, parser := dialClient(t, addr)
		assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "NOAUTH Authentication required."}, "INCR", "n")
		assertCommandResponse(t, conn, parser, ok, "AUTH", cfg.RequirePass)
		deadline := time.Now().Add(500 * time.Millisecond).UnixMilli()
		for _, key := range []string{"n", "late"} {
			assertCommandResponse(t, conn, parser, ok, "SET", key, "9", "PXAT", strconv.FormatInt(deadline, 10))
		}
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 10}, "INCR", "n")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		for time.Now().UnixMilli() <= deadline {
			time.Sleep(time.Until(time.UnixMilli(deadline + 1)))
		}
		for restart := 1; restart <= 2; restart++ {
			addr, stop, errCh := startTestServer(t, cfg)
			defer stop()
			conn, parser := dialClient(t, addr)
			assertCommandResponse(t, conn, parser, ok, "AUTH", cfg.RequirePass)
			assertCommandResponse(t, conn, parser, protocol.BulkString{Null: true}, "GET", "n")
			if restart == 1 {
				assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "INCR", "late")
			}
			assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("1")}, "GET", "late")
			closeTestResource(t, conn)
			stop()
			waitForServerStop(t, errCh)
		}
	})
}

func TestExpiringBitmapAndHyperLogLogDoNotReturnAfterRestart(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		cfg := aofConfig(base, filepath.Join(t.TempDir(), "strings.aof"))
		cfg.EvictionInterval = time.Hour // A sweep must not hide a missing guard.
		addr, stop, errCh := startTestServer(t, cfg)
		defer stop()
		conn, parser := dialClient(t, addr)
		ok := protocol.SimpleString{Value: "OK"}
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "PFADD", "source", "one")
		hll := bulkText(t, roundTrip(t, conn, parser, "GET", "source"))
		deadline := time.Now().Add(time.Second).UnixMilli()
		until := strconv.FormatInt(deadline, 10)
		assertCommandResponse(t, conn, parser, ok, "SET", "bits", "a", "PXAT", until)
		assertCommandResponse(t, conn, parser, ok, "SET", "visitors", hll, "PXAT", until)
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 0}, "SETBIT", "bits", "8", "1")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "PFADD", "visitors", "two")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 2}, "PFCOUNT", "visitors")
		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte{'a', 128}}, "GET", "bits")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		for time.Now().UnixMilli() <= deadline {
			time.Sleep(time.Until(time.UnixMilli(deadline + 1)))
		}
		for restart := 1; restart <= 2; restart++ {
			addr, stop, errCh := startTestServer(t, cfg)
			defer stop()
			conn, parser := dialClient(t, addr)
			if restart == 1 {
				for _, key := range []string{"bits", "visitors"} {
					t.Run(key, func(t *testing.T) {
						assertCommandResponse(t, conn, parser, protocol.BulkString{Null: true}, "GET", key)
					})
				}
				assertCommandResponse(t, conn, parser, protocol.Integer{Value: 0}, "SETBIT", "bits", "7", "1")
				assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "PFADD", "visitors", "new")
			}
			assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte{1}}, "GET", "bits")
			assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "PFCOUNT", "visitors")
			closeTestResource(t, conn)
			stop()
			waitForServerStop(t, errCh)
		}
	})
}

func TestServerPersistsAndReplaysAOF(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		cfg := aofConfig(base, aofPath)

		addr, stop, errCh := startTestServer(t, cfg)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)

		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "name", "Stash")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "expiring", "soon", "PX", "60000")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "HSET", "profile", "lang", "go")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 2}, "RPUSH", "letters", "a", "b")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 2}, "SADD", "tags", "fast", "durable")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 2}, "ZADD", "leaders", "1", "alpha", "2", "beta")
		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("1-0")}, "XADD", "events", "1-0", "type", "start")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "INCR", "counter")
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 2}, "INCR", "counter")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-bad", "hello")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "INCR", "tx-bad")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-good", "1")
		assertCommandResponse(t, conn, parser, protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.ErrorValue{Message: "ERR value is not an integer or out of range"},
			protocol.SimpleString{Value: "OK"},
		}}, "EXEC")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "ERR unknown command \"NOPE\""}, "NOPE")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-abort", "1")
		assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "EXECABORT Transaction discarded because of previous errors."}, "EXEC")

		watcherConn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) watcher error = %v", addr, err)
		}
		defer closeTestResource(t, watcherConn)
		watcherParser := protocol.NewParser(watcherConn)

		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "WATCH", "tx-watch")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "tx-watch", "1")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-watch", "2")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.Array{Null: true}, "EXEC")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, conn, parser, protocol.Array{Elements: []protocol.Value{}}, "EXEC")

		if err := conn.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		stop()
		waitForServerStop(t, errCh)

		restartCfg := aofConfig(base, aofPath)
		restartAddr, restartStop, restartErrCh := startTestServer(t, restartCfg)
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)

		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("Stash")}, "GET", "name")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("soon")}, "GET", "expiring")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("go")}, "HGET", "profile", "lang")
		assertCommandResponse(t, restartConn, restartParser, protocol.Array{Elements: []protocol.Value{
			protocol.BulkString{Data: []byte("a")},
			protocol.BulkString{Data: []byte("b")},
		}}, "LRANGE", "letters", "0", "-1")
		assertCommandResponse(t, restartConn, restartParser, protocol.Integer{Value: 1}, "SISMEMBER", "tags", "durable")
		assertCommandResponse(t, restartConn, restartParser, protocol.Array{Elements: []protocol.Value{
			protocol.BulkString{Data: []byte("alpha")},
			protocol.BulkString{Data: []byte("beta")},
		}}, "ZRANGE", "leaders", "0", "-1")
		assertCommandResponse(t, restartConn, restartParser, protocol.Array{Elements: []protocol.Value{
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
				}},
			}},
		}}, "XREAD", "STREAMS", "events", "0-0")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("2")}, "GET", "counter")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("hello")}, "GET", "tx-bad")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("1")}, "GET", "tx-good")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Null: true}, "GET", "tx-abort")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("1")}, "GET", "tx-watch")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestServerPrefersAOFOverRDB(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		dir := t.TempDir()
		aofPath := filepath.Join(dir, "appendonly.aof")
		rdbPath := writeTempRDBFile(t, buildTestRDB(
			selectTestDB(0),
			testStringEntry([]byte("name"), []byte("rdb")),
		))
		payload, err := protocol.Encode(request("SET", "name", "aof"))
		if err != nil {
			t.Fatalf("Encode() error = %v", err)
		}
		if err := os.WriteFile(aofPath, payload, 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error = %v", aofPath, err)
		}

		cfg := aofConfig(base, aofPath)
		cfg.RDBPath = rdbPath
		addr, stop, errCh := startTestServer(t, cfg)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		defer closeTestResource(t, conn)
		parser := protocol.NewParser(conn)

		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("aof")}, "GET", "name")

		stop()
		waitForServerStop(t, errCh)
	})
}

func TestServerKeepsRDBKeysAfterTheAOFTakesOver(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		// The keys an RDB snapshot loaded beside a missing or empty append-only file
		// used to live in memory only. The first write made the file non-empty, so
		// the next start loaded the file, skipped the snapshot, and lost every key
		// that came from it.
		tests := []struct {
			name     string
			emptyAOF bool
		}{
			{name: "missing AOF"},
			{name: "empty AOF", emptyAOF: true},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
				if tt.emptyAOF {
					if err := os.WriteFile(aofPath, nil, 0o600); err != nil {
						t.Fatalf("WriteFile(%q) error = %v", aofPath, err)
					}
				}
				cfg := aofConfig(base, aofPath)
				cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(
					selectTestDB(0),
					testStringEntry([]byte("fromrdb"), []byte("hello")),
				))

				addr, stop, errCh := startTestServer(t, cfg)
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					t.Fatalf("Dial(%q) error = %v", addr, err)
				}
				parser := protocol.NewParser(conn)
				assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("hello")}, "GET", "fromrdb")
				assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "other", "1")
				closeTestResource(t, conn)
				stop()
				waitForServerStop(t, errCh)

				restartAddr, restartStop, restartErrCh := startTestServer(t, cfg)
				restartConn, err := net.Dial("tcp", restartAddr)
				if err != nil {
					t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
				}
				defer closeTestResource(t, restartConn)
				restartParser := protocol.NewParser(restartConn)
				assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("hello")}, "GET", "fromrdb")
				assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("1")}, "GET", "other")

				restartStop()
				waitForServerStop(t, restartErrCh)
			})
		}
	})
}

func TestServerKeepsTheDeadlineOfAnRDBKeyAfterTheAOFTakesOver(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		// The keys an RDB snapshot loads into an empty append-only file keep the
		// deadline the snapshot gave them, so a restart neither extends a TTL by the
		// downtime nor brings back a key that expired meanwhile.
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		// session:43's deadline is an hour out, so the file holds it however slow
		// the runner is. session:42's passes while the server is down; a runner slow
		// enough to load the snapshot after it rightly leaves the key out, so no
		// assertion needs it in the file.
		lateDeadline := time.Now().Add(time.Hour).UnixMilli()
		soonDeadline := time.Now().Add(time.Second).UnixMilli()
		cfg := aofConfig(base, aofPath)
		cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(
			selectTestDB(0),
			testExpiringMillisEntry(uint64(lateDeadline), []byte("session:43"), []byte("bob")),
			testExpiringMillisEntry(uint64(soonDeadline), []byte("session:42"), []byte("alice")),
		))

		addr, stop, errCh := startTestServer(t, cfg)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)
		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("bob")}, "GET", "session:43")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "other", "1")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		seeded, err := os.ReadFile(aofPath)
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", aofPath, err)
		}
		want, err := protocol.Encode(request("SET", "session:43", "bob", "PXAT", strconv.FormatInt(lateDeadline, 10)))
		if err != nil {
			t.Fatalf("Encode() error = %v", err)
		}
		if !bytes.Contains(seeded, want) {
			t.Fatalf("append-only file = %q, want it to hold %q", seeded, want)
		}
		if relative := []byte("$2\r\nPX\r\n"); bytes.Contains(seeded, relative) {
			t.Fatalf("append-only file = %q, want no TTL relative to the loader's clock", seeded)
		}

		// session:42 expires while the server is down.
		for time.Now().UnixMilli() <= soonDeadline {
			time.Sleep(time.Until(time.UnixMilli(soonDeadline + 1)))
		}

		restartAddr, restartStop, restartErrCh := startTestServer(t, cfg)
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Null: true}, "GET", "session:42")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("bob")}, "GET", "session:43")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("1")}, "GET", "other")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestServerDoesNotPersistPublishToAOF(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		cfg := aofConfig(base, aofPath)
		addr, stop, errCh := startTestServer(t, cfg)

		subscriberConn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) subscriber error = %v", addr, err)
		}
		defer closeTestResource(t, subscriberConn)
		subscriberParser := protocol.NewParser(subscriberConn)
		if err := protocol.WriteValue(subscriberConn, request("SUBSCRIBE", "updates")); err != nil {
			t.Fatalf("WriteValue(SUBSCRIBE) error = %v", err)
		}
		if _, err := subscriberParser.Parse(); err != nil {
			t.Fatalf("Parse() SUBSCRIBE error = %v", err)
		}

		publisherConn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) publisher error = %v", addr, err)
		}
		defer closeTestResource(t, publisherConn)
		publisherParser := protocol.NewParser(publisherConn)
		assertCommandResponse(t, publisherConn, publisherParser, protocol.Integer{Value: 1}, "PUBLISH", "updates", "hello")
		if _, err := subscriberParser.Parse(); err != nil {
			t.Fatalf("Parse() pushed pubsub message error = %v", err)
		}

		info, err := os.Stat(aofPath)
		if err != nil {
			t.Fatalf("Stat(%q) error = %v", aofPath, err)
		}
		if info.Size() != 0 {
			t.Fatalf("AOF size after PUBLISH = %d, want 0", info.Size())
		}

		stop()
		waitForServerStop(t, errCh)
	})
}

func TestServerRejectsInvalidReplicaConfigBeforeOpeningAOF(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	cfg := testAOFConfig(aofPath)
	cfg.ReplicaOf = "not-a-host-port"

	logger := stashlogger.New(cfg.LogLevel)
	store := storage.NewStore()
	srv := newServer(t, cfg, logger, store)

	err := srv.ListenAndServe(context.Background())
	if err == nil {
		t.Fatal("ListenAndServe() error = nil, want invalid replica configuration failure")
	}
	if _, statErr := os.Stat(aofPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("Stat(%q) error = %v, want file not created", aofPath, statErr)
	}
}

func TestAnEmptyRewriteDoesNotLoadTheSeedAgain(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		cfg := aofConfig(base, filepath.Join(t.TempDir(), "empty.aof"))
		cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(
			selectTestDB(0), testStringEntry([]byte("seed"), []byte("old")),
		))
		var logs synchronizedBuffer
		addr, stop, errCh := startTestServerWithLogger(t, cfg, slog.New(slog.NewTextHandler(&logs, nil)))
		defer stop()
		conn, parser := dialClient(t, addr)
		assertCommandResponse(t, conn, parser, protocol.Integer{Value: 1}, "DEL", "seed")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "Background append only file rewriting started"}, "BGREWRITEAOF")
		waitForLogFragments(t, &logs, 5*time.Second, "completed append-only file rewrite")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		for restart := 1; restart <= 2; restart++ {
			if live := liveKeysAfterStart(t, cfg, []string{"seed"}); len(live) != 0 {
				t.Fatalf("restart %d restored deleted keys %v", restart, live)
			}
		}
	})
}

func TestTransactionLimitsAbortTheQueueAndLeaveOtherClientsUsable(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		for _, tc := range []struct {
			name     string
			commands int
			bytes    int64
		}{
			{"command count", 1, 0},
			{"bytes", 0, 93}, // SET k v costs 40 + 3 + 2*(24 + 1).
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := aofConfig(base, filepath.Join(t.TempDir(), "tx.aof"))
				cfg.MaxTransactionCommands = tc.commands
				cfg.MaxTransactionBytes = tc.bytes
				addr, stop, errCh := startTestServer(t, cfg)
				defer stop()
				conn, parser := dialClient(t, addr)
				peer, other := dialClient(t, addr)
				ok := protocol.SimpleString{Value: "OK"}
				queued := protocol.SimpleString{Value: "QUEUED"}
				limit := protocol.ErrorValue{Message: "ERR transaction queue limit exceeded"}
				for _, end := range []string{"EXEC", "DISCARD"} {
					assertCommandResponse(t, conn, parser, ok, "MULTI")
					assertCommandResponse(t, conn, parser, queued, "SET", "k", "v")
					assertCommandResponse(t, peer, other, ok, "MULTI")
					assertCommandResponse(t, peer, other, queued, "SET", "p", "v")
					assertCommandResponse(t, conn, parser, limit, "PING")
					assertCommandResponse(t, conn, parser, queued, "SET", "z", "v")
					assertCommandResponse(t, peer, other, protocol.Array{Elements: []protocol.Value{ok}}, "EXEC")
					if end == "EXEC" {
						assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "EXECABORT Transaction discarded because of previous errors."}, end)
					} else {
						assertCommandResponse(t, conn, parser, ok, end)
					}
					for _, key := range []string{"k", "z"} {
						assertCommandResponse(t, peer, other, protocol.BulkString{Null: true}, "GET", key)
					}
				}
				assertCommandResponse(t, conn, parser, ok, "MULTI")
				assertCommandResponse(t, conn, parser, queued, "SET", "n", "v")
				assertCommandResponse(t, conn, parser, protocol.Array{Elements: []protocol.Value{ok}}, "EXEC")
				closeTestResource(t, conn)
				closeTestResource(t, peer)
				stop()
				waitForServerStop(t, errCh)
				if got := liveKeysAfterStart(t, cfg, []string{"k", "z", "p", "n"}); len(got) != 2 || got[0] != "p" || got[1] != "n" {
					t.Fatalf("surviving keys = %v, want [p n]", got)
				}
			})
		}
	})
}

func TestPersistenceCreatesFilesUnderTheLinkedDirectory(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		for _, name := range []string{"new log", "seeded log", "shutdown snapshot"} {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Join(dir, "volume", "nested"), 0o700); err != nil {
					t.Fatal(err)
				}
				link := filepath.Join(dir, "link")
				if err := os.Symlink(filepath.Join("volume", "nested"), link); err != nil {
					t.Fatal(err)
				}
				path := link + "/../new/store"
				cfg := base
				if name == "shutdown snapshot" {
					cfg.DumpPath = path
				} else {
					cfg = aofConfig(base, path)
				}
				if name == "seeded log" {
					cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(
						selectTestDB(0), testStringEntry([]byte("seed"), []byte("value")),
					))
				}
				liveKeysAfterStart(t, cfg, nil)
				if _, err := os.Stat(filepath.Join(dir, "volume", "new", "store")); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(filepath.Join(dir, "new")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unexpected directory beside the link, stat error = %v", err)
				}
			})
		}
	})
}

func TestRewriteKeepsAppendingThroughTheConfiguredSymlink(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "volume"), 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join("volume", "store.aof")
		cfg := aofConfig(base, filepath.Join(dir, "link"))
		if err := os.Symlink(target, cfg.AOFPath); err != nil {
			t.Fatal(err)
		}
		var logs synchronizedBuffer
		addr, stop, errCh := startTestServerWithLogger(t, cfg, slog.New(slog.NewTextHandler(&logs, nil)))
		defer stop()
		conn, parser := dialClient(t, addr)
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "before", "one")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "Background append only file rewriting started"}, "BGREWRITEAOF")
		waitForLogFragments(t, &logs, 5*time.Second, "completed append-only file rewrite")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "after", "two")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)
		if got, err := os.Readlink(cfg.AOFPath); err != nil || got != target {
			t.Errorf("link after rewrite = %q, %v, want %q", got, err, target)
		}
		cfg.AOFPath = filepath.Join(dir, target)
		if live := liveKeysAfterStart(t, cfg, []string{"before", "after"}); len(live) != 2 {
			t.Fatalf("volume holds %v, want both keys", live)
		}
	})
}

func TestServerBGRewriteAOFCompactsAndReloads(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		cfg := aofConfig(base, aofPath)
		addr, stop, errCh := startTestServer(t, cfg)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)

		for i := 0; i < 20; i++ {
			assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "name", "value"+time.Date(2000, 1, 1, 0, 0, i, 0, time.UTC).Format("05"))
		}
		before, err := os.Stat(aofPath)
		if err != nil {
			t.Fatalf("Stat(%q) before rewrite error = %v", aofPath, err)
		}
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "Background append only file rewriting started"}, "BGREWRITEAOF")

		deadline := time.Now().Add(3 * time.Second)
		compacted := false
		for time.Now().Before(deadline) {
			info, statErr := os.Stat(aofPath)
			if statErr != nil {
				t.Fatalf("Stat(%q) during rewrite error = %v", aofPath, statErr)
			}
			if info.Size() < before.Size() {
				compacted = true
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !compacted {
			t.Fatalf("BGREWRITEAOF did not compact file within timeout (before=%d)", before.Size())
		}

		if err := conn.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		stop()
		waitForServerStop(t, errCh)

		restartCfg := aofConfig(base, aofPath)
		restartAddr, restartStop, restartErrCh := startTestServer(t, restartCfg)
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("value19")}, "GET", "name")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestAOFRewriteKeepsTTLDeadlinesAcrossRestart(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		// The rewrite used to write a TTL as the time left (PX), which replay counts
		// from the clock at restart, so a key that expired while the server was down
		// came back with a fresh lease.
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		addr, stop, errCh := startTestServer(t, aofConfig(base, aofPath))
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)

		for i := 0; i < 20; i++ {
			assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "filler", "value"+strconv.Itoa(i))
		}
		// session:43's deadline is an hour out, so the rewrite's copy of the keyspace
		// holds it however slow the runner is. session:42's passes while the server
		// is down; a copy taken after it rightly leaves the key out, so no assertion
		// needs it in the rewritten file.
		lateDeadline := strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)
		soonDeadline := time.Now().Add(time.Second).UnixMilli()
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "session:43", "bob", "PXAT", lateDeadline)
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "session:42", "alice", "PXAT", strconv.FormatInt(soonDeadline, 10))
		before, err := os.Stat(aofPath)
		if err != nil {
			t.Fatalf("Stat(%q) before rewrite error = %v", aofPath, err)
		}
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "Background append only file rewriting started"}, "BGREWRITEAOF")

		// Wait for the rewritten file to replace the old one. The bound only stops a
		// hung rewrite from hanging the test.
		waitUntil := time.Now().Add(30 * time.Second)
		for {
			info, statErr := os.Stat(aofPath)
			if statErr != nil {
				t.Fatalf("Stat(%q) during rewrite error = %v", aofPath, statErr)
			}
			if info.Size() < before.Size() {
				break
			}
			if time.Now().After(waitUntil) {
				t.Fatalf("BGREWRITEAOF did not compact file within timeout (before=%d)", before.Size())
			}
			time.Sleep(25 * time.Millisecond)
		}
		rewritten, err := os.ReadFile(aofPath)
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", aofPath, err)
		}
		want, err := protocol.Encode(request("SET", "session:43", "bob", "PXAT", lateDeadline))
		if err != nil {
			t.Fatalf("Encode() error = %v", err)
		}
		if !bytes.Contains(rewritten, want) {
			t.Fatalf("rewritten append-only file = %q, want it to hold %q", rewritten, want)
		}
		if relative := []byte("$2\r\nPX\r\n"); bytes.Contains(rewritten, relative) {
			t.Fatalf("rewritten append-only file = %q, want no TTL relative to the loader's clock", rewritten)
		}

		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		// session:42 expires while the server is down.
		for time.Now().UnixMilli() <= soonDeadline {
			time.Sleep(time.Until(time.UnixMilli(soonDeadline + 1)))
		}

		restartAddr, restartStop, restartErrCh := startTestServer(t, aofConfig(base, aofPath))
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)

		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Null: true}, "GET", "session:42")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("bob")}, "GET", "session:43")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("value19")}, "GET", "filler")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestRepairingATornFirstCommandKeepsTheRDBSeedOut(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		cfg := aofConfig(base, filepath.Join(t.TempDir(), "first.aof"))
		cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(
			selectTestDB(0), testStringEntry([]byte("seed"), []byte("old")),
		))
		if err := os.WriteFile(cfg.AOFPath, []byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nva"), 0o600); err != nil {
			t.Fatal(err)
		}
		// No writes between starts. A zero-byte repair would make the
		// second start import the stale snapshot.
		for start := 1; start <= 2; start++ {
			if live := liveKeysAfterStart(t, cfg, []string{"seed", "k"}); len(live) != 0 {
				t.Fatalf("start %d restored unexpected keys %v", start, live)
			}
		}
		addr, stop, errCh := startTestServer(t, cfg)
		defer stop()
		conn, parser := dialClient(t, addr)
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "after", "new")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)
		if live := liveKeysAfterStart(t, cfg, []string{"seed", "k", "after"}); len(live) != 1 || live[0] != "after" {
			t.Fatalf("after appending to the repaired log, live keys = %v", live)
		}
	})
}

func TestServerDiscardsTornAOFTailBeforeAppending(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		// A crash mid-append leaves a partial command at the end of the file. Startup
		// used to replay everything before it and then append new commands straight
		// after the torn bytes, so the next restart read them as part of the torn
		// command and silently dropped every write acknowledged in between.
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		complete, err := protocol.EncodeValues([]protocol.Value{request("SET", "a", "1"), request("SET", "b", "2")})
		if err != nil {
			t.Fatalf("EncodeValues() error = %v", err)
		}
		torn := []byte("*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$3\r\nva")
		if err := os.WriteFile(aofPath, append(append([]byte{}, complete...), torn...), 0o600); err != nil {
			t.Fatalf("WriteFile() error = %v", err)
		}

		addr, stop, errCh := startTestServer(t, aofConfig(base, aofPath))
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)
		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("2")}, "GET", "b")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "d", "4")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "e", "5")
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		restartAddr, restartStop, restartErrCh := startTestServer(t, aofConfig(base, aofPath))
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)

		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("1")}, "GET", "a")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("4")}, "GET", "d")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Data: []byte("5")}, "GET", "e")
		assertCommandResponse(t, restartConn, restartParser, protocol.BulkString{Null: true}, "GET", "c")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestServerRefusesToStartOnACorruptAOF(t *testing.T) {
	// Damage before the end of the file is not a crash artefact. Starting anyway
	// would drop every command after it and append new ones behind the damage, so
	// the server refuses, names the byte where the damage starts, and leaves the
	// file exactly as it found it.
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	good, err := protocol.EncodeValues([]protocol.Value{request("SET", "a", "1"), request("SET", "b", "2")})
	if err != nil {
		t.Fatalf("EncodeValues() error = %v", err)
	}
	after, err := protocol.EncodeValues([]protocol.Value{request("SET", "c", "3")})
	if err != nil {
		t.Fatalf("EncodeValues() error = %v", err)
	}
	damaged := []byte("*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$3\r\nabXY")
	content := append(append(append([]byte{}, good...), damaged...), after...)
	if err := os.WriteFile(aofPath, content, 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	cfg := testAOFConfig(aofPath)
	logger := stashlogger.New(cfg.LogLevel)
	store := storage.NewStore()
	srv := newServer(t, cfg, logger, store)

	// A server that wrongly starts would serve until the context ends.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = srv.ListenAndServe(ctx)
	if err == nil {
		t.Fatal("ListenAndServe() error = nil, want a refusal to start on a corrupt append-only file")
	}
	if want := "byte " + strconv.Itoa(len(good)); !strings.Contains(err.Error(), want) {
		t.Fatalf("ListenAndServe() error = %q, want it to name %q", err, want)
	}
	if !strings.Contains(err.Error(), "persistence.md") {
		t.Fatalf("ListenAndServe() error = %q, want it to point at the repair instructions", err)
	}
	got, readErr := os.ReadFile(aofPath)
	if readErr != nil || !bytes.Equal(got, content) {
		t.Fatalf("the append-only file changed (read error %v)", readErr)
	}
}

func TestServerRefusesToStartOnAnAOFThatAsksForAnAcknowledgement(t *testing.T) {
	// Only a Master's replication stream may ask for REPLCONF GETACK, and Stash
	// never logs one. A hand-edited file that holds one stops startup with the
	// error instead of being replayed past it.
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	content, err := protocol.EncodeValues([]protocol.Value{request("SET", "a", "1"), request("REPLCONF", "GETACK", "*")})
	if err != nil {
		t.Fatalf("EncodeValues() error = %v", err)
	}
	if err := os.WriteFile(aofPath, content, 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	cfg := testAOFConfig(aofPath)
	srv := newServer(t, cfg, stashlogger.New(cfg.LogLevel), storage.NewStore())

	// A server that wrongly starts would serve until the context ends.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = srv.ListenAndServe(ctx)
	if err == nil || !strings.Contains(err.Error(), "load aof") || !strings.Contains(err.Error(), "syntax error") {
		t.Fatalf("ListenAndServe() error = %v, want a refusal to load the append-only file", err)
	}
}

func TestServerKeepsAutoGeneratedStreamIDsAcrossRestart(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")

		addr, stop, errCh := startTestServer(t, aofConfig(base, aofPath))
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		parser := protocol.NewParser(conn)
		if err := protocol.WriteValue(conn, request("XADD", "events", "*", "type", "start")); err != nil {
			t.Fatalf("WriteValue(XADD) error = %v", err)
		}
		reply, err := parser.Parse()
		if err != nil {
			t.Fatalf("Parse(XADD reply) error = %v", err)
		}
		id, isNull, ok := integrationBulkStringContent(reply)
		if !ok || isNull || id == "" {
			t.Fatalf("XADD * reply = %#v, want the generated ID", reply)
		}
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		// Replay must not depend on the clock at restart, so let it move on.
		time.Sleep(20 * time.Millisecond)

		restartAddr, restartStop, restartErrCh := startTestServer(t, aofConfig(base, aofPath))
		restartConn, err := net.Dial("tcp", restartAddr)
		if err != nil {
			t.Fatalf("Dial(%q) restart error = %v", restartAddr, err)
		}
		defer closeTestResource(t, restartConn)
		restartParser := protocol.NewParser(restartConn)

		assertCommandResponse(t, restartConn, restartParser, protocol.Array{Elements: []protocol.Value{
			protocol.Array{Elements: []protocol.Value{
				protocol.BulkString{Data: []byte("events")},
				protocol.Array{Elements: []protocol.Value{
					protocol.Array{Elements: []protocol.Value{
						protocol.BulkString{Data: []byte(id)},
						protocol.Array{Elements: []protocol.Value{
							protocol.BulkString{Data: []byte("type")},
							protocol.BulkString{Data: []byte("start")},
						}},
					}},
				}},
			}},
		}}, "XREAD", "STREAMS", "events", "0-0")

		restartStop()
		waitForServerStop(t, restartErrCh)
	})
}

func TestEvictingAnEmptyKeySurvivesRestart(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		for _, when := range []string{"startup", "write"} {
			t.Run(when, func(t *testing.T) {
				cfg := aofConfig(base, filepath.Join(t.TempDir(), "empty-key.aof"))
				limited := cfg
				if when == "startup" {
					writeSetsAOF(t, cfg.AOFPath, []string{""})
					limited.MaxMemory = 1
					if got := liveKeysAfterStart(t, limited, []string{""}); len(got) != 0 {
						t.Fatalf("key survived startup: %q", got)
					}
				} else {
					limited.MaxMemory = 64
					addr, stop, errCh := startTestServer(t, limited)
					defer stop()
					conn, parser := dialClient(t, addr)
					ok := protocol.SimpleString{Value: "OK"}
					assertCommandResponse(t, conn, parser, ok, "SET", "", "v")
					assertCommandResponse(t, conn, parser, ok, "WATCH", "")
					peer, other := dialClient(t, addr)
					assertCommandResponse(t, peer, other, ok, "SET", "k", "v")
					assertCommandResponse(t, conn, parser, ok, "MULTI")
					assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "PING")
					assertCommandResponse(t, conn, parser, protocol.Array{Null: true}, "EXEC")
					stop()
					waitForServerStop(t, errCh)
				}
				live := liveKeysAfterStart(t, cfg, []string{"", "k"})
				if when == "startup" && len(live) != 0 || when == "write" && (len(live) != 1 || live[0] != "k") {
					t.Fatalf("replayed keys = %q", live)
				}
			})
		}
	})
}

// TestAnIncrUnderMaxmemoryIsNotLoggedAfterADelOfTheKeyItFoundLive sends each
// INCR in the last microseconds before its key's TTL deadline, so that it finds
// the key live and then, under maxmemory, sweeps expired keys to make room as
// the deadline passes. The AOF must not log a DEL of the key ahead of an INCR
// that found it live, recorded as SET with the original deadline. A
// round can miss the window it aims at, so the test asserts no timing and logs
// how many rounds straddled their deadline.
func TestAnIncrUnderMaxmemoryIsNotLoggedAfterADelOfTheKeyItFoundLive(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		cfg := aofConfig(base, aofPath)
		cfg.AppendFsync = "everysec"
		cfg.MaxMemory = 1 << 30
		// Leave the sweeping to accounted writes. An active pass may remove a key
		// before its INCR arrives, a correct order this test must not have to tell
		// apart.
		cfg.EvictionInterval = time.Hour

		addr, stop, errCh := startTestServer(t, cfg)
		conn, parser := dialClient(t, addr)

		const rounds = 400
		foundLive := make(map[string]bool)
		straddled := 0
		for round := 0; round < rounds; round++ {
			key := "k" + strconv.Itoa(round)
			deadline := time.Now().UnixMilli() + 2
			assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", key, "9", "PXAT", strconv.FormatInt(deadline, 10))

			// The key expires when the deadline's millisecond ends. Aim the INCR 5 to
			// 100 µs before that, so it reads the clock just before and makes room
			// just after.
			lead := time.Duration(5+round%96) * time.Microsecond
			sendAt := time.UnixMilli(deadline + 1).Add(-lead)
			for time.Now().Before(sendAt) {
			}
			reply := roundTrip(t, conn, parser, "INCR", key)
			n, ok := reply.(protocol.Integer)
			if !ok {
				t.Fatalf("INCR %s reply = %#v, want an integer", key, reply)
			}
			// 10 means the INCR found the key live, 1 that it had already expired.
			foundLive[key] = n.Value == 10
			if foundLive[key] && time.Now().UnixMilli() > deadline {
				straddled++
			}
		}
		t.Logf("%d of %d INCRs found their key live and replied after its deadline had passed", straddled, rounds)
		closeTestResource(t, conn)
		stop()
		waitForServerStop(t, errCh)

		data, err := os.ReadFile(aofPath)
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", aofPath, err)
		}
		frames := protocol.NewParser(bytes.NewReader(data))
		deleted := make(map[string]bool)
		var misordered []string
		for {
			frame, err := frames.Parse()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Parse(AOF frame) error = %v", err)
			}
			args := collectBulkStrings(t, frame)
			switch strings.ToUpper(args[0]) {
			case "DEL":
				for _, key := range args[1:] {
					deleted[key] = true
				}
			case "SET":
				if args[2] == "10" && foundLive[args[1]] {
					if deleted[args[1]] {
						misordered = append(misordered, args[1])
					}
					delete(foundLive, args[1])
				}
			}
		}
		for key, live := range foundLive {
			if live {
				t.Fatalf("missing SET of the incremented value for %s", key)
			}
		}
		if len(misordered) > 0 {
			t.Fatalf("the AOF logs a DEL ahead of %d INCRs that found their key live and replied 10: %v", len(misordered), misordered)
		}
	})
}

func TestKeysEvictedAtStartupStayEvictedAfterARestart(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		// A start under --maxmemory evicted keys and only logged them. The AOF still
		// held their SETs and no DEL, so the next start without the limit replayed
		// the SETs and brought every evicted key back. Keys an RDB snapshot writes
		// into an empty AOF came back the same way.
		const keysPerDEL = 1024
		tests := []struct {
			name       string
			keys       int
			maxMemory  int64
			minEvicted int
			fromRDB    bool
		}{
			{name: "50 keys from the AOF", keys: 50, maxMemory: 2000, minEvicted: 30},
			// About 2,870 evicted keys, more than two DELs may name.
			{name: "3000 keys from the AOF", keys: 3000, maxMemory: 20000, minEvicted: 2*keysPerDEL + 1},
			{name: "200 keys an RDB snapshot writes into the AOF", keys: 200, maxMemory: 6000, minEvicted: 140, fromRDB: true},
		}

		var testedRDB bool
		for _, tt := range tests {
			testedRDB = testedRDB || tt.fromRDB
			t.Run(tt.name, func(t *testing.T) {
				for _, policy := range []string{"always", "everysec", "no"} {
					t.Run("appendfsync "+policy, func(t *testing.T) {
						aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
						cfg := aofConfig(base, aofPath)
						cfg.AppendFsync = policy
						keys := evictableKeys(tt.keys)
						if tt.fromRDB {
							parts := [][]byte{selectTestDB(0)}
							for _, key := range keys {
								parts = append(parts, testStringEntry([]byte(key), []byte(evictableValue)))
							}
							cfg.RDBPath = writeTempRDBFile(t, buildTestRDB(parts...))
							if _, err := os.Stat(aofPath); !errors.Is(err, os.ErrNotExist) {
								t.Fatalf("want a missing AOF before importing the RDB, got %v", err)
							}
						} else {
							writeSetsAOF(t, aofPath, keys)
						}

						limited := cfg
						limited.MaxMemory = tt.maxMemory
						kept := liveKeysAfterStart(t, limited, keys)
						evicted := len(keys) - len(kept)
						if evicted < tt.minEvicted || len(kept) == 0 {
							t.Fatalf("a start with maxmemory %d evicted %d of %d keys, want at least %d evicted and some kept", tt.maxMemory, evicted, len(keys), tt.minEvicted)
						}

						if got := liveKeysAfterStart(t, cfg, keys); strings.Join(got, " ") != strings.Join(kept, " ") {
							t.Fatalf("a restart without maxmemory has %d of %d keys live, want the same %d the start with it kept", len(got), len(keys), len(kept))
						}

						dels, deleted := 0, 0
						for _, args := range aofCommands(t, aofPath) {
							if strings.ToUpper(args[0]) != "DEL" {
								continue
							}
							if n := len(args) - 1; n > keysPerDEL {
								t.Fatalf("a DEL in the append-only file names %d keys, want at most %d", n, keysPerDEL)
							}
							dels++
							deleted += len(args) - 1
						}
						if deleted != evicted {
							t.Fatalf("the append-only file deletes %d keys, want the %d evicted", deleted, evicted)
						}
						if want := (evicted + keysPerDEL - 1) / keysPerDEL; dels != want {
							t.Fatalf("the append-only file holds %d DELs for %d evicted keys, want %d", dels, evicted, want)
						}
					})
				}
			})
		}
		if !testedRDB {
			t.Fatal("startup eviction cases never import an RDB snapshot")
		}
	})
}

// evictableValue is the value of every key evictableKeys names: 100 bytes, so
// that a few dozen keys exceed a maxmemory of a few kilobytes.
var evictableValue = strings.Repeat("v", 100)

// evictableKeys returns n key names, k0000 upwards.
func evictableKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%04d", i)
	}
	return keys
}

// writeSetsAOF writes an append-only file at aofPath that sets each of keys to
// evictableValue, and returns its content.
func writeSetsAOF(t *testing.T, aofPath string, keys []string) []byte {
	t.Helper()

	frames := make([]protocol.Value, 0, len(keys))
	for _, key := range keys {
		frames = append(frames, request("SET", key, evictableValue))
	}
	content, err := protocol.EncodeValues(frames)
	if err != nil {
		t.Fatalf("EncodeValues() error = %v", err)
	}
	if err := os.WriteFile(aofPath, content, 0o600); err != nil {
		t.Fatalf("WriteFile(%q) error = %v", aofPath, err)
	}
	return content
}

// aofCommands returns the arguments of each command in the append-only file at
// path, in order.
func aofCommands(t *testing.T, path string) [][]string {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", path, err)
	}
	frames := protocol.NewParser(bytes.NewReader(data))
	var commands [][]string
	for {
		frame, err := frames.Parse()
		if errors.Is(err, io.EOF) {
			return commands
		}
		if err != nil {
			t.Fatalf("Parse(AOF frame) error = %v", err)
		}
		commands = append(commands, collectBulkStrings(t, frame))
	}
}

// liveKeysAfterStart starts a server with cfg, returns which of keys it holds,
// in order, and stops it.
func liveKeysAfterStart(t *testing.T, cfg config.Config, keys []string) []string {
	t.Helper()

	addr, stop, errCh := startTestServer(t, cfg)
	conn, parser := dialClient(t, addr)
	live := make([]string, 0, len(keys))
	for _, key := range keys {
		reply := roundTrip(t, conn, parser, "GET", key)
		_, isNull, ok := integrationBulkStringContent(reply)
		if !ok {
			t.Fatalf("GET %s reply = %#v, want a bulk string", key, reply)
		}
		if !isNull {
			live = append(live, key)
		}
	}
	closeTestResource(t, conn)
	stop()
	waitForServerStop(t, errCh)
	return live
}

func testAOFConfig(aofPath string) config.Config {
	return aofConfig(defaultTestConfig(), aofPath)
}

// aofConfig is base with an append-only file at aofPath, synced on every write.
func aofConfig(base config.Config, aofPath string) config.Config {
	cfg := base
	cfg.AOFPath = aofPath
	cfg.AppendFsync = "always"
	return cfg
}

// TestInfoPersistenceReportsTheAOF covers INFO persistence over a real
// connection: whether an append-only file is being written and whether its last
// write succeeded.
func TestInfoPersistenceReportsTheAOF(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		infoPersistence := func(t *testing.T, cfg config.Config) string {
			t.Helper()

			addr, stop, errCh := startTestServer(t, cfg)
			defer func() {
				stop()
				waitForServerStop(t, errCh)
			}()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatalf("Dial(%q) error = %v", addr, err)
			}
			defer closeTestResource(t, conn)
			parser := protocol.NewParser(conn)

			assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "k", "v")
			if err := protocol.WriteValue(conn, request("INFO", "persistence")); err != nil {
				t.Fatalf("WriteValue(INFO) error = %v", err)
			}
			got, err := parser.Parse()
			if err != nil {
				t.Fatalf("Parse() error = %v", err)
			}
			text, _, ok := integrationBulkStringContent(got)
			if !ok {
				t.Fatalf("INFO persistence response type = %T, want a bulk string", got)
			}
			return text
		}

		t.Run("with an append-only file", func(t *testing.T) {
			text := infoPersistence(t, aofConfig(base, filepath.Join(t.TempDir(), "appendonly.aof")))
			for _, want := range []string{"# Persistence", "aof_enabled:1", "aof_last_write_status:ok", "aof_pending_repair:0", "aof_buffer_length:0", "aof_rewrite_buffer_length:0"} {
				if !strings.Contains(text, want) {
					t.Fatalf("INFO persistence = %q, missing %q", text, want)
				}
			}
		})

		t.Run("without one", func(t *testing.T) {
			text := infoPersistence(t, base)
			for _, want := range []string{"# Persistence", "aof_enabled:0", "aof_last_write_status:ok", "aof_pending_repair:0", "aof_buffer_length:0", "aof_rewrite_buffer_length:0"} {
				if !strings.Contains(text, want) {
					t.Fatalf("INFO persistence = %q, missing %q", text, want)
				}
			}
		})
	})
}

func TestAWithheldWriteBlocksDependentClientWritesUntilRepair(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		log := &recordtest.Log{}
		srv, err := server.New(cfg, stashlogger.New(cfg.LogLevel), storage.NewStore(), func(services server.Services) (server.CommandExecutor, error) {
			services.Recorder.SetLog(log)
			return newCommandExecutor(services)
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- srv.ListenAndServe(ctx) }()
		defer func() {
			cancel()
			waitForServerStop(t, errCh)
		}()
		addr := waitForAddr(t, srv)
		client, parser := dialClient(t, addr)
		other, second := dialClient(t, addr)
		ok := protocol.SimpleString{Value: "OK"}
		failure := protocol.ErrorValue{Message: "ERR persistence failure"}
		assertCommandResponse(t, client, parser, protocol.Integer{Value: 1}, "RPUSH", "q", "first")
		assertCommandResponse(t, other, second, ok, "MULTI")
		assertCommandResponse(t, other, second, protocol.SimpleString{Value: "QUEUED"}, "INCR", "n")

		log.Fail(errors.New("disk full"), true)
		assertCommandResponse(t, client, parser, failure, "SET", "n", "10")
		// The disk works again, but the log lacks SET. An acknowledged INCR
		// would return 11 here and recreate 1 on restart.
		log.Fail(nil, false)
		if got := infoFields(t, client, parser, "persistence")["aof_pending_repair"]; got != "1" {
			t.Fatalf("aof_pending_repair = %q, want 1", got)
		}
		assertCommandResponse(t, client, parser, failure, "INCR", "n")
		assertCommandResponse(t, other, second, failure, "EXEC")
		assertCommandResponse(t, other, second, ok, "MULTI")
		assertCommandResponse(t, other, second, protocol.SimpleString{Value: "QUEUED"}, "BLPOP", "q")
		assertCommandResponse(t, other, second, failure, "EXEC")
		assertCommandResponse(t, other, second, failure, "BLPOP", "q")
		assertCommandResponse(t, other, second, ok, "MULTI")
		assertCommandResponse(t, other, second, protocol.SimpleString{Value: "QUEUED"}, "GET", "n")
		assertCommandResponse(t, other, second, protocol.Array{Elements: []protocol.Value{protocol.BulkString{Data: []byte("10")}}}, "EXEC")
		assertCommandResponse(t, other, second, protocol.BulkString{Data: []byte("10")}, "GET", "n")
		assertCommandResponse(t, client, parser, protocol.Array{Elements: []protocol.Value{protocol.BulkString{Data: []byte("first")}}}, "LRANGE", "q", "0", "-1")
		if got := log.Appends(); got != 2 {
			t.Fatalf("appends = %d, want the push and the failed SET only", got)
		}
	})
}

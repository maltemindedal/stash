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
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/maltemindedal/stash/internal/command"
	"github.com/maltemindedal/stash/internal/config"
	stashlogger "github.com/maltemindedal/stash/internal/logger"
	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/rdb"
	"github.com/maltemindedal/stash/internal/server"
	"github.com/maltemindedal/stash/internal/storage"
)

func TestServerHandlesMasterReplicaHandshake(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		cfg := base
		cfg.RequirePass = "secret"

		logger := stashlogger.New(cfg.LogLevel)
		store := storage.NewStore()
		srv := newServer(t, cfg, logger, store)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.ListenAndServe(ctx)
		}()

		addr := waitForAddr(t, srv)
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) error = %v", addr, err)
		}
		defer closeTestResource(t, conn)

		parser := protocol.NewParser(conn)
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "PONG"}, "PING")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "AUTH", "secret")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "REPLCONF", "listening-port", "6380")

		if err := protocol.WriteValue(conn, request("PSYNC", "?", "-1")); err != nil {
			t.Fatalf("WriteValue(PSYNC) error = %v", err)
		}

		fullResyncRaw, err := parser.Parse()
		if err != nil {
			t.Fatalf("Parse() FULLRESYNC error = %v", err)
		}
		fullResync, ok := fullResyncRaw.(protocol.SimpleString)
		if !ok {
			t.Fatalf("FULLRESYNC type = %T, want protocol.SimpleString", fullResyncRaw)
		}
		parts := strings.Fields(fullResync.Value)
		if len(parts) != 3 || parts[0] != "FULLRESYNC" || parts[1] == "" || parts[2] != "0" {
			t.Fatalf("FULLRESYNC payload = %q, want 'FULLRESYNC <replid> 0'", fullResync.Value)
		}

		snapshotRaw, err := parser.Parse()
		if err != nil {
			t.Fatalf("Parse() snapshot error = %v", err)
		}
		snapshot, ok := snapshotRaw.(protocol.BulkString)
		if !ok {
			t.Fatalf("snapshot type = %T, want protocol.BulkString", snapshotRaw)
		}
		if snapshot.Null {
			t.Fatal("snapshot bulk string unexpectedly null")
		}
		if string(snapshot.Data) != string(rdb.EmptySnapshot()) {
			t.Fatalf("snapshot payload = %q, want %q", string(snapshot.Data), string(rdb.EmptySnapshot()))
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if srv.ReplicaCount() == 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if srv.ReplicaCount() != 1 {
			t.Fatalf("ReplicaCount() = %d, want 1", srv.ReplicaCount())
		}

		// The link of an attached replica carries the stream alone, so its PING
		// is not answered (TestTheMasterSendsAnAttachedReplicaNothingButTheStream).
		if err := protocol.WriteValue(conn, request("PING")); err != nil {
			t.Fatalf("WriteValue(PING) error = %v", err)
		}
		if err := assertNoFurtherReplicaRequests(conn, parser, 100*time.Millisecond); err != nil {
			t.Fatalf("after the replica's PING: %v", err)
		}

		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("server did not stop within timeout")
		}
	})
}

// TestAReplicaServerAttachesToItsMasterOrKeepsServingWhenRefused starts a
// replica server against a real master and checks what the server wires into
// its link: the port it announces is the one it listens on, and --masterauth
// is the password it sends. A master that refuses the handshake leaves the
// replica serving its own clients. The handshake's requests and the text of
// each refusal are pinned over a net.Pipe in internal/replication's Link tests.
func TestAReplicaServerAttachesToItsMasterOrKeepsServingWhenRefused(t *testing.T) {
	tests := []struct {
		name        string
		requirePass string
		masterAuth  string
		// refusalLogged is part of the error the replica logs when the master
		// refuses it, or empty when the replica attaches.
		refusalLogged string
	}{
		{name: "an unprotected master"},
		{name: "a protected master and the right password", requirePass: "secret", masterAuth: "secret"},
		{name: "a protected master and no password", requirePass: "secret", refusalLogged: "NOAUTH Authentication required."},
		{name: "a protected master and the wrong password", requirePass: "secret", masterAuth: "wrong", refusalLogged: "WRONGPASS"},
	}

	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		for _, tt := range tests {
			tt := tt
			t.Run(tt.name, func(t *testing.T) {
				masterCfg := defaultTestConfig()
				masterCfg.RequirePass = tt.requirePass
				master := newServer(t, masterCfg, stashlogger.New(masterCfg.LogLevel), storage.NewStore())
				masterCtx, stopMaster := context.WithCancel(context.Background())
				defer stopMaster()
				masterErrCh := make(chan error, 1)
				go func() { masterErrCh <- master.ListenAndServe(masterCtx) }()
				masterAddr := waitForAddr(t, master)

				masterConn, masterParser := dialClient(t, masterAddr)
				if tt.requirePass != "" {
					assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "AUTH", tt.requirePass)
				}
				assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "from-master", "x")

				replicaCfg := base
				replicaCfg.ReplicaOf = masterAddr
				replicaCfg.MasterAuth = tt.masterAuth
				var replicaLogs synchronizedBuffer
				replicaLogger := slog.New(slog.NewTextHandler(&replicaLogs, &slog.HandlerOptions{Level: slog.LevelInfo}))
				replica := newServer(t, replicaCfg, replicaLogger, storage.NewStore())
				replicaCtx, stopReplica := context.WithCancel(context.Background())
				defer stopReplica()
				replicaErrCh := make(chan error, 1)
				go func() { replicaErrCh <- replica.ListenAndServe(replicaCtx) }()
				replicaAddr := waitForAddr(t, replica)
				_, replicaPort, err := net.SplitHostPort(replicaAddr)
				if err != nil {
					t.Fatalf("SplitHostPort(%q) error = %v", replicaAddr, err)
				}

				replicaConn, replicaParser := dialClient(t, replicaAddr)
				if tt.refusalLogged == "" {
					assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("x")}, 5*time.Second, "GET", "from-master")
					waitForReplicaCount(t, master, 1, "after the replica attached")
					if slave := infoFields(t, masterConn, masterParser, "replication")["slave0"]; !strings.Contains(slave, ",port="+replicaPort+",") {
						t.Fatalf("the master's INFO replication lists slave0:%s, want the port %s the replica listens on", slave, replicaPort)
					}
				} else {
					waitForLogFragments(t, &replicaLogs, 5*time.Second, "the link to the master failed", tt.refusalLogged)
					assertCommandResponse(t, replicaConn, replicaParser, protocol.SimpleString{Value: "PONG"}, "PING")
					assertCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Null: true}, "GET", "from-master")
					if got := master.ReplicaCount(); got != 0 {
						t.Fatalf("the master has %d replicas, want 0 after refusing the handshake", got)
					}
				}

				stopReplica()
				waitForServerStop(t, replicaErrCh)
				stopMaster()
				waitForServerStop(t, masterErrCh)
			})
		}
	})
}

func assertReplicaRequest(parser *protocol.Parser, wantName string, wantArgs ...string) error {
	request, err := decodeReplicaRequest(parser)
	if err != nil {
		return err
	}
	if request.Name != wantName {
		return fmt.Errorf("request name = %q, want %q", request.Name, wantName)
	}
	if len(request.Args) != len(wantArgs) {
		return fmt.Errorf("request args len = %d, want %d", len(request.Args), len(wantArgs))
	}
	for i := range wantArgs {
		if string(request.Args[i]) != wantArgs[i] {
			return fmt.Errorf("request arg[%d] = %q, want %q", i, string(request.Args[i]), wantArgs[i])
		}
	}
	return nil
}

func decodeReplicaRequest(parser *protocol.Parser) (*command.Request, error) {
	value, err := parser.Parse()
	if err != nil {
		return nil, err
	}
	return command.DecodeRequest(value)
}

func assertNoFurtherReplicaRequests(conn net.Conn, parser *protocol.Parser, timeout time.Duration) error {
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()

	_, err := decodeReplicaRequest(parser)
	if err == nil {
		return fmt.Errorf("unexpected additional replica request")
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return nil
	}

	return fmt.Errorf("decode additional replica request: %w", err)
}

func waitForLogFragments(t *testing.T, logs *synchronizedBuffer, timeout time.Duration, fragments ...string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		output := logs.String()
		matched := true
		for _, fragment := range fragments {
			if !strings.Contains(output, fragment) {
				matched = false
				break
			}
		}
		if matched {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("logs did not contain expected fragments %q within %v\nlogs:\n%s", fragments, timeout, logs.String())
}

func TestMasterPropagatesMutationsToReplica(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		masterCfg := base

		logger := stashlogger.New(masterCfg.LogLevel)

		masterStore := storage.NewStore()
		master := newServer(t, masterCfg, logger, masterStore)

		masterCtx, cancelMaster := context.WithCancel(context.Background())
		defer cancelMaster()

		masterErrCh := make(chan error, 1)
		go func() {
			masterErrCh <- master.ListenAndServe(masterCtx)
		}()

		masterAddr := waitForAddr(t, master)

		replicaCfg := config.Default()
		replicaCfg.Host = "127.0.0.1"
		replicaCfg.Port = 0
		replicaCfg.LogLevel = "error"
		replicaCfg.EvictionInterval = 5 * time.Millisecond
		replicaCfg.EvictionSampleSize = 10
		replicaCfg.DumpPath = ""
		replicaCfg.ReplicaOf = masterAddr

		replicaStore := storage.NewStore()
		replica := newServer(t, replicaCfg, logger, replicaStore)

		replicaCtx, cancelReplica := context.WithCancel(context.Background())
		defer cancelReplica()

		replicaErrCh := make(chan error, 1)
		go func() {
			replicaErrCh <- replica.ListenAndServe(replicaCtx)
		}()

		replicaAddr := waitForAddr(t, replica)

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if master.ReplicaCount() == 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if master.ReplicaCount() != 1 {
			t.Fatalf("ReplicaCount() = %d, want 1", master.ReplicaCount())
		}

		masterConn, err := net.Dial("tcp", masterAddr)
		if err != nil {
			t.Fatalf("Dial(%q) master error = %v", masterAddr, err)
		}
		defer closeTestResource(t, masterConn)
		masterParser := protocol.NewParser(masterConn)

		replicaConn, err := net.Dial("tcp", replicaAddr)
		if err != nil {
			t.Fatalf("Dial(%q) replica error = %v", replicaAddr, err)
		}
		defer closeTestResource(t, replicaConn)
		replicaParser := protocol.NewParser(replicaConn)

		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "name", "Stash")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("Stash")}, 2*time.Second, "GET", "name")

		assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "DEL", "name")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Null: true}, 2*time.Second, "GET", "name")

		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-key", "1")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "DEL", "missing")
		assertCommandResponse(t, masterConn, masterParser, protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.Integer{Value: 0},
		}}, "EXEC")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("1")}, 2*time.Second, "GET", "tx-key")

		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-bad", "hello")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "INCR", "tx-bad")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-good", "1")
		assertCommandResponse(t, masterConn, masterParser, protocol.Array{Elements: []protocol.Value{
			protocol.SimpleString{Value: "OK"},
			protocol.ErrorValue{Message: "ERR value is not an integer or out of range"},
			protocol.SimpleString{Value: "OK"},
		}}, "EXEC")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("hello")}, 2*time.Second, "GET", "tx-bad")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("1")}, 2*time.Second, "GET", "tx-good")

		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, masterConn, masterParser, protocol.ErrorValue{Message: "ERR unknown command \"NOPE\""}, "NOPE")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-abort", "1")
		assertCommandResponse(t, masterConn, masterParser, protocol.ErrorValue{Message: "EXECABORT Transaction discarded because of previous errors."}, "EXEC")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Null: true}, 2*time.Second, "GET", "tx-abort")

		watcherConn, err := net.Dial("tcp", masterAddr)
		if err != nil {
			t.Fatalf("Dial(%q) watcher error = %v", masterAddr, err)
		}
		defer closeTestResource(t, watcherConn)
		watcherParser := protocol.NewParser(watcherConn)

		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "WATCH", "tx-watch")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "tx-watch", "1")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "QUEUED"}, "SET", "tx-watch", "2")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.Array{Null: true}, "EXEC")
		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("1")}, 2*time.Second, "GET", "tx-watch")

		cancelReplica()
		select {
		case err := <-replicaErrCh:
			if err != nil {
				t.Fatalf("replica ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("replica did not stop within timeout")
		}

		cancelMaster()
		select {
		case err := <-masterErrCh:
			if err != nil {
				t.Fatalf("master ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("master did not stop within timeout")
		}
	})
}

// TestMasterPropagatesActiveEvictionOfExpiredKey pins that a key the active TTL
// eviction loop removes is treated as the keyspace mutation it is: the master
// sends a DEL naming it to its replicas, records that DEL in its AOF, and
// invalidates any WATCH guarding the key. Without that, a replica keeps serving
// a key the master has already dropped, and replaying the AOF resurrects it.
func TestMasterPropagatesActiveEvictionOfExpiredKey(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
		cfg := aofConfig(base, aofPath)

		logger := stashlogger.New(cfg.LogLevel)
		store := storage.NewStore()
		srv := newServer(t, cfg, logger, store)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.ListenAndServe(ctx)
		}()

		addr := waitForAddr(t, srv)
		replicaConn, replicaParser := attachTestReplica(t, srv, addr)

		clientConn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("Dial(%q) client error = %v", addr, err)
		}
		defer closeTestResource(t, clientConn)
		clientParser := protocol.NewParser(clientConn)

		// The key must outlive the WATCH, so that the transaction is aborted by the
		// eviction rather than by the SET that armed the TTL. No TTL is long enough
		// on a loaded machine, so the watcher reads the key after its WATCH: a key
		// that is still there was watched alive. One that is gone is replaced by a
		// new key with twice the TTL on a new connection, which watches nothing else,
		// once the old key's DEL has left the replica's stream.
		const attempts = 4
		ttl := 300 * time.Millisecond
		var (
			key           string
			watcherConn   net.Conn
			watcherParser *protocol.Parser
		)
		for attempt := 1; ; attempt++ {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatalf("Dial(%q) watcher error = %v", addr, err)
			}
			defer closeTestResource(t, conn)
			watcherConn, watcherParser = conn, protocol.NewParser(conn)

			key = fmt.Sprintf("ephemeral-%d", attempt)
			assertCommandResponse(t, clientConn, clientParser, protocol.SimpleString{Value: "OK"}, "SET", key, "value", "PX", fmt.Sprint(ttl.Milliseconds()))
			assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "WATCH", key)

			if err := protocol.WriteValue(watcherConn, request("GET", key)); err != nil {
				t.Fatalf("WriteValue(GET %s) error = %v", key, err)
			}
			got, err := watcherParser.Parse()
			if err != nil {
				t.Fatalf("Parse() of the GET %s reply error = %v", key, err)
			}
			_, expired, ok := integrationBulkStringContent(got)
			if !ok {
				t.Fatalf("GET %s after WATCH = %#v, want a bulk string", key, got)
			}
			if !expired {
				break
			}
			if attempt == attempts {
				t.Fatalf("GET %s after WATCH was null on each of %d attempts, the last with a TTL of %v: no key outlived its WATCH", key, attempts, ttl)
			}
			waitForPropagatedDelete(t, replicaConn, replicaParser, key)
			ttl *= 2
		}

		waitForPropagatedDelete(t, replicaConn, replicaParser, key)

		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.SimpleString{Value: "QUEUED"}, "SET", key, "again")
		assertCommandResponse(t, watcherConn, watcherParser, protocol.Array{Null: true}, "EXEC")

		cancel()
		waitForServerStop(t, errCh)

		recorded, err := os.ReadFile(aofPath)
		if err != nil {
			t.Fatalf("ReadFile(%q) error = %v", aofPath, err)
		}
		wantFrame, err := protocol.EncodeValues([]protocol.Value{request("DEL", key)})
		if err != nil {
			t.Fatalf("EncodeValues() error = %v", err)
		}
		if !bytes.Contains(recorded, wantFrame) {
			t.Fatalf("AOF = %q, want it to contain the eviction frame %q", recorded, wantFrame)
		}
	})
}

// attachTestReplica completes the replica handshake on a raw connection and
// returns it positioned at the start of the propagated command stream.
func attachTestReplica(t *testing.T, srv *server.Server, addr string) (net.Conn, *protocol.Parser) {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial(%q) replica error = %v", addr, err)
	}
	t.Cleanup(func() { closeTestResource(t, conn) })

	parser := protocol.NewParser(conn)
	assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "REPLCONF", "listening-port", "6380")

	if err := protocol.WriteValue(conn, request("PSYNC", "?", "-1")); err != nil {
		t.Fatalf("WriteValue(PSYNC) error = %v", err)
	}
	if _, err := parser.Parse(); err != nil {
		t.Fatalf("Parse() FULLRESYNC error = %v", err)
	}
	if _, err := parser.Parse(); err != nil {
		t.Fatalf("Parse() snapshot error = %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.ReplicaCount() == 1 {
			return conn, parser
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("ReplicaCount() = %d, want 1", srv.ReplicaCount())
	return nil, nil
}

// waitForPropagatedDelete consumes the propagated command stream until the
// deletion of key arrives, tolerating the writes that armed it.
func waitForPropagatedDelete(t *testing.T, conn net.Conn, parser *protocol.Parser, key string) {
	t.Helper()

	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v", err)
	}
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()

	for {
		propagated, err := decodeReplicaRequest(parser)
		if err != nil {
			t.Fatalf("waiting for propagated DEL %q: %v", key, err)
		}
		if propagated.Name != "DEL" {
			continue
		}
		if len(propagated.Args) != 1 || string(propagated.Args[0]) != key {
			t.Fatalf("propagated DEL args = %q, want [%s]", propagated.Args, key)
		}
		return
	}
}

// TestTheMasterSendsAnAttachedReplicaNothingButTheStream has an attached replica
// send requests on its replication link that would each get a reply from a
// client's connection: Redis 7's REPLCONF ACK with an AOF offset (FACK), which
// Stash refuses for its arity, a command, an unknown command, and a frame that
// cannot be parsed. Redis never answers a replica's REPLCONF ACK, and its
// replication link carries nothing but the stream. The master used to answer
// each request into the stream, where under --event-loop a reply could land
// inside a replication frame, since the stream is written in 1 MiB chunks that
// ignore frame boundaries. Acknowledgements must still count.
func TestTheMasterSendsAnAttachedReplicaNothingButTheStream(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		master := newServer(t, cfg, stashlogger.New(cfg.LogLevel), storage.NewStore())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- master.ListenAndServe(ctx) }()
		addr := waitForAddr(t, master)

		replica, replicaParser := attachTestReplica(t, master, addr)
		client, clientParser := dialClient(t, addr)

		set, err := protocol.EncodeValues([]protocol.Value{request("SET", "k", "v")})
		if err != nil {
			t.Fatalf("EncodeValues() error = %v", err)
		}
		assertCommandResponse(t, client, clientParser, protocol.SimpleString{Value: "OK"}, "SET", "k", "v")
		if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() error = %v", err)
		}
		if err := assertReplicaRequest(replicaParser, "SET", "k", "v"); err != nil {
			t.Fatalf("first propagated write: %v", err)
		}

		// Each would get a reply on a client's connection. The acknowledgement
		// last shows, through INFO, that the master has run all of them.
		acked := fmt.Sprint(len(set))
		pipeline, err := protocol.EncodeValues([]protocol.Value{
			request("REPLCONF", "ACK", acked, "FACK", "0"),
			request("PING"),
			request("GET", "k"),
			request("NOSUCHCOMMAND"),
			request("REPLCONF", "ACK", acked),
		})
		if err != nil {
			t.Fatalf("EncodeValues() error = %v", err)
		}
		if _, err := replica.Write(pipeline); err != nil {
			t.Fatalf("Write(pipeline) error = %v", err)
		}
		waitForReplicaAcknowledgement(t, client, clientParser)

		assertCommandResponse(t, client, clientParser, protocol.SimpleString{Value: "OK"}, "SET", "k2", "v2")
		if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() error = %v", err)
		}
		next, err := replicaParser.Parse()
		if err != nil {
			t.Fatalf("Parse() after the replica's requests error = %v", err)
		}
		if propagated, err := command.DecodeRequest(next); err != nil || propagated.Name != "SET" {
			t.Fatalf("after its own requests the replica read %#v, want the propagated SET k2 v2", next)
		}

		// A frame that cannot be parsed closes the link, with no reply first.
		if _, err := replica.Write([]byte("*x\r\n")); err != nil {
			t.Fatalf("Write(garbage) error = %v", err)
		}
		if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() error = %v", err)
		}
		if value, err := replicaParser.Parse(); err == nil {
			t.Fatalf("after a frame that cannot be parsed the replica read %#v, want the link closed", value)
		} else if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("after a frame that cannot be parsed Parse() error = %v, want the link closed", err)
		}

		cancel()
		waitForServerStop(t, errCh)
	})
}

// waitForReplicaAcknowledgement waits until INFO replication on conn shows the
// one replica attached having acknowledged the whole stream.
func waitForReplicaAcknowledgement(t *testing.T, conn net.Conn, parser *protocol.Parser) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for {
		fields := infoFields(t, conn, parser, "replication")
		want := ",offset=" + fields["master_repl_offset"]
		if strings.HasSuffix(fields["slave0"], want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("INFO replication slave0 = %q, want it to end in %q", fields["slave0"], want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAnAttachedReplicaIsPushedNoMessageOrMonitorEvent has an attached replica
// send SUBSCRIBE or MONITOR on its replication link, whose stream a pushed
// message or MONITOR event would corrupt. As in Redis, MONITOR from a replica is
// ignored, and a replica that sends SUBSCRIBE is closed, as Redis closes a
// replica whose command produces a reply. The master used to subscribe the
// replica, or make it a monitor, and push into its stream.
func TestAnAttachedReplicaIsPushedNoMessageOrMonitorEvent(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		t.Run("SUBSCRIBE closes the replica", func(t *testing.T) {
			master, replica, replicaParser, client, clientParser := attachedReplicaForPushes(t, cfg)

			if err := protocol.WriteValue(replica, request("SUBSCRIBE", "news")); err != nil {
				t.Fatalf("WriteValue(SUBSCRIBE) error = %v", err)
			}
			waitForReplicaCount(t, master, 0, "after the replica sent SUBSCRIBE")
			assertCommandResponse(t, client, clientParser, protocol.Integer{Value: 0}, "PUBLISH", "news", "hello")

			// What the master sent the replica: the stream so far, then the close.
			if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatalf("SetReadDeadline() error = %v", err)
			}
			for {
				value, err := replicaParser.Parse()
				if err != nil {
					if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
						t.Fatalf("after SUBSCRIBE Parse() error = %v, want the link closed", err)
					}
					break
				}
				if _, err := command.DecodeRequest(value); err != nil {
					t.Fatalf("after SUBSCRIBE the replica read %#v, which is not a command of the stream", value)
				}
			}
		})

		t.Run("MONITOR is ignored", func(t *testing.T) {
			_, replica, replicaParser, client, clientParser := attachedReplicaForPushes(t, cfg)

			// The acknowledgement after MONITOR shows, through INFO, that the master
			// has run MONITOR and still takes the replica's requests.
			set, err := protocol.EncodeValues([]protocol.Value{request("SET", "before", "1")})
			if err != nil {
				t.Fatalf("EncodeValues() error = %v", err)
			}
			pipeline, err := protocol.EncodeValues([]protocol.Value{request("MONITOR"), request("REPLCONF", "ACK", fmt.Sprint(len(set)))})
			if err != nil {
				t.Fatalf("EncodeValues() error = %v", err)
			}
			if _, err := replica.Write(pipeline); err != nil {
				t.Fatalf("Write(MONITOR, REPLCONF ACK) error = %v", err)
			}
			waitForReplicaAcknowledgement(t, client, clientParser)

			assertCommandResponse(t, client, clientParser, protocol.SimpleString{Value: "OK"}, "SET", "after", "2")
			if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatalf("SetReadDeadline() error = %v", err)
			}
			if err := assertReplicaRequest(replicaParser, "SET", "after", "2"); err != nil {
				t.Fatalf("after MONITOR: %v", err)
			}
			if err := assertNoFurtherReplicaRequests(replica, replicaParser, 200*time.Millisecond); err != nil {
				t.Fatalf("after MONITOR and a write: %v", err)
			}
		})
	})
}

// attachedReplicaForPushes starts a master, attaches a replica to it, and has a
// client write SET before 1, which the replica has read when it returns.
func attachedReplicaForPushes(t *testing.T, cfg config.Config) (*server.Server, net.Conn, *protocol.Parser, net.Conn, *protocol.Parser) {
	t.Helper()

	master := newServer(t, cfg, stashlogger.New(cfg.LogLevel), storage.NewStore())
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- master.ListenAndServe(ctx) }()
	t.Cleanup(func() {
		cancel()
		waitForServerStop(t, errCh)
	})
	addr := waitForAddr(t, master)

	replica, replicaParser := attachTestReplica(t, master, addr)
	client, clientParser := dialClient(t, addr)
	assertCommandResponse(t, client, clientParser, protocol.SimpleString{Value: "OK"}, "SET", "before", "1")
	if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline() error = %v", err)
	}
	if err := assertReplicaRequest(replicaParser, "SET", "before", "1"); err != nil {
		t.Fatalf("first propagated write: %v", err)
	}
	return master, replica, replicaParser, client, clientParser
}

// startReplicaBeforeSnapshot holds the master's reply to PSYNC so local
// clients can WATCH keys before the replacement. The returned function
// waits until the replica has applied the snapshot.
func startReplicaBeforeSnapshot(t *testing.T, cfg config.Config, alsoWaitFor ...string) (string, func(...storage.StringSnapshotEntry)) {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	cfg.ReplicaOf = listener.Addr().String()
	var logs synchronizedBuffer
	addr, stop, errCh := startTestServerWithLogger(t, cfg, slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() {
		stop()
		waitForServerStop(t, errCh)
	})
	if err := listener.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	parser := protocol.NewParser(conn)
	send := func(value protocol.Value) {
		t.Helper()
		if err := protocol.WriteValue(conn, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := assertReplicaRequest(parser, "PING"); err != nil {
		t.Fatal(err)
	}
	send(protocol.SimpleString{Value: "PONG"})
	if req, err := decodeReplicaRequest(parser); err != nil || req.Name != "REPLCONF" {
		t.Fatalf("expected REPLCONF, got %v, %v", req, err)
	}
	send(protocol.SimpleString{Value: "OK"})
	if err := assertReplicaRequest(parser, "PSYNC", "?", "-1"); err != nil {
		t.Fatal(err)
	}
	return addr, func(entries ...storage.StringSnapshotEntry) {
		t.Helper()
		snapshot, _ := rdb.BuildSnapshot(entries)
		send(protocol.SimpleString{Value: "FULLRESYNC test-replid 0"})
		send(protocol.BulkString{Data: snapshot})
		waitForLogFragments(t, &logs, 5*time.Second, "applied full resync snapshot")
		if len(alsoWaitFor) > 0 {
			waitForLogFragments(t, &logs, 5*time.Second, alsoWaitFor...)
		}
	}
}

func TestAReplicaReportsAnUnfinishedResyncUntilTheLogIsReplaced(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		dir := filepath.Join(t.TempDir(), "data")
		cfg.AOFPath = filepath.Join(dir, "replica.aof")
		addr, replace := startReplicaBeforeSnapshot(t, cfg, "failed to create rewrite temp file")
		conn, parser := dialClient(t, addr)
		pending := func() string {
			t.Helper()
			return infoFields(t, conn, parser, "persistence")["aof_pending_resync"]
		}
		if got := pending(); got != "0" {
			t.Fatalf("pending before full resync = %q", got)
		}

		// The open file still takes writes, but the rewrite cannot make
		// a temporary file until its parent directory is back.
		if err := os.Rename(dir, dir+".held"); err != nil {
			t.Fatal(err)
		}
		replace(storage.StringSnapshotEntry{Key: "fresh", Value: []byte("value")})
		if err := os.Rename(dir+".held", dir); err != nil {
			t.Fatal(err)
		}
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "later", "2")
		if got := pending(); got != "1" {
			t.Fatalf("pending after an unsuccessful rewrite and a later write = %q", got)
		}
		assertEventuallyCommandResponse(t, conn, parser, protocol.SimpleString{Value: "Background append only file rewriting started"}, 5*time.Second, "BGREWRITEAOF")
		deadline := time.Now().Add(5 * time.Second)
		for pending() != "0" {
			if time.Now().After(deadline) {
				t.Fatal("repair did not clear the pending resync")
			}
			time.Sleep(time.Millisecond)
		}
		data, err := os.ReadFile(cfg.AOFPath)
		if err != nil || !bytes.Contains(data, []byte("fresh")) || !bytes.Contains(data, []byte("later")) {
			t.Fatalf("repaired log = %q, %v", data, err)
		}
	})
}

func TestFullResyncInvalidatesWatchesOnReplacedKeys(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		addr, replace := startReplicaBeforeSnapshot(t, cfg)
		ok := protocol.SimpleString{Value: "OK"}
		writer, writerParser := dialClient(t, addr)
		assertCommandResponse(t, writer, writerParser, ok, "SET", "changed", "old")
		assertCommandResponse(t, writer, writerParser, ok, "SET", "", "old")
		watch := func(key string) func(protocol.Value) {
			conn, parser := dialClient(t, addr)
			assertCommandResponse(t, conn, parser, ok, "WATCH", key)
			assertCommandResponse(t, conn, parser, ok, "MULTI")
			assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "QUEUED"}, "PING")
			return func(want protocol.Value) {
				t.Helper()
				assertCommandResponse(t, conn, parser, want, "EXEC")
			}
		}
		changed, removed, added, missing := watch("changed"), watch(""), watch("new"), watch("absent")
		replace(storage.StringSnapshotEntry{Key: "changed", Value: []byte("new")},
			storage.StringSnapshotEntry{Key: "new", Value: []byte("added")})
		changed(protocol.Array{Null: true})
		removed(protocol.Array{Null: true})
		added(protocol.Array{Null: true})
		missing(protocol.Array{Elements: []protocol.Value{protocol.SimpleString{Value: "PONG"}}})
	})
}

func TestFullResyncAppliesTheReplicaMemoryLimitBeforeServingTheSnapshot(t *testing.T) {
	cfg := defaultTestConfig()
	cfg.MaxMemory = 64
	forEachNetworkingMode(t, cfg, func(t *testing.T, cfg config.Config) {
		addr, replace := startReplicaBeforeSnapshot(t, cfg)
		conn, parser := dialClient(t, addr)
		replace(storage.StringSnapshotEntry{Key: "oversized", Value: bytes.Repeat([]byte("x"), 200)})
		if got := infoFields(t, conn, parser, "memory")["used_memory"]; got != "0" {
			t.Fatalf("used_memory = %s after full resync, want zero after eviction", got)
		}
		assertCommandResponse(t, conn, parser, protocol.BulkString{Null: true}, "GET", "oversized")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "k", "v")
	})
}

func TestMasterFullResyncTransfersExistingKeyspace(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		masterCfg := base

		logger := stashlogger.New(masterCfg.LogLevel)

		masterStore := storage.NewStore()
		master := newServer(t, masterCfg, logger, masterStore)

		masterCtx, cancelMaster := context.WithCancel(context.Background())
		defer cancelMaster()

		masterErrCh := make(chan error, 1)
		go func() {
			masterErrCh <- master.ListenAndServe(masterCtx)
		}()

		masterAddr := waitForAddr(t, master)

		masterConn, err := net.Dial("tcp", masterAddr)
		if err != nil {
			t.Fatalf("Dial(%q) master error = %v", masterAddr, err)
		}
		defer closeTestResource(t, masterConn)
		masterParser := protocol.NewParser(masterConn)

		// Populate the master before any replica exists, so these keys can only
		// reach the replica through the full resync snapshot.
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "preexisting", "value")
		assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "second", "another")
		// RDB support is scoped to string keys; a collection on the master must not
		// break the handshake, it is simply absent from the snapshot.
		assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "HSET", "collection", "field", "value")

		replicaCfg := config.Default()
		replicaCfg.Host = "127.0.0.1"
		replicaCfg.Port = 0
		replicaCfg.LogLevel = "error"
		replicaCfg.EvictionInterval = 5 * time.Millisecond
		replicaCfg.EvictionSampleSize = 10
		replicaCfg.DumpPath = ""
		replicaCfg.ReplicaOf = masterAddr

		replicaStore := storage.NewStore()
		replica := newServer(t, replicaCfg, logger, replicaStore)

		replicaCtx, cancelReplica := context.WithCancel(context.Background())
		defer cancelReplica()

		replicaErrCh := make(chan error, 1)
		go func() {
			replicaErrCh <- replica.ListenAndServe(replicaCtx)
		}()

		replicaAddr := waitForAddr(t, replica)

		replicaConn, err := net.Dial("tcp", replicaAddr)
		if err != nil {
			t.Fatalf("Dial(%q) replica error = %v", replicaAddr, err)
		}
		defer closeTestResource(t, replicaConn)
		replicaParser := protocol.NewParser(replicaConn)

		assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("value")}, 2*time.Second, "GET", "preexisting")
		assertCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("another")}, "GET", "second")
		assertCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Null: true}, "HGET", "collection", "field")

		cancelReplica()
		select {
		case err := <-replicaErrCh:
			if err != nil {
				t.Fatalf("replica ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("replica did not stop within timeout")
		}

		cancelMaster()
		select {
		case err := <-masterErrCh:
			if err != nil {
				t.Fatalf("master ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("master did not stop within timeout")
		}
	})
}

func TestPublishPropagatesToReplicaSubscribers(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, base config.Config) {
		masterCfg := base

		logger := stashlogger.New(masterCfg.LogLevel)

		masterStore := storage.NewStore()
		master := newServer(t, masterCfg, logger, masterStore)

		masterCtx, cancelMaster := context.WithCancel(context.Background())
		defer cancelMaster()

		masterErrCh := make(chan error, 1)
		go func() {
			masterErrCh <- master.ListenAndServe(masterCtx)
		}()

		masterAddr := waitForAddr(t, master)

		replicaCfg := config.Default()
		replicaCfg.Host = "127.0.0.1"
		replicaCfg.Port = 0
		replicaCfg.LogLevel = "error"
		replicaCfg.EvictionInterval = 5 * time.Millisecond
		replicaCfg.EvictionSampleSize = 10
		replicaCfg.DumpPath = ""
		replicaCfg.ReplicaOf = masterAddr

		replicaStore := storage.NewStore()
		replica := newServer(t, replicaCfg, logger, replicaStore)

		replicaCtx, cancelReplica := context.WithCancel(context.Background())
		defer cancelReplica()

		replicaErrCh := make(chan error, 1)
		go func() {
			replicaErrCh <- replica.ListenAndServe(replicaCtx)
		}()

		replicaAddr := waitForAddr(t, replica)

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if master.ReplicaCount() == 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if master.ReplicaCount() != 1 {
			t.Fatalf("ReplicaCount() = %d, want 1", master.ReplicaCount())
		}

		publisherConn, err := net.Dial("tcp", masterAddr)
		if err != nil {
			t.Fatalf("Dial(%q) publisher error = %v", masterAddr, err)
		}
		defer closeTestResource(t, publisherConn)
		publisherParser := protocol.NewParser(publisherConn)

		masterSubscriberConn, err := net.Dial("tcp", masterAddr)
		if err != nil {
			t.Fatalf("Dial(%q) master subscriber error = %v", masterAddr, err)
		}
		defer closeTestResource(t, masterSubscriberConn)
		masterSubscriberParser := protocol.NewParser(masterSubscriberConn)

		replicaSubscriberConn, err := net.Dial("tcp", replicaAddr)
		if err != nil {
			t.Fatalf("Dial(%q) replica subscriber error = %v", replicaAddr, err)
		}
		defer closeTestResource(t, replicaSubscriberConn)
		replicaSubscriberParser := protocol.NewParser(replicaSubscriberConn)

		assertCommandResponse(t, masterSubscriberConn, masterSubscriberParser, protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "subscribe"},
			protocol.BulkString{Data: []byte("updates")},
			protocol.Integer{Value: 1},
		}}, "SUBSCRIBE", "updates")
		assertCommandResponse(t, replicaSubscriberConn, replicaSubscriberParser, protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "subscribe"},
			protocol.BulkString{Data: []byte("updates")},
			protocol.Integer{Value: 1},
		}}, "SUBSCRIBE", "updates")

		if err := protocol.WriteValue(publisherConn, request("PUBLISH", "updates", "hello")); err != nil {
			t.Fatalf("WriteValue(PUBLISH) error = %v", err)
		}
		publishResponse, err := publisherParser.Parse()
		if err != nil {
			t.Fatalf("Parse() PUBLISH response error = %v", err)
		}
		publishedCount, ok := publishResponse.(protocol.Integer)
		if !ok {
			t.Fatalf("PUBLISH response type = %T, want protocol.Integer", publishResponse)
		}
		if publishedCount.Value < 1 {
			t.Fatalf("PUBLISH subscriber count = %d, want at least 1 local subscriber", publishedCount.Value)
		}

		masterMessage, err := masterSubscriberParser.Parse()
		if err != nil {
			t.Fatalf("Parse() master subscriber message error = %v", err)
		}
		assertValuesEqual(t, masterMessage, protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "message"},
			protocol.BulkString{Data: []byte("updates")},
			protocol.BulkString{Data: []byte("hello")},
		}})

		if err := replicaSubscriberConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() replica subscriber error = %v", err)
		}
		replicaMessage, err := replicaSubscriberParser.Parse()
		if err != nil {
			t.Fatalf("Parse() replica subscriber message error = %v", err)
		}
		if err := replicaSubscriberConn.SetReadDeadline(time.Time{}); err != nil {
			t.Fatalf("reset SetReadDeadline() replica subscriber error = %v", err)
		}
		assertValuesEqual(t, replicaMessage, protocol.Array{Elements: []protocol.Value{
			protocol.TextBulkString{Value: "message"},
			protocol.BulkString{Data: []byte("updates")},
			protocol.BulkString{Data: []byte("hello")},
		}})

		cancelReplica()
		select {
		case err := <-replicaErrCh:
			if err != nil {
				t.Fatalf("replica ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("replica did not stop within timeout")
		}

		cancelMaster()
		select {
		case err := <-masterErrCh:
			if err != nil {
				t.Fatalf("master ListenAndServe() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("master did not stop within timeout")
		}
	})
}

func TestWaitReturnsReplicaAcknowledgements(t *testing.T) {
	masterCfg := config.Default()
	masterCfg.Host = "127.0.0.1"
	masterCfg.Port = 0
	masterCfg.LogLevel = "error"
	masterCfg.EvictionInterval = 5 * time.Millisecond
	masterCfg.EvictionSampleSize = 10
	masterCfg.DumpPath = ""

	logger := stashlogger.New(masterCfg.LogLevel)

	masterStore := storage.NewStore()
	master := newServer(t, masterCfg, logger, masterStore)

	masterCtx, cancelMaster := context.WithCancel(context.Background())
	defer cancelMaster()

	masterErrCh := make(chan error, 1)
	go func() {
		masterErrCh <- master.ListenAndServe(masterCtx)
	}()

	masterAddr := waitForAddr(t, master)

	replicaCfg := config.Default()
	replicaCfg.Host = "127.0.0.1"
	replicaCfg.Port = 0
	replicaCfg.LogLevel = "error"
	replicaCfg.EvictionInterval = 5 * time.Millisecond
	replicaCfg.EvictionSampleSize = 10
	replicaCfg.DumpPath = ""
	replicaCfg.ReplicaOf = masterAddr

	replicaStore := storage.NewStore()
	replica := newServer(t, replicaCfg, logger, replicaStore)

	replicaCtx, cancelReplica := context.WithCancel(context.Background())
	defer cancelReplica()

	replicaErrCh := make(chan error, 1)
	go func() {
		replicaErrCh <- replica.ListenAndServe(replicaCtx)
	}()

	_ = waitForAddr(t, replica)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if master.ReplicaCount() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if master.ReplicaCount() != 1 {
		t.Fatalf("ReplicaCount() = %d, want 1", master.ReplicaCount())
	}

	masterConn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		t.Fatalf("Dial(%q) master error = %v", masterAddr, err)
	}
	defer closeTestResource(t, masterConn)
	masterParser := protocol.NewParser(masterConn)

	assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "WAIT", "1", "1000")
	assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "wait-key", "ready")
	assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "WAIT", "1", "1000")

	cancelReplica()
	select {
	case err := <-replicaErrCh:
		if err != nil {
			t.Fatalf("replica ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replica did not stop within timeout")
	}

	cancelMaster()
	select {
	case err := <-masterErrCh:
		if err != nil {
			t.Fatalf("master ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("master did not stop within timeout")
	}
}

// startMasterWithLateReplica starts a master, makes writesBefore writes to it
// (SET a 1, SET b 2, ...), and then starts a replica of it. Once the master has
// registered the replica, it writes SET greeting hello on the same connection,
// and returns that connection once the replica holds greeting. Both servers stop
// when the test ends.
func startMasterWithLateReplica(t *testing.T, writesBefore int) (net.Conn, *protocol.Parser) {
	t.Helper()

	logger := stashlogger.New("error")
	masterStore := storage.NewStore()
	master := newServer(t, defaultTestConfig(), logger, masterStore)
	masterCtx, cancelMaster := context.WithCancel(context.Background())
	masterErrCh := make(chan error, 1)
	go func() {
		masterErrCh <- master.ListenAndServe(masterCtx)
	}()
	t.Cleanup(func() {
		cancelMaster()
		waitForServerStop(t, masterErrCh)
	})
	masterAddr := waitForAddr(t, master)

	writerConn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		t.Fatalf("Dial(%q) master error = %v", masterAddr, err)
	}
	t.Cleanup(func() { closeTestResource(t, writerConn) })
	writerParser := protocol.NewParser(writerConn)

	for i := 0; i < writesBefore; i++ {
		key, value := string(rune('a'+i)), fmt.Sprint(i+1)
		assertCommandResponse(t, writerConn, writerParser, protocol.SimpleString{Value: "OK"}, "SET", key, value)
	}

	replicaCfg := defaultTestConfig()
	replicaCfg.ReplicaOf = masterAddr
	replicaAddr, cancelReplica, replicaErrCh := startTestServer(t, replicaCfg)
	t.Cleanup(func() {
		cancelReplica()
		waitForServerStop(t, replicaErrCh)
	})

	// Write only once the master has registered the replica, so that the write
	// is in its stream, after its base offset, rather than in its snapshot.
	waitForReplicaCount(t, master, 1, "before the write")
	assertCommandResponse(t, writerConn, writerParser, protocol.SimpleString{Value: "OK"}, "SET", "greeting", "hello")

	replicaConn, err := net.Dial("tcp", replicaAddr)
	if err != nil {
		t.Fatalf("Dial(%q) replica error = %v", replicaAddr, err)
	}
	t.Cleanup(func() { closeTestResource(t, replicaConn) })
	replicaParser := protocol.NewParser(replicaConn)
	assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("hello")}, 2*time.Second, "GET", "greeting")

	return writerConn, writerParser
}

// waitForReplicaCount waits until master has want Replicas attached.
func waitForReplicaCount(t *testing.T, master *server.Server, want int, when string) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for master.ReplicaCount() != want {
		if time.Now().After(deadline) {
			t.Fatalf("ReplicaCount() = %d, want %d %s", master.ReplicaCount(), want, when)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestWaitCountsAReplicaThatAttachedAfterEarlierWrites writes to a master before a
// replica attaches, then waits on a write made after. The replica counts its
// offset from zero when it attaches, while the master's includes the earlier
// writes, so WAIT has to count the replica from the master's offset at attach.
// It compared the two raw: with three writes before the attach, the replica's
// acknowledgements stayed 81 bytes short of every later write, more than the
// GETACK it counts into each acknowledgement makes up. A WAIT that has to wait is
// an error under --event-loop by design, so this runs in the default mode only.
func TestWaitCountsAReplicaThatAttachedAfterEarlierWrites(t *testing.T) {
	tests := []struct {
		name         string
		writesBefore int
	}{
		{name: "no writes before the replica attached", writesBefore: 0},
		{name: "three writes before the replica attached", writesBefore: 3},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			writerConn, writerParser := startMasterWithLateReplica(t, tt.writesBefore)
			assertCommandResponse(t, writerConn, writerParser, protocol.Integer{Value: 1}, "WAIT", "1", "1000")
		})
	}
}

// TestInfoReportsAReplicasOffsetInTheMastersOffsets has a replica attach after
// earlier writes and acknowledge a later one, then reads INFO replication on the
// master. As in Redis, a slaveN line's offset is how far the replica has
// acknowledged the stream in the master's offsets, so a replica that holds
// everything sent to it shows master_repl_offset. It used to show the replica's
// own count, which leaves out the writes made before it attached.
func TestInfoReportsAReplicasOffsetInTheMastersOffsets(t *testing.T) {
	tests := []struct {
		name         string
		writesBefore int
	}{
		{name: "no writes before the replica attached", writesBefore: 0},
		{name: "three writes before the replica attached", writesBefore: 3},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			masterConn, masterParser := startMasterWithLateReplica(t, tt.writesBefore)
			// WAIT has the replica acknowledge everything it was sent, including
			// the GETACK, after which the master sends nothing more.
			assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "WAIT", "1", "1000")

			fields := infoFields(t, masterConn, masterParser, "replication")
			slave, ok := fields["slave0"]
			if !ok {
				t.Fatalf("INFO replication = %v, missing slave0", fields)
			}
			_, slaveOffset, found := strings.Cut(slave, ",offset=")
			if !found {
				t.Fatalf("slave0 = %q, missing an offset", slave)
			}
			if masterOffset := fields["master_repl_offset"]; slaveOffset != masterOffset {
				t.Fatalf("slave0 offset = %s, want master_repl_offset %s (slave0:%s)", slaveOffset, masterOffset, slave)
			}
		})
	}
}

// infoFields sends INFO section on conn and returns its name:value fields.
func infoFields(t *testing.T, conn net.Conn, parser *protocol.Parser, section string) map[string]string {
	t.Helper()

	if err := protocol.WriteValue(conn, request("INFO", section)); err != nil {
		t.Fatalf("WriteValue(INFO %s) error = %v", section, err)
	}
	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse(INFO %s) error = %v", section, err)
	}
	text, _, ok := integrationBulkStringContent(reply)
	if !ok {
		t.Fatalf("INFO %s reply type = %T, want a bulk string", section, reply)
	}

	fields := make(map[string]string)
	for _, line := range strings.Split(text, "\r\n") {
		if name, value, found := strings.Cut(line, ":"); found && !strings.HasPrefix(line, "#") {
			fields[name] = value
		}
	}
	return fields
}

// TestPsyncInsideMultiIsRefusedAndExecAborts sends PSYNC after MULTI. As in Redis,
// which marks PSYNC NO_MULTI, it is refused when queued and EXEC aborts, and the
// client is not left attached as a replica. It used to be queued, and EXEC
// answered with an invalid-response error and left the client marked a replica.
func TestPsyncInsideMultiIsRefusedAndExecAborts(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		addr, stop, errCh := startTestServer(t, cfg)
		defer stop()

		conn, parser := dialClient(t, addr)
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "REPLCONF", "listening-port", "6380")
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "MULTI")
		assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "ERR Command not allowed inside a transaction"}, "PSYNC", "?", "-1")
		assertCommandResponse(t, conn, parser, protocol.ErrorValue{Message: "EXECABORT Transaction discarded because of previous errors."}, "EXEC")

		fields := infoFields(t, conn, parser, "replication")
		if got := fields["connected_slaves"]; got != "0" {
			t.Fatalf("connected_slaves = %q, want 0", got)
		}
		// The connection is still an ordinary client.
		assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "after", "exec")
		assertCommandResponse(t, conn, parser, protocol.BulkString{Data: []byte("exec")}, "GET", "after")

		stop()
		waitForServerStop(t, errCh)
	})
}

// TestPsyncFromAConnectionThatIsAlreadyAReplicaIsIgnored has an attached replica
// send PSYNC again on its replication link. As in Redis, whose syncCommand
// returns without a reply for a client that is already a replica, the master
// answers nothing, keeps the replica attached once, and goes on sending it the
// same stream. It used to attach the replica a second time and send it a new
// FULLRESYNC and snapshot while the first attachment's stream could still carry
// writes the new snapshot already held, which the replica then applied twice.
func TestPsyncFromAConnectionThatIsAlreadyAReplicaIsIgnored(t *testing.T) {
	forEachNetworkingMode(t, defaultTestConfig(), func(t *testing.T, cfg config.Config) {
		master := newServer(t, cfg, stashlogger.New(cfg.LogLevel), storage.NewStore())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- master.ListenAndServe(ctx) }()
		addr := waitForAddr(t, master)

		replica, replicaParser := attachTestReplica(t, master, addr)
		client, clientParser := dialClient(t, addr)

		incr, err := protocol.EncodeValues([]protocol.Value{request("INCR", "counter")})
		if err != nil {
			t.Fatalf("EncodeValues() error = %v", err)
		}
		assertCommandResponse(t, client, clientParser, protocol.Integer{Value: 1}, "INCR", "counter")
		if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() error = %v", err)
		}
		if err := assertReplicaRequest(replicaParser, "INCR", "counter"); err != nil {
			t.Fatalf("first propagated write: %v", err)
		}

		// PSYNC again, then acknowledge what the stream has carried so far.
		// The master runs a connection's requests in order, so once INFO shows
		// the acknowledgement it has run the PSYNC.
		again := append(mustEncode(t, request("PSYNC", "?", "-1")), mustEncode(t, request("REPLCONF", "ACK", fmt.Sprint(len(incr))))...)
		if _, err := replica.Write(again); err != nil {
			t.Fatalf("Write(PSYNC, REPLCONF ACK) error = %v", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		var fields map[string]string
		for {
			fields = infoFields(t, client, clientParser, "replication")
			if !strings.HasSuffix(fields["slave0"], ",offset=0") || time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := fields["connected_slaves"]; got != "1" {
			t.Fatalf("connected_slaves = %q after a second PSYNC, want 1", got)
		}
		// Still the first attachment, which has acknowledged everything.
		if want := ",offset=" + fields["master_repl_offset"]; !strings.HasSuffix(fields["slave0"], want) {
			t.Fatalf("slave0 = %q after a second PSYNC and an acknowledgement of the whole stream, want it to end in %q", fields["slave0"], want)
		}

		assertCommandResponse(t, client, clientParser, protocol.Integer{Value: 2}, "INCR", "counter")
		if err := replica.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline() error = %v", err)
		}
		next, err := replicaParser.Parse()
		if err != nil {
			t.Fatalf("Parse() after a second PSYNC error = %v", err)
		}
		if propagated, err := command.DecodeRequest(next); err != nil || propagated.Name != "INCR" {
			t.Fatalf("after a second PSYNC the replica read %#v, want the propagated INCR counter", next)
		}
		if err := assertNoFurtherReplicaRequests(replica, replicaParser, 200*time.Millisecond); err != nil {
			t.Fatalf("after the second write: %v", err)
		}

		cancel()
		waitForServerStop(t, errCh)
	})
}

// mustEncode encodes value as RESP.
func mustEncode(t *testing.T, value protocol.Value) []byte {
	t.Helper()

	encoded, err := protocol.Encode(value)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	return encoded
}

func TestReplicationStructuredLogs(t *testing.T) {
	var masterLogs synchronizedBuffer
	masterLogger := slog.New(slog.NewTextHandler(&masterLogs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	masterCfg := config.Default()
	masterCfg.Host = "127.0.0.1"
	masterCfg.Port = 0
	masterCfg.LogLevel = "debug"
	masterCfg.EvictionInterval = 5 * time.Millisecond
	masterCfg.EvictionSampleSize = 10
	masterCfg.DumpPath = ""

	masterStore := storage.NewStore()
	master := newServer(t, masterCfg, masterLogger, masterStore)

	masterCtx, cancelMaster := context.WithCancel(context.Background())
	defer cancelMaster()

	masterErrCh := make(chan error, 1)
	go func() {
		masterErrCh <- master.ListenAndServe(masterCtx)
	}()

	masterAddr := waitForAddr(t, master)

	var replicaLogs synchronizedBuffer
	replicaLogger := slog.New(slog.NewTextHandler(&replicaLogs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	replicaCfg := config.Default()
	replicaCfg.Host = "127.0.0.1"
	replicaCfg.Port = 0
	replicaCfg.LogLevel = "debug"
	replicaCfg.EvictionInterval = 5 * time.Millisecond
	replicaCfg.EvictionSampleSize = 10
	replicaCfg.DumpPath = ""
	replicaCfg.ReplicaOf = masterAddr

	replicaStore := storage.NewStore()
	replica := newServer(t, replicaCfg, replicaLogger, replicaStore)

	replicaCtx, cancelReplica := context.WithCancel(context.Background())
	defer cancelReplica()

	replicaErrCh := make(chan error, 1)
	go func() {
		replicaErrCh <- replica.ListenAndServe(replicaCtx)
	}()

	replicaAddr := waitForAddr(t, replica)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if master.ReplicaCount() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if master.ReplicaCount() != 1 {
		t.Fatalf("ReplicaCount() = %d, want 1", master.ReplicaCount())
	}

	masterConn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		t.Fatalf("Dial(%q) master error = %v", masterAddr, err)
	}
	defer closeTestResource(t, masterConn)
	masterParser := protocol.NewParser(masterConn)

	replicaConn, err := net.Dial("tcp", replicaAddr)
	if err != nil {
		t.Fatalf("Dial(%q) replica error = %v", replicaAddr, err)
	}
	defer closeTestResource(t, replicaConn)
	replicaParser := protocol.NewParser(replicaConn)

	assertCommandResponse(t, masterConn, masterParser, protocol.SimpleString{Value: "OK"}, "SET", "name", "Stash")
	// WAIT is what waits for the replica, so it answers as soon as the replica
	// acknowledges and its timeout only bounds a replica that never does. The
	// replica can still be loading its snapshot when WAIT starts, since the master
	// counts it from the moment it copies the snapshot, and a process that the
	// machine leaves unscheduled for longer than a short timeout would answer 0
	// with the acknowledgement already waiting on the socket.
	assertCommandResponse(t, masterConn, masterParser, protocol.Integer{Value: 1}, "WAIT", "1", "30000")
	assertEventuallyCommandResponse(t, replicaConn, replicaParser, protocol.BulkString{Data: []byte("Stash")}, 2*time.Second, "GET", "name")

	cancelReplica()
	select {
	case err := <-replicaErrCh:
		if err != nil {
			t.Fatalf("replica ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replica did not stop within timeout")
	}

	cancelMaster()
	select {
	case err := <-masterErrCh:
		if err != nil {
			t.Fatalf("master ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("master did not stop within timeout")
	}

	// Every connection's teardown ran before the master stopped, so the replica is
	// out of the registry whichever path removed it.
	if got := master.ReplicaCount(); got != 0 {
		t.Fatalf("ReplicaCount() after the master stopped = %d, want 0", got)
	}

	// Two paths remove a replica that leaves, the connection's teardown and the
	// Master when a frame it pushes finds the connection closed, and whichever
	// runs first logs it as disconnected. Both have run when ListenAndServe
	// returns.
	masterOutput := masterLogs.String()
	for _, fragment := range []string{"replica registered", "requested replica acknowledgements", "replica acknowledged offset", "WAIT completed", "replica disconnected"} {
		if !strings.Contains(masterOutput, fragment) {
			t.Fatalf("master logs missing %q\nlogs:\n%s", fragment, masterOutput)
		}
	}
	if strings.Contains(masterOutput, "dropping a replica") {
		t.Fatalf("master logs a replica that left as dropped\nlogs:\n%s", masterOutput)
	}

	replicaOutput := replicaLogs.String()
	for _, fragment := range []string{"applied full resync snapshot", "replication stream command received"} {
		if !strings.Contains(replicaOutput, fragment) {
			t.Fatalf("replica logs missing %q\nlogs:\n%s", fragment, replicaOutput)
		}
	}
}

func TestWaitTimesOutWithoutReplicas(t *testing.T) {
	cfg := config.Default()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.LogLevel = "error"
	cfg.EvictionInterval = 5 * time.Millisecond
	cfg.EvictionSampleSize = 10
	cfg.DumpPath = ""

	logger := stashlogger.New(cfg.LogLevel)
	store := storage.NewStore()
	srv := newServer(t, cfg, logger, store)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	addr := waitForAddr(t, srv)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial(%q) error = %v", addr, err)
	}
	defer closeTestResource(t, conn)
	parser := protocol.NewParser(conn)

	assertCommandResponse(t, conn, parser, protocol.SimpleString{Value: "OK"}, "SET", "solo", "1")
	assertCommandResponse(t, conn, parser, protocol.Integer{Value: 0}, "WAIT", "1", "50")

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not stop within timeout")
	}
}

func TestWaitUsesPerClientReplicationOffset(t *testing.T) {
	masterCfg := config.Default()
	masterCfg.Host = "127.0.0.1"
	masterCfg.Port = 0
	masterCfg.LogLevel = "error"
	masterCfg.EvictionInterval = 5 * time.Millisecond
	masterCfg.EvictionSampleSize = 10
	masterCfg.DumpPath = ""

	logger := stashlogger.New(masterCfg.LogLevel)

	masterStore := storage.NewStore()
	master := newServer(t, masterCfg, logger, masterStore)

	masterCtx, cancelMaster := context.WithCancel(context.Background())
	defer cancelMaster()

	masterErrCh := make(chan error, 1)
	go func() {
		masterErrCh <- master.ListenAndServe(masterCtx)
	}()

	masterAddr := waitForAddr(t, master)

	replicaCfg := config.Default()
	replicaCfg.Host = "127.0.0.1"
	replicaCfg.Port = 0
	replicaCfg.LogLevel = "error"
	replicaCfg.EvictionInterval = 5 * time.Millisecond
	replicaCfg.EvictionSampleSize = 10
	replicaCfg.DumpPath = ""
	replicaCfg.ReplicaOf = masterAddr

	replicaStore := storage.NewStore()
	replica := newServer(t, replicaCfg, logger, replicaStore)

	replicaCtx, cancelReplica := context.WithCancel(context.Background())
	defer cancelReplica()

	replicaErrCh := make(chan error, 1)
	go func() {
		replicaErrCh <- replica.ListenAndServe(replicaCtx)
	}()

	_ = waitForAddr(t, replica)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if master.ReplicaCount() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if master.ReplicaCount() != 1 {
		t.Fatalf("ReplicaCount() = %d, want 1", master.ReplicaCount())
	}

	writerConn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		t.Fatalf("Dial(%q) writer error = %v", masterAddr, err)
	}
	defer closeTestResource(t, writerConn)
	writerParser := protocol.NewParser(writerConn)

	waiterConn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		t.Fatalf("Dial(%q) waiter error = %v", masterAddr, err)
	}
	defer closeTestResource(t, waiterConn)
	waiterParser := protocol.NewParser(waiterConn)

	assertCommandResponse(t, writerConn, writerParser, protocol.SimpleString{Value: "OK"}, "SET", "shared", "value")
	assertCommandResponse(t, waiterConn, waiterParser, protocol.Integer{Value: 1}, "WAIT", "1", "1000")

	cancelReplica()
	select {
	case err := <-replicaErrCh:
		if err != nil {
			t.Fatalf("replica ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replica did not stop within timeout")
	}

	cancelMaster()
	select {
	case err := <-masterErrCh:
		if err != nil {
			t.Fatalf("master ListenAndServe() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("master did not stop within timeout")
	}
}

func assertEventuallyCommandResponse(t *testing.T, conn net.Conn, parser *protocol.Parser, want protocol.Value, timeout time.Duration, parts ...string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var last protocol.Value
	var lastErr error

	for time.Now().Before(deadline) {
		if err := protocol.WriteValue(conn, request(parts...)); err != nil {
			t.Fatalf("WriteValue(%v) error = %v", parts, err)
		}

		got, err := parser.Parse()
		if err == nil && valuesEquivalent(got, want) {
			return
		}

		last = got
		lastErr = err
		time.Sleep(10 * time.Millisecond)
	}

	if lastErr != nil {
		t.Fatalf("eventual Parse(%v) last error = %v", parts, lastErr)
	}
	t.Fatalf("eventual response for %v = %#v, want %#v", parts, last, want)
}

func valuesEquivalent(got protocol.Value, want protocol.Value) bool {
	gotEncoded, gotErr := protocol.Encode(got)
	wantEncoded, wantErr := protocol.Encode(want)
	if gotErr != nil || wantErr != nil {
		return false
	}

	return bytes.Equal(gotEncoded, wantEncoded)
}

type synchronizedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

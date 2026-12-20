package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/record"
	"github.com/maltemindedal/stash/internal/replication"
	"github.com/maltemindedal/stash/internal/server"
	"github.com/maltemindedal/stash/internal/storage"
)

// Request is the parsed command sent by a client.
type Request struct {
	Name string
	Args [][]byte

	// effects records what one execution of the request did that its logged
	// and propagated frames depend on: the keys its Evictions removed, SET's
	// absolute expiry, a string update's inherited TTL, XADD's generated ID. It is the storage.Changes the
	// request's handler passes to the Store. Each execution starts it afresh.
	effects executionEffects
	// write is the command frames one execution of the request produced, for
	// the sequencer to record before it releases the request's locks (see
	// Executor.record). Each execution starts it from zero.
	write record.Write
	// client, origin and inline are the request's Call (see server.Call):
	// the Client state of the connection it came from, where it came from, and
	// whether it runs inline on the Event loop. They sit beside inTransaction
	// so that the flags share one word.
	client *server.ClientState
	// inTransaction marks a command EXEC runs from its queue. EXEC holds the
	// sequencer exclusively while it does, so such a command must not wait for
	// anything another request would have to provide.
	inTransaction  bool
	origin         record.Origin
	inline         bool
	patchCondition storage.StringCondition
}

// Handler executes a command against the current server state.
type Handler func(context.Context, *Request) (protocol.Value, error)

// DetailedHandler executes a command that may emit multiple RESP frames.
type DetailedHandler func(context.Context, *Request) (server.ExecuteResult, error)

type commandValidator func(*Request) error

type commandSpec struct {
	handler            Handler
	detailed           DetailedHandler
	validate           commandValidator
	transactionControl bool
	propagates         bool
	durable            bool
	// keys says which arguments are the keys the command writes, so that writes
	// to different keys are not ordered against each other. Left unset, the
	// command is ordered against every write.
	keys keyShape
	// shrinks marks a Shrinking write: DEL, the pops, HDEL and SREM, the
	// operations storage runs with growth class shrinks (storage/shard.go);
	// change the two together. Every other durable write is a Growing write,
	// whose Evictions under maxmemory may remove keys outside its own stripes,
	// so it is then ordered against every write (see writeShapeOf).
	shrinks bool
	// noTransaction refuses the command inside MULTI, when it is queued, and
	// marks the transaction dirty so that EXEC aborts, as Redis does with its
	// NO_MULTI commands.
	noTransaction bool
	// rewriteFrame optionally replaces the verbatim command frame used for
	// replication and AOF durability with a deterministic equivalent. It returns
	// (frame, true) to substitute the frame, or (_, false) to keep the verbatim
	// form. Used by SET to rewrite relative EX/PX expirations to an absolute
	// PXAT so replicas and AOF reloads do not re-anchor the TTL to their own
	// clock.
	rewriteFrame func(*Request) (protocol.Array, bool)
}

type executionEffects struct {
	// watches is the registry of the WATCHes a keyspace change invalidates.
	watches *server.WatchRegistry
	// removed is the keys the execution removed without being asked to: the
	// ones its sweep found expired and the ones it evicted to make room. Their
	// DEL is recorded after the command's own frame (Request.recordRemovals).
	removed []string
	// setExpiryMillis is the absolute Unix-millis deadline the SET handler
	// computed and stored for this request, carried here so the PXAT rewrite
	// frame reuses that exact value instead of re-deriving it from a later
	// clock. Zero means no expiry (keep the verbatim frame).
	setExpiryMillis int64
	stringResult    storage.StringResult
	// streamID is the ID the XADD handler stored the entry under, so the logged
	// frame can carry it in place of an auto-ID request ("*"). Empty when the
	// command did not add a stream entry.
	streamID string
}

// KeyChanged makes a request's effects the storage.Changes of its writes: the
// Store calls it, with no shard lock held, for every key the execution changed.
// Whatever the cause, the change invalidates WATCH on the key, while the
// request still holds its ordering, so an EXEC that follows sees it. A key the
// execution removed on its own is also kept for the DEL that tells the
// append-only file and the Replicas.
func (x *executionEffects) KeyChanged(key string, cause storage.Cause) {
	x.watches.Touch(key)
	if cause != storage.Written {
		x.removed = append(x.removed, key)
	}
}

// recordRemovals adds the DEL of the keys the execution removed on its own
// after the command frames the request's write holds so far.
func (r *Request) recordRemovals() {
	if len(r.effects.removed) == 0 {
		return
	}
	r.write.AddDeletes(r.effects.removed, record.ToBoth)
	r.effects.removed = nil
}

// Executor routes protocol frames to concrete command handlers.
type Executor struct {
	store               *storage.Store
	logger              *slog.Logger
	watchRegistry       *server.WatchRegistry
	pubSubRegistry      *server.PubSubRegistry
	requirePass         string
	commands            map[string]commandSpec
	master              *replication.Master
	slowlogRegistry     *server.SlowlogRegistry
	slowlogThreshold    time.Duration
	serverStatsProvider func() server.Stats
	aofRewrite          func(context.Context) error
	recorder            *record.Recorder
	seq                 *sequencer
}

// New builds the command executor from the server's Services. Every
// collaborator is required: a Services with a nil pointer or function field is
// refused with an error that names it. RequirePass only verifies AUTH; it does
// not decide who may run commands, the Client state does (see validateAuth).
func New(services server.Services) (*Executor, error) {
	if err := checkServices(services); err != nil {
		return nil, err
	}

	executor := &Executor{
		store:               services.Store,
		logger:              services.Logger,
		watchRegistry:       services.Watches,
		pubSubRegistry:      services.PubSub,
		requirePass:         services.RequirePass,
		master:              services.Master,
		slowlogRegistry:     services.Slowlog,
		slowlogThreshold:    services.SlowlogThreshold,
		serverStatsProvider: services.Stats,
		aofRewrite:          services.RewriteAOF,
		recorder:            services.Recorder,
		seq:                 newSequencer(),
	}
	// Writes are ordered only while something records them (see sequencer).
	executor.seq.needsOrder = executor.recorder.Records
	executor.commands = executor.commandSpecs()
	return executor, nil
}

// checkServices refuses a Services with a collaborator missing. It looks at
// every field that can be nil, so a field added to Services is checked too.
func checkServices(services server.Services) error {
	value := reflect.ValueOf(services)
	for i := 0; i < value.NumField(); i++ {
		switch field := value.Field(i); field.Kind() {
		case reflect.Pointer, reflect.Func, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan:
			if field.IsNil() {
				return fmt.Errorf("command: missing Services.%s", value.Type().Field(i).Name)
			}
		}
	}
	return nil
}

// decodeCall decodes a RESP frame into a request that carries its Call.
func decodeCall(call server.Call, value protocol.Value) (*Request, error) {
	request, err := DecodeRequest(value)
	if err != nil {
		return nil, err
	}
	request.client = call.Client
	request.origin = call.Origin
	request.inline = call.Inline
	// Only the log and upstream can carry conditional patches. Normalize
	// before sequencing so they use the ordinary command's keys and validator.
	if call.Origin == record.OriginReplay || call.Origin == record.OriginMaster {
		switch request.Name {
		case "SETBIT.IFTTL", "PFADD.IFTTL":
			request.Name = strings.TrimSuffix(request.Name, ".IFTTL")
			request.patchCondition = storage.IfExpiring
		}
	}
	return request, nil
}

var (
	// errNoOrigin refuses a request whose Call does not say where it came from.
	errNoOrigin = errors.New("command: request without an origin")
	// errNoClientState refuses a client request that reached the executor
	// without the Client state the server gives every connection.
	errNoClientState = errors.New("command: client request without a client state")
	// errClientStateWithoutClientOrigin refuses a request from the Master's
	// stream or AOF replay that carries a Client state: only a client has one,
	// and it must not lend its connection to an Origin that needs no AUTH.
	errClientStateWithoutClientOrigin = errors.New("command: a request that is not a client's carries a client state")
	// errServerOrigin refuses a request that claims the server's own Origin,
	// which is for writes the server makes outside any request.
	errServerOrigin = errors.New("command: a request with the server's own origin")
)

// validateCall refuses a request whose Call is not one the server makes: an
// Origin other than the server's own is required, a client request carries its
// Client state, and nothing else does.
func validateCall(request *Request) error {
	switch request.origin {
	case record.OriginClient:
		if request.client == nil {
			return errNoClientState
		}
	case record.OriginMaster, record.OriginReplay:
		if request.client != nil {
			return errClientStateWithoutClientOrigin
		}
	case record.OriginServer:
		return errServerOrigin
	default:
		return errNoOrigin
	}
	return nil
}

// admit refuses a request whose Call the server does not make (validateCall)
// or that must authenticate first (validateAuth). Handle admits a request
// before it takes any sequencer lock, so a request refused here neither waits
// for another request nor holds one up: a client that has not authenticated
// cannot, for instance, take gate exclusively by sending EXEC.
func (e *Executor) admit(request *Request) error {
	if err := validateCall(request); err != nil {
		return err
	}
	return e.validateAuth(request)
}

// executeRequestDetailed runs a request that has been admitted: one Handle
// admitted, or a command queued by the client of an EXEC that Handle admitted,
// which runs with the EXEC's Call.
//
// Whether the command succeeds or fails, the request's write ends with the DEL
// of the keys the execution removed on its own: a write refused for memory has
// already swept the expired keys out of the keyspace.
func (e *Executor) executeRequestDetailed(ctx context.Context, request *Request, allowQueue bool) (server.ExecuteResult, error) {
	request.effects = executionEffects{watches: e.watchRegistry}
	request.write = record.Write{Origin: request.origin}
	defer request.recordRemovals()

	if err := e.validateSubscriptionContext(request); err != nil {
		return server.ExecuteResult{}, err
	}

	if allowQueue {
		if queued, response, err := e.maybeQueueRequest(request); queued || err != nil {
			if response == nil {
				return server.ExecuteResult{}, err
			}
			return server.SingleResponse(response), err
		}
	}

	spec, ok := e.command(request.Name)
	if !ok {
		return server.ExecuteResult{}, ErrUnknownCommand(request.Name)
	}
	if spec.validate != nil {
		if err := spec.validate(request); err != nil {
			return server.ExecuteResult{}, err
		}
	}

	// Ordinary writes hold their stripes here. EXEC checks the whole queue
	// before running it, and BLPOP checks each attempt under its own stripe.
	if spec.durable && !request.inTransaction && request.origin == record.OriginClient && e.recorder.RepairPending() {
		return server.ExecuteResult{}, ErrPersistenceFailureError()
	}

	startedAt := time.Now()
	if spec.detailed != nil {
		result, err := spec.detailed(ctx, request)
		if err != nil {
			return server.ExecuteResult{}, err
		}
		e.recordSlowCommand(request, startedAt, time.Since(startedAt))
		return result, nil
	}
	if spec.handler == nil {
		return server.ExecuteResult{}, fmt.Errorf("command: %s does not support single-response execution", request.Name)
	}

	response, err := spec.handler(ctx, request)
	if err != nil {
		return server.ExecuteResult{}, err
	}
	e.recordSlowCommand(request, startedAt, time.Since(startedAt))

	if to := spec.destinations(); to != 0 {
		request.write.Add(commandFrame(request, spec), to)
	}
	return server.SingleResponse(response), nil
}

func (e *Executor) validateQueueableRequest(request *Request) error {
	spec, ok := e.command(request.Name)
	if !ok {
		return ErrUnknownCommand(request.Name)
	}
	// Refused before its arguments are checked: Redis checks only the arity of
	// a NO_MULTI command inside MULTI, so PSYNC with arguments its validator
	// rejects is still refused for being inside a transaction.
	if spec.noTransaction {
		return ErrNotAllowedInTransactionError()
	}
	if spec.validate != nil {
		return spec.validate(request)
	}

	return nil
}

func (e *Executor) maybeQueueRequest(request *Request) (bool, protocol.Value, error) {
	state := request.client
	if state == nil || !state.InTransactionActive() || e.isTransactionControlCommand(request.Name) {
		return false, nil, nil
	}
	if err := e.validateQueueableRequest(request); err != nil {
		state.MarkTransactionDirty()
		return false, nil, err
	}

	if !state.EnqueueCommand(request.Name, request.Args) {
		return false, nil, newRESPWrappedError("ERR", ErrTransactionLimit)
	}
	return true, protocol.SimpleString{Value: "QUEUED"}, nil
}

func responseErrorValue(err error) protocol.ErrorValue {
	prefix := "ERR"

	var typed RESPError
	if errors.As(err, &typed) {
		prefix = typed.RESPErrorPrefix()
	}

	return protocol.ErrorValue{Message: prefix + " " + err.Error()}
}

// destinations returns where the command's frame goes: the AOF for a durable
// command, the replicas for a propagating one. The Recorder applies the
// request's Origin.
func (spec commandSpec) destinations() record.Dest {
	var to record.Dest
	if spec.durable {
		to |= record.ToAOF
	}
	if spec.propagates {
		to |= record.ToReplicas
	}
	return to
}

// commandFrame returns the command frame that recreates request's write: the
// request itself, or the deterministic equivalent spec.rewriteFrame gives.
func commandFrame(request *Request, spec commandSpec) protocol.Array {
	if spec.rewriteFrame != nil {
		if rewritten, ok := spec.rewriteFrame(request); ok {
			return rewritten
		}
	}
	return propagationFrame(request)
}

func propagationFrame(request *Request) protocol.Array {
	elements := make([]protocol.Value, 0, len(request.Args)+1)
	elements = append(elements, protocol.TextBulkString{Value: request.Name})
	for _, arg := range request.Args {
		elements = append(elements, protocol.BulkString{Data: arg})
	}

	return protocol.Array{Elements: elements}
}

// rewriteSetFrame rewrites a SET carrying a relative EX/PX expiration into
// `SET key value PXAT <absolute-ms>` so replicas and AOF replay anchor the
// expiry to the master's clock at execution time rather than re-evaluating the
// relative window against their own, later, clock. The absolute deadline is the
// one the handler already computed and stored (carried on the request's
// effects), so the propagated frame matches the master's stored expiry exactly.
// SET without an expiration keeps its verbatim frame.
func rewriteSetFrame(request *Request) (protocol.Array, bool) {
	effects := &request.effects
	if effects.setExpiryMillis <= 0 {
		return protocol.Array{}, false
	}

	return expiringSet(request.Args[0], request.Args[1], effects.setExpiryMillis), true
}

// Replaying a bare INCR after the inherited deadline would create a new,
// persistent counter at 1. Capture the live result for both destinations.
func rewriteIncrFrame(request *Request) (protocol.Array, bool) {
	result := request.effects.stringResult
	if result.ExpiresAt <= 0 {
		return protocol.Array{}, false
	}
	return expiringSet(request.Args[0], strconv.AppendInt(nil, result.Value, 10), result.ExpiresAt), true
}

// A delayed patch must not create a persistent string after its base expires.
// The existing SET or snapshot already carries the deadline. Keep the patch
// conditional even if a replica skipped it and is recording it in its own AOF.
// Only the name grows, so a maximal PFADD still fits the RESP array limit.
func rewriteStringPatch(request *Request) (protocol.Array, bool) {
	if request.patchCondition != storage.IfExpiring && request.effects.stringResult.ExpiresAt == 0 {
		return protocol.Array{}, false
	}
	return propagationFrame(&Request{Name: request.Name + ".IFTTL", Args: request.Args}), true
}

func expiringSet(key, value []byte, deadline int64) protocol.Array {
	return protocol.Array{Elements: []protocol.Value{
		protocol.TextBulkString{Value: "SET"},
		protocol.BulkString{Data: key},
		protocol.BulkString{Data: value},
		protocol.TextBulkString{Value: "PXAT"},
		protocol.BulkString{Data: strconv.AppendInt(nil, deadline, 10)},
	}}
}

// rewriteXAddFrame replaces the ID argument of an XADD that asked for an
// auto-generated ID with the one the handler stored. Replaying the verbatim
// frame would generate a new ID from the clock at replay time, so entries came
// back from the AOF under different IDs than the ones clients had been given.
// An XADD with an explicit ID keeps its verbatim frame.
func rewriteXAddFrame(request *Request) (protocol.Array, bool) {
	effects := &request.effects
	if effects.streamID == "" || effects.streamID == string(request.Args[1]) {
		return protocol.Array{}, false
	}

	frame := propagationFrame(request)
	frame.Elements[2] = protocol.TextBulkString{Value: effects.streamID}
	return frame, true
}

// DecodeRequest converts a RESP array into a command request.
func DecodeRequest(value protocol.Value) (*Request, error) {
	array, ok := value.(protocol.Array)
	if !ok || array.Null {
		return nil, ErrProtocol("expected non-null RESP array")
	}
	if len(array.Elements) == 0 {
		return nil, ErrProtocol("expected array with at least one element")
	}

	name, err := protocol.Bytes(array.Elements[0])
	if err != nil {
		return nil, ErrProtocol(err.Error())
	}

	args := make([][]byte, len(array.Elements)-1)
	for i, element := range array.Elements[1:] {
		arg, err := protocol.Bytes(element)
		if err != nil {
			return nil, ErrProtocol(err.Error())
		}
		args[i] = arg
	}

	return &Request{
		Name: strings.ToUpper(string(name)),
		Args: args,
	}, nil
}

func (e *Executor) command(name string) (commandSpec, bool) {
	spec, ok := e.commands[name]
	return spec, ok
}

func (e *Executor) isTransactionControlCommand(name string) bool {
	spec, ok := e.command(name)
	return ok && spec.transactionControl
}

func (e *Executor) commandSpecs() map[string]commandSpec {
	return map[string]commandSpec{
		"SUBSCRIBE": {
			detailed:           e.handleSubscribe,
			validate:           validateSubscribeRequest,
			transactionControl: true,
		},
		"UNSUBSCRIBE": {
			detailed:           e.handleUnsubscribe,
			validate:           validateUnsubscribeRequest,
			transactionControl: true,
		},
		"WATCH": {
			handler:            e.handleWatch,
			validate:           validateWatchRequest,
			transactionControl: true,
		},
		"MULTI": {
			handler:            e.handleMulti,
			validate:           exactArgsValidator("MULTI", 0),
			transactionControl: true,
		},
		"EXEC": {
			detailed:           e.handleExec,
			validate:           exactArgsValidator("EXEC", 0),
			transactionControl: true,
		},
		"DISCARD": {
			handler:            e.handleDiscard,
			validate:           exactArgsValidator("DISCARD", 0),
			transactionControl: true,
		},
		"PING": {
			handler:  e.handlePing,
			validate: maxArgsValidator("PING", 1),
		},
		"AUTH": {
			handler:  e.handleAuth,
			validate: exactArgsValidator("AUTH", 1),
		},
		"ECHO": {
			handler:  e.handleEcho,
			validate: exactArgsValidator("ECHO", 1),
		},
		"SET": {
			handler:      e.handleSet,
			validate:     validateSetRequest,
			propagates:   true,
			durable:      true,
			rewriteFrame: rewriteSetFrame,
			keys:         keysFirstArg,
		},
		"GET": {
			handler:  e.handleGet,
			validate: exactArgsValidator("GET", 1),
		},
		"SETBIT": {
			handler:      e.handleSetBit,
			rewriteFrame: rewriteStringPatch,
			validate:     validateSetBitRequest,
			propagates:   true,
			durable:      true,
			keys:         keysFirstArg,
		},
		"GETBIT": {
			handler:  e.handleGetBit,
			validate: validateGetBitRequest,
		},
		"BITCOUNT": {
			handler:  e.handleBitCount,
			validate: validateBitCountRequest,
		},
		"PFADD": {
			handler:      e.handlePFAdd,
			rewriteFrame: rewriteStringPatch,
			validate:     minArgsValidator("PFADD", 1),
			propagates:   true,
			durable:      true,
			keys:         keysFirstArg,
		},
		"PFCOUNT": {
			handler:  e.handlePFCount,
			validate: minArgsValidator("PFCOUNT", 1),
		},
		"DEL": {
			handler:    e.handleDel,
			validate:   minArgsValidator("DEL", 1),
			propagates: true,
			durable:    true,
			keys:       keysEveryArg,
			shrinks:    true,
		},
		"INCR": {
			handler:      e.handleIncr,
			rewriteFrame: rewriteIncrFrame,
			validate:     exactArgsValidator("INCR", 1),
			propagates:   true,
			durable:      true,
			keys:         keysFirstArg,
		},
		"LPUSH": {
			handler:    e.handleLPush,
			validate:   minArgsValidator("LPUSH", 2),
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"RPUSH": {
			handler:    e.handleRPush,
			validate:   minArgsValidator("RPUSH", 2),
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"LRANGE": {
			handler:  e.handleLRange,
			validate: validateLRangeRequest,
		},
		"LPOP": {
			handler:    e.handleLPop,
			validate:   validateLPopRequest,
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
			shrinks:    true,
		},
		"RPOP": {
			handler:    e.handleRPop,
			validate:   validateRPopRequest,
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
			shrinks:    true,
		},
		"BLPOP": {
			detailed: e.handleBLPop,
			validate: exactArgsValidator("BLPOP", 1),
			// Ordered by its handler as a write of its key, which a pop never
			// grows.
			shrinks: true,
		},
		"ZADD": {
			handler:    e.handleZAdd,
			validate:   validateZAddRequest,
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"ZRANGE": {
			handler:  e.handleZRange,
			validate: validateZRangeRequest,
		},
		"GEOADD": {
			handler:    e.handleGeoAdd,
			validate:   validateGeoAddRequest,
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"GEODIST": {
			handler:  e.handleGeoDist,
			validate: validateGeoDistRequest,
		},
		"GEORADIUS": {
			handler:  e.handleGeoRadius,
			validate: validateGeoRadiusRequest,
		},
		"XADD": {
			handler:      e.handleXAdd,
			validate:     validateXAddRequest,
			durable:      true,
			rewriteFrame: rewriteXAddFrame,
			keys:         keysFirstArg,
		},
		"XREAD": {
			handler:  e.handleXRead,
			validate: validateXReadRequest,
		},
		"HSET": {
			handler:    e.handleHSet,
			validate:   validateHSetRequest,
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"HGET": {
			handler:  e.handleHGet,
			validate: exactArgsValidator("HGET", 2),
		},
		"HDEL": {
			handler:    e.handleHDel,
			validate:   minArgsValidator("HDEL", 2),
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
			shrinks:    true,
		},
		"HGETALL": {
			handler:  e.handleHGetAll,
			validate: exactArgsValidator("HGETALL", 1),
		},
		"SADD": {
			handler:    e.handleSAdd,
			validate:   minArgsValidator("SADD", 2),
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
		},
		"SISMEMBER": {
			handler:  e.handleSIsMember,
			validate: exactArgsValidator("SISMEMBER", 2),
		},
		"SREM": {
			handler:    e.handleSRem,
			validate:   minArgsValidator("SREM", 2),
			propagates: true,
			durable:    true,
			keys:       keysFirstArg,
			shrinks:    true,
		},
		"SMEMBERS": {
			handler:  e.handleSMembers,
			validate: exactArgsValidator("SMEMBERS", 1),
		},
		"PUBLISH": {
			handler:    e.handlePublish,
			validate:   validatePublishRequest,
			propagates: true,
			keys:       keysFirstArg,
		},
		"REPLCONF": {
			detailed: e.handleReplConf,
			validate: validateReplConfRequest,
		},
		"PSYNC": {
			detailed: e.handlePSync,
			validate: validatePSyncRequest,
			// As in Redis, which marks PSYNC NO_MULTI. EXEC returns one
			// reply per queued command, and PSYNC answers with two frames
			// and turns the connection into a replica. PSYNC's attach cut
			// would also wait forever for the gate EXEC holds.
			noTransaction: true,
		},
		"WAIT": {
			detailed: e.handleWait,
			validate: validateWaitRequest,
		},
		"BGREWRITEAOF": {
			handler:  e.handleBGRewriteAOF,
			validate: exactArgsValidator("BGREWRITEAOF", 0),
		},
		"INFO": {
			handler:  e.handleInfo,
			validate: validateInfoRequest,
		},
		"SLOWLOG": {
			handler:  e.handleSlowlog,
			validate: validateSlowlogRequest,
		},
		"MONITOR": {
			detailed:           e.handleMonitor,
			validate:           exactArgsValidator("MONITOR", 0),
			transactionControl: true,
		},
	}
}

func (e *Executor) validateSubscriptionContext(request *Request) error {
	state := request.client
	if state == nil {
		return nil
	}

	if state.IsSubscribed() && !isAllowedSubscribedModeCommand(request.Name) {
		return ErrSubscribedModeOnlyError()
	}
	if state.IsMonitoring() && !isAllowedMonitoringModeCommand(request.Name) {
		return ErrMonitorModeOnlyError()
	}

	return nil
}

func (e *Executor) recordSlowCommand(request *Request, timestamp time.Time, duration time.Duration) {
	if request == nil || e.slowlogThreshold < 0 || duration < e.slowlogThreshold || !request.origin.RecordsSlowlog() {
		return
	}

	entry := server.SlowlogEntry{
		Timestamp: timestamp,
		Duration:  duration,
		Command:   requestTokens(request),
	}
	if request.client != nil {
		entry.ClientAddr = request.client.RemoteAddress()
	}
	e.slowlogRegistry.Record(entry)
}

// validateAuth is the auth gate, for a request validateCall has accepted. Only
// a client request needs AUTH, and whether it has authenticated is decided by
// its Client state alone, which the server creates unauthenticated whenever a
// password is required. The executor's own copy of the password only verifies
// AUTH, so a password that never reached the executor leaves every command but
// AUTH and PING refused rather than open. The Master's replication stream and
// AOF replay come from no client and need no AUTH; a Call from either that
// carries a Client state has already been refused.
func (e *Executor) validateAuth(request *Request) error {
	if !request.origin.NeedsAuth() {
		return nil
	}
	if request.client.IsAuthenticated() || isAllowedUnauthenticatedCommand(request.Name) {
		return nil
	}

	return ErrNoAuthError()
}

func isAllowedUnauthenticatedCommand(name string) bool {
	switch name {
	case "AUTH", "PING":
		return true
	default:
		return false
	}
}

func isAllowedSubscribedModeCommand(name string) bool {
	switch name {
	case "PING", "SUBSCRIBE", "UNSUBSCRIBE":
		return true
	default:
		return false
	}
}

func isAllowedMonitoringModeCommand(name string) bool {
	return name == "PING"
}

func exactArgsValidator(name string, count int) commandValidator {
	return func(request *Request) error {
		if len(request.Args) != count {
			return wrongNumberOfArgumentsError(name)
		}
		return nil
	}
}

func maxArgsValidator(name string, maxArgs int) commandValidator {
	return func(request *Request) error {
		if len(request.Args) > maxArgs {
			return wrongNumberOfArgumentsError(name)
		}
		return nil
	}
}

func minArgsValidator(name string, minArgs int) commandValidator {
	return func(request *Request) error {
		if len(request.Args) < minArgs {
			return wrongNumberOfArgumentsError(name)
		}
		return nil
	}
}

func validateWatchRequest(request *Request) error {
	if len(request.Args) == 0 {
		return wrongNumberOfArgumentsError("WATCH")
	}
	return nil
}

func validateSubscribeRequest(request *Request) error {
	if len(request.Args) == 0 {
		return wrongNumberOfArgumentsError("SUBSCRIBE")
	}

	return validateNonEmptyPubSubChannels(request.Args...)
}

func validateUnsubscribeRequest(request *Request) error {
	if len(request.Args) == 0 {
		return nil
	}

	return validateNonEmptyPubSubChannels(request.Args...)
}

func validatePublishRequest(request *Request) error {
	if len(request.Args) != 2 {
		return wrongNumberOfArgumentsError("PUBLISH")
	}

	return validateNonEmptyPubSubChannels(request.Args[0])
}

func validateNonEmptyPubSubChannels(channels ...[]byte) error {
	for _, channel := range channels {
		if len(channel) == 0 {
			return ErrSyntaxError()
		}
	}

	return nil
}

func validateSetRequest(request *Request) error {
	if len(request.Args) < 2 {
		return wrongNumberOfArgumentsError("SET")
	}
	if _, err := parseSetExpiry(request.Args[2:]); err != nil {
		switch {
		case errors.Is(err, storage.ErrSyntax):
			return ErrSyntaxError()
		case errors.Is(err, storage.ErrInvalidExpireTime):
			return ErrInvalidExpireTimeError()
		default:
			return err
		}
	}
	return nil
}

func validateSetBitRequest(request *Request) error {
	if len(request.Args) != 3 {
		return wrongNumberOfArgumentsError("SETBIT")
	}
	if _, err := parseBitmapOffsetArgument(request.Args[1]); err != nil {
		return err
	}
	if _, err := parseBitValueArgument(request.Args[2]); err != nil {
		return err
	}
	return nil
}

func validateGetBitRequest(request *Request) error {
	if len(request.Args) != 2 {
		return wrongNumberOfArgumentsError("GETBIT")
	}
	if _, err := parseBitmapOffsetArgument(request.Args[1]); err != nil {
		return err
	}
	return nil
}

func validateBitCountRequest(request *Request) error {
	if len(request.Args) != 1 && len(request.Args) != 3 {
		return wrongNumberOfArgumentsError("BITCOUNT")
	}
	if len(request.Args) == 3 {
		if _, err := parseIntegerArgument(request.Args[1]); err != nil {
			return err
		}
		if _, err := parseIntegerArgument(request.Args[2]); err != nil {
			return err
		}
	}
	return nil
}

func validateLRangeRequest(request *Request) error {
	if len(request.Args) != 3 {
		return wrongNumberOfArgumentsError("LRANGE")
	}
	if _, err := parseIntegerArgument(request.Args[1]); err != nil {
		return err
	}
	if _, err := parseIntegerArgument(request.Args[2]); err != nil {
		return err
	}
	return nil
}

func validateZAddRequest(request *Request) error {
	if len(request.Args) < 3 || len(request.Args)%2 == 0 {
		return wrongNumberOfArgumentsError("ZADD")
	}
	for i := 1; i < len(request.Args); i += 2 {
		if _, err := parseFloatArgument(request.Args[i]); err != nil {
			return err
		}
	}
	return nil
}

func validateZRangeRequest(request *Request) error {
	if len(request.Args) != 3 && len(request.Args) != 4 {
		return wrongNumberOfArgumentsError("ZRANGE")
	}
	if len(request.Args) == 4 && !strings.EqualFold(string(request.Args[3]), "WITHSCORES") {
		return ErrSyntaxError()
	}
	if _, err := parseIntegerArgument(request.Args[1]); err != nil {
		return err
	}
	if _, err := parseIntegerArgument(request.Args[2]); err != nil {
		return err
	}
	return nil
}

func validateGeoAddRequest(request *Request) error {
	if len(request.Args) < 4 || (len(request.Args)-1)%3 != 0 {
		return wrongNumberOfArgumentsError("GEOADD")
	}
	for i := 1; i < len(request.Args); i += 3 {
		if _, _, err := parseGeoCoordinates(request.Args[i], request.Args[i+1]); err != nil {
			return err
		}
	}
	return nil
}

func validateGeoDistRequest(request *Request) error {
	if len(request.Args) != 3 && len(request.Args) != 4 {
		return wrongNumberOfArgumentsError("GEODIST")
	}
	if len(request.Args) == 4 {
		if _, err := parseGeoUnitArgument(request.Args[3]); err != nil {
			return err
		}
	}
	return nil
}

func validateGeoRadiusRequest(request *Request) error {
	if len(request.Args) < 5 {
		return wrongNumberOfArgumentsError("GEORADIUS")
	}
	if len(request.Args) > 5 {
		return ErrSyntaxError()
	}
	if _, _, err := parseGeoCoordinates(request.Args[1], request.Args[2]); err != nil {
		return err
	}
	if _, err := parseGeoRadiusArgument(request.Args[3]); err != nil {
		return err
	}
	if _, err := parseGeoUnitArgument(request.Args[4]); err != nil {
		return err
	}
	return nil
}

func validateXAddRequest(request *Request) error {
	if len(request.Args) < 4 || len(request.Args)%2 != 0 {
		return wrongNumberOfArgumentsError("XADD")
	}
	if err := storage.ValidateXAddID(string(request.Args[1])); err != nil {
		if errors.Is(err, storage.ErrInvalidStreamID) {
			return ErrInvalidStreamIDError()
		}
		return err
	}
	return nil
}

func validateXReadRequest(request *Request) error {
	if len(request.Args) == 0 {
		return wrongNumberOfArgumentsError("XREAD")
	}
	if !strings.EqualFold(string(request.Args[0]), "STREAMS") {
		return ErrSyntaxError()
	}
	if len(request.Args) != 3 {
		return ErrSyntaxError()
	}
	if err := storage.ValidateXReadID(string(request.Args[2])); err != nil {
		if errors.Is(err, storage.ErrInvalidStreamID) {
			return ErrInvalidStreamIDError()
		}
		return err
	}
	return nil
}

func validateReplConfRequest(request *Request) error {
	if len(request.Args) != 2 {
		return wrongNumberOfArgumentsError("REPLCONF")
	}

	subcommand := strings.ToUpper(string(request.Args[0]))
	switch subcommand {
	case "LISTENING-PORT":
		if _, err := parseReplicationPortArgument(request.Args[1]); err != nil {
			return ErrSyntaxError()
		}
	case "GETACK":
		if string(request.Args[1]) != "*" {
			return ErrSyntaxError()
		}
	case "ACK":
		value, err := parseIntegerArgument(request.Args[1])
		if err != nil || value < 0 {
			return ErrSyntaxError()
		}
	default:
		return ErrSyntaxError()
	}

	return nil
}

// validatePSyncRequest checks only the arity. The handler checks the arguments,
// after it has ignored a PSYNC from a connection that is already a replica,
// whatever that PSYNC asks for.
func validatePSyncRequest(request *Request) error {
	if len(request.Args) != 2 {
		return wrongNumberOfArgumentsError("PSYNC")
	}
	return nil
}

func validateWaitRequest(request *Request) error {
	if len(request.Args) != 2 {
		return wrongNumberOfArgumentsError("WAIT")
	}
	for _, arg := range request.Args {
		value, err := parseIntegerArgument(arg)
		if err != nil {
			return err
		}
		if value < 0 {
			return ErrValueNotIntegerError()
		}
	}
	return nil
}

package command

import (
	"context"
	"errors"
	"time"

	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/record"
	"github.com/maltemindedal/stash/internal/server"
	"github.com/maltemindedal/stash/internal/storage"
)

func (e *Executor) handleLPush(ctx context.Context, request *Request) (protocol.Value, error) {
	if len(request.Args) < 2 {
		return nil, wrongNumberOfArgumentsError("LPUSH")
	}

	key := string(request.Args[0])
	length, err := e.store.LeftPush(&request.effects, key, request.Args[1:])
	if err != nil {
		return nil, storageCommandError(err)
	}

	return protocol.Integer{Value: length}, nil
}

func (e *Executor) handleRPush(ctx context.Context, request *Request) (protocol.Value, error) {
	if len(request.Args) < 2 {
		return nil, wrongNumberOfArgumentsError("RPUSH")
	}

	key := string(request.Args[0])
	length, err := e.store.RightPush(&request.effects, key, request.Args[1:])
	if err != nil {
		return nil, storageCommandError(err)
	}

	return protocol.Integer{Value: length}, nil
}

func (e *Executor) handleLRange(_ context.Context, request *Request) (protocol.Value, error) {
	start, stop, err := parseRangeBounds(request.Args[1:3])
	if err != nil {
		return nil, err
	}

	key := string(request.Args[0])
	values, err := e.store.ListRange(key, start, stop)
	if err != nil {
		if errors.Is(err, storage.ErrWrongType) {
			return nil, ErrWrongTypeError()
		}
		return nil, err
	}

	return listResponse(values), nil
}

func (e *Executor) handleBLPop(ctx context.Context, request *Request) (server.ExecuteResult, error) {
	if len(request.Args) != 1 {
		return server.ExecuteResult{}, wrongNumberOfArgumentsError("BLPOP")
	}

	key := string(request.Args[0])
	// Inside a transaction EXEC holds the sequencer exclusively, so nothing could
	// push and wake this command: it answers from what is there, as in Redis.
	inTransaction := request.inTransaction

	// While it waits, the command checks now and then that its client is still
	// there, and again when a push wakes it, before it pops. Otherwise it would
	// pop the element and send the reply to a connection nobody is reading; a
	// client that has gone passes its turn to the next waiting client instead.
	// Every way out unsubscribes the waiter, and UnsubscribeListPush hands on a
	// wake-up that arrived but was not received, so no turn is lost either way.
	clientCheck := time.NewTicker(blockedClientCheckInterval)
	defer clientCheck.Stop()
	woken := false
	for {
		waiter := e.store.SubscribeListPush(key)

		// The pop is a write: it is ordered with the others, and stays so until
		// it is recorded. Waiting is done with nothing held, or a transaction
		// could never start.
		release := e.beginWrite(keysFirstArg, request)

		// The push that woke this command can still hold the key's stripe: with an
		// AOF or a Replica, a pusher keeps it until its own frame is logged
		// (fsynced, under appendfsync always) and replicated, and the client can
		// leave while beginWrite waits for it. So the client is looked at here,
		// after that wait and just before the pop. The look never blocks, so it is
		// safe to make holding the stripe.
		if woken && request.client.Disconnected() {
			release()
			e.store.UnsubscribeListPush(key, waiter)
			e.store.PassListPushWake(key)
			return server.ExecuteResult{}, server.ErrClientDisconnected
		}

		if !inTransaction && request.origin == record.OriginClient && e.recorder.RepairPending() {
			release()
			e.store.UnsubscribeListPush(key, waiter)
			if woken {
				e.store.PassListPushWake(key)
			}
			return server.ExecuteResult{}, ErrPersistenceFailureError()
		}

		value, ok, err := e.store.LeftPop(&request.effects, key)
		if err != nil {
			release()
			e.store.UnsubscribeListPush(key, waiter)
			if errors.Is(err, storage.ErrWrongType) {
				return server.ExecuteResult{}, ErrWrongTypeError()
			}
			return server.ExecuteResult{}, err
		}
		if ok {
			e.store.UnsubscribeListPush(key, waiter)
			result := server.SingleResponse(protocol.Array{Elements: []protocol.Value{
				protocol.BulkString{Data: clone(request.Args[0])},
				protocol.BulkString{Data: value},
			}})
			// The pop is a write like LPOP: log and replicate it as one, or a
			// restart, or a replica, would still have the element. It is recorded
			// before its stripe is released; inside a transaction EXEC records it.
			request.write.Add(propagationFrame(&Request{Name: "LPOP", Args: [][]byte{clone(request.Args[0])}}), record.ToBoth)
			if inTransaction {
				return result, nil
			}
			result, err := e.record(request, result)
			release()
			return result, err
		}
		release()

		if inTransaction {
			e.store.UnsubscribeListPush(key, waiter)
			return server.SingleResponse(protocol.Array{Null: true}), nil
		}

		// On the event loop, blocking would deadlock the whole server: the
		// LPUSH that fires the waiter can only execute on the loop goroutine
		// this command is blocking.
		if request.inline {
			e.store.UnsubscribeListPush(key, waiter)
			return server.ExecuteResult{}, blockingNotSupportedError("BLPOP")
		}

		// Replies to the requests pipelined ahead of this one must not wait behind it.
		if err := request.client.Output().Flush(); err != nil {
			e.store.UnsubscribeListPush(key, waiter)
			return server.ExecuteResult{}, err
		}

		for waiting := true; waiting; {
			select {
			case <-waiter:
				woken = true
				waiting = false
			case <-clientCheck.C:
				if request.client.Disconnected() {
					e.store.UnsubscribeListPush(key, waiter)
					return server.ExecuteResult{}, server.ErrClientDisconnected
				}
			case <-ctx.Done():
				e.store.UnsubscribeListPush(key, waiter)
				return server.ExecuteResult{}, ctx.Err()
			}
		}
		e.store.UnsubscribeListPush(key, waiter)
	}
}

// blockedClientCheckInterval is how often a blocked BLPOP checks that its client
// is still connected.
const blockedClientCheckInterval = 100 * time.Millisecond

func (e *Executor) handleLPop(_ context.Context, request *Request) (protocol.Value, error) {
	return e.popList(request, "LPOP", true)
}

func (e *Executor) handleRPop(_ context.Context, request *Request) (protocol.Value, error) {
	return e.popList(request, "RPOP", false)
}

func (e *Executor) popList(request *Request, name string, left bool) (protocol.Value, error) {
	if len(request.Args) != 1 && len(request.Args) != 2 {
		return nil, wrongNumberOfArgumentsError(name)
	}

	key := string(request.Args[0])

	if len(request.Args) == 1 {
		var (
			value []byte
			ok    bool
			err   error
		)
		if left {
			value, ok, err = e.store.LeftPop(&request.effects, key)
		} else {
			value, ok, err = e.store.RightPop(&request.effects, key)
		}
		if err != nil {
			if errors.Is(err, storage.ErrWrongType) {
				return nil, ErrWrongTypeError()
			}
			return nil, err
		}
		if !ok {
			return protocol.BulkString{Null: true}, nil
		}

		return protocol.BulkString{Data: value}, nil
	}

	// Parsed straight into an int, which is what the store pops by, so nothing
	// narrows an int64 on the way (6db82b0).
	count, err := parseIntArgument(request.Args[1])
	if err != nil {
		return nil, err
	}
	if count < 0 {
		return nil, newRESPMessageError("ERR", "value is out of range, must be positive")
	}

	var (
		values [][]byte
		ok     bool
	)
	if left {
		values, ok, err = e.store.LeftPopN(&request.effects, key, count)
	} else {
		values, ok, err = e.store.RightPopN(&request.effects, key, count)
	}
	if err != nil {
		if errors.Is(err, storage.ErrWrongType) {
			return nil, ErrWrongTypeError()
		}
		if errors.Is(err, storage.ErrSyntax) {
			return nil, ErrSyntaxError()
		}
		return nil, err
	}
	if !ok {
		return protocol.Array{Null: true}, nil
	}

	return listResponse(values), nil
}

func validateLPopRequest(request *Request) error {
	return validatePopRequest(request, "LPOP")
}

func validateRPopRequest(request *Request) error {
	return validatePopRequest(request, "RPOP")
}

func validatePopRequest(request *Request, name string) error {
	if len(request.Args) != 1 && len(request.Args) != 2 {
		return wrongNumberOfArgumentsError(name)
	}
	if len(request.Args) == 2 {
		count, err := parseIntArgument(request.Args[1])
		if err != nil {
			return err
		}
		if count < 0 {
			return newRESPMessageError("ERR", "value is out of range, must be positive")
		}
	}
	return nil
}

// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Hooks holds the functions through which the caller follows the connections. T is its description of a connection.
type Hooks[T any] struct {
	// Accept describes a connection that the broker has accepted, and returns what its transport has to know.
	Accept func(opened *Admission) (T, link.Config)
	// OnConnect takes the description of a connection that has begun. It must not wait or call the supervisor.
	OnConnect func(info T)
	// OnDisconnect takes the reason why a connection has ended. It is nil when the application asked for the end. It
	// must not wait or call the supervisor.
	OnDisconnect func(reason error)
}

// Supervisor runs a client across its connections. Its methods can be called from any goroutine.
type Supervisor[T any] struct {
	// life ends when the client is closed. Its cause is a [link.ErrClosed], which also wraps the reason when the
	// client stopped on its own.
	life context.Context //nolint:containedctx // It stands for the client, not for a call.
	// finish ends life.
	finish context.CancelCauseFunc
	// stopped ends when the client is closed, nobody is busy with it and no call of EndSession is under way. It has
	// the cause of life.
	stopped context.Context //nolint:containedctx // It stands for the client, not for a call.
	// settle ends stopped.
	settle context.CancelCauseFunc
	// hooks holds the functions of the caller.
	hooks Hooks[T]
	// session holds what the client and the broker exchange. The opener uses it too.
	session *session.Session
	// opener opens the connections. Only the one that is busy can use its methods.
	opener *opener
	// line is the connection in use, or nil.
	line *line[T]
	// changed tells the calls that wait that a connection has begun or ended, or that nobody is busy.
	changed *sync.Cond
	// ending counts the calls of EndSession that are under way.
	ending int
	// mu guards line, ending and busy, and the end of life and stopped.
	mu sync.Mutex
	// busy reports that someone works on a connection. That is a call of Connect at first, then the goroutine that
	// runs the connections, and in the end a call of EndSession.
	busy bool
}

// line is a connection in use.
type line[T any] struct {
	// transport runs the connection.
	transport *link.Transport
	// info describes the connection.
	info T
}

// New returns the supervisor of a client that has not been connected yet.
//
// Parameters:
//   - config: what it takes to open connections.
//   - hooks: the functions of the caller.
//   - clientID: the client identifier, or empty while nobody has chosen one.
//
// Returns:
//   - *Supervisor[T]: the supervisor.
func New[T any](config Config, hooks Hooks[T], clientID string) *Supervisor[T] {
	life, finish := context.WithCancelCause(context.Background())
	stopped, settle := context.WithCancelCause(context.Background())
	supervisor := &Supervisor[T]{
		life: life, finish: finish, stopped: stopped, settle: settle, hooks: hooks, session: config.Session,
		opener: newOpener(config, clientID), line: nil, changed: nil, ending: 0, mu: sync.Mutex{}, busy: false,
	}

	supervisor.changed = sync.NewCond(&supervisor.mu)

	return supervisor
}

// Connect opens the first connection and keeps the client connected from then on. It tries again after an error that
// can go away on its own. After an error nothing keeps running, and Connect can be called again.
//
// When the client has lost its connection, the call waits for the next one. While there is a connection it has no
// effect and allocates nothing.
//
// Parameters:
//   - ctx: bounds the call. The connection outlives it.
//
// Returns:
//   - error: the reason why there is no connection, or nil.
func (s *Supervisor[T]) Connect(ctx context.Context) error {
	_, err := s.current()
	if err == nil {
		// A program can call Connect before each message, so this must not set up a wait.
		return nil
	}

	ctx, release := link.Within(ctx, s.life)
	defer release()

	first, err := s.claim(ctx)
	if err != nil || !first {
		return err
	}

	opened, err := s.opener.reach(ctx)
	if err != nil {
		s.rest()

		return err
	}

	go s.run(s.use(opened))

	return context.Cause(s.life) //nolint:contextcheck // It has a cause when the client was closed meanwhile.
}

// Connection returns the description of the open connection.
//
// Returns:
//   - T: the description. It is the zero value when there is no connection.
//   - bool: true when there is a connection.
func (s *Supervisor[T]) Connection() (T, bool) { //nolint:ireturn // T is the description.
	line, err := s.current()
	if err != nil {
		var none T

		return none, false
	}

	return line.info, true
}

// Err returns the reason why the client has stopped.
//
// Returns:
//   - error: a [link.ErrClosed] that wraps the reason. It is nil while the client runs and when the application
//     stopped it.
func (s *Supervisor[T]) Err() error {
	reason := context.Cause(s.life)
	if link.IsPlainClose(reason) {
		return nil
	}

	return reason
}

// Life returns the context that ends when the client is closed.
//
// Returns:
//   - [context.Context]: the context. Its cause is a [link.ErrClosed].
func (s *Supervisor[T]) Life() context.Context {
	return s.life
}

// Reauthenticate authenticates the client again on the open connection. The client needs an authenticator for that.
//
// Parameters:
//   - ctx: bounds the exchange.
//
// Returns:
//   - error: the reason why there is no connection or why the authentication failed, or nil. A failure also ends the
//     connection.
func (s *Supervisor[T]) Reauthenticate(ctx context.Context) error {
	line, err := s.current()
	if err != nil {
		return err
	}

	return line.transport.Reauthenticate(ctx) //nolint:wrapcheck // It is the reason for the end.
}

// Stopped returns the context that ends when the client is closed and nothing works on a connection or on the end of
// the session.
//
// Returns:
//   - [context.Context]: the context. Its cause is a [link.ErrClosed].
func (s *Supervisor[T]) Stopped() context.Context {
	return s.stopped
}

// await waits until a try succeeds.
//
// Parameters:
//   - ctx: bounds the wait.
//   - try: reports success. It runs with mu held, at first and then after each change.
//
// Returns:
//   - error: the cause of the end of the context, or nil.
func (s *Supervisor[T]) await(ctx context.Context, try func() bool) error {
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()

		s.changed.Broadcast()
	})
	defer stop()

	s.mu.Lock()
	defer s.mu.Unlock()

	for !try() {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		s.changed.Wait()
	}

	return nil
}

// claim waits until there is a connection, or until the caller has to open the first one.
//
// Parameters:
//   - ctx: bounds the wait. It also ends with the client.
//
// Returns:
//   - bool: true when the caller has to open it. The caller is then busy with the client until it rests.
//   - error: a [link.ErrClosed], the cause of the end of the context with the reason why there is no connection, or
//     nil.
func (s *Supervisor[T]) claim(ctx context.Context) (bool, error) {
	var first bool

	err := s.await(ctx, func() bool {
		if s.life.Err() != nil {
			return true
		}

		first = s.occupy()

		return first || s.isOpen()
	})

	switch {
	case first:
		return true, nil
	case s.life.Err() != nil:
		return false, context.Cause(s.life) //nolint:contextcheck // It has the reason why the client has stopped.
	case err != nil:
		return false, fmt.Errorf("waiting for a connection: %w", s.session.Lapse(ctx))
	default:
		return false, nil
	}
}

// conclude notes that the client has stopped, once it has. The caller holds mu.
func (s *Supervisor[T]) conclude() {
	if s.life.Err() != nil && !s.busy && s.ending == 0 {
		s.settle(context.Cause(s.life))
	}
}

// current returns the open connection.
//
// Returns:
//   - *line[T]: the connection.
//   - error: a [link.ErrClosed] or [link.ErrConnectionLost] when there is none, or nil.
func (s *Supervisor[T]) current() (*line[T], error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case s.life.Err() != nil:
		return nil, context.Cause(s.life)
	case s.isOpen():
		return s.line, nil
	case s.line == nil:
		return nil, link.ErrConnectionLost
	default:
		return nil, s.line.transport.Reason() //nolint:wrapcheck // It is the reason for the end.
	}
}

// isOpen reports whether there is an open connection. The caller holds mu.
//
// Returns:
//   - bool: true when there is one. It is false once the connection has begun to end.
func (s *Supervisor[T]) isOpen() bool {
	return s.line != nil && s.line.transport.IsOpen()
}

// lose notes the end of a connection.
//
// Parameters:
//   - reason: why it ended.
func (s *Supervisor[T]) lose(reason error) {
	if link.IsPlainClose(reason) {
		reason = nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.line = nil

	s.changed.Broadcast()
	s.hooks.OnDisconnect(reason)
}

// occupy makes the caller busy with the client, unless someone is already. The caller holds mu.
//
// Returns:
//   - bool: true when it does. The caller then has to rest in the end.
func (s *Supervisor[T]) occupy() bool {
	if s.busy {
		return false
	}

	s.busy = true

	return true
}

// rest notes that the one that was busy with the client is done.
func (s *Supervisor[T]) rest() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.busy = false

	s.changed.Broadcast()
	s.conclude()
}

// run keeps the client connected until it stops.
//
// Parameters:
//   - line: the first connection, which is in use already.
func (s *Supervisor[T]) run(line *line[T]) {
	defer s.rest()

	for {
		begin := time.Now()
		reason := line.transport.Run()

		s.lose(reason)

		opened, err := s.opener.reopen(s.life, reason, time.Since(begin))
		if err != nil {
			s.stop(fmt.Errorf("%w: %w", link.ErrClosed, err))

			break
		}

		line = s.use(opened)
	}

	// The application can have acknowledged messages since the last connection.
	s.opener.flush()
}

// use puts a connection to use. When the client was closed in the meantime, the connection ends in good order.
//
// Parameters:
//   - opened: the connection, which the broker has accepted.
//
// Returns:
//   - *line[T]: the connection. The caller has to run its transport.
func (s *Supervisor[T]) use(opened *Admission) *line[T] {
	info, config := s.hooks.Accept(opened)
	line := &line[T]{transport: link.NewTransport(opened.Handshake, s.session, config), info: info}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.line = line

	s.changed.Broadcast()
	s.hooks.OnConnect(info)

	if s.life.Err() != nil {
		line.transport.Leave(packet.NormalDisconnection, nil)
	}

	return line
}

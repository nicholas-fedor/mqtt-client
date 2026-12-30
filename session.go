// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// sharedSession is the session of a client. The calls of the application and the goroutines of the
// connection share it, and it outlives each connection.
type sharedSession struct {
	// session holds the state.
	session *session.Session
	// store keeps the state when the program ends, or is nil.
	store Store
	// outage is the reason why there is no connection, or nil when there is one.
	outage error
	// wake tells the writer of the connection that there is something to write.
	wake chan struct{}
	// queuing is the turn of the call that adds a message to the queue. The others wait in order.
	queuing order.Turn
	// room tells the call that has the turn that the queue has become shorter.
	room chan struct{}
	// mu guards session and outage.
	mu sync.Mutex
}

// errNotConnected is the reason why there is no connection before the first one.
var errNotConnected = errors.New("no connection yet")

// newSharedSession returns a session without any state.
//
// Parameters:
//   - config: the configuration of the client.
//   - report: takes an error that no call waits for. It must not wait.
//
// Returns:
//   - *sharedSession: the session.
func newSharedSession(config *Config, report func(failure error)) *sharedSession {
	hooks := session.Hooks{Refusal: newReasonError, Report: report}

	return &sharedSession{
		session: session.New(hooks, config.MaximumQueueSize, config.Store != nil), store: config.Store,
		outage: errNotConnected, wake: make(chan struct{}, 1), queuing: order.NewTurn(), room: make(chan struct{}, 1),
		mu: sync.Mutex{},
	}
}

// abandon ends the wait of a call for a message.
//
// Parameters:
//   - message: the message.
//   - reason: why the call ends.
//
// Returns:
//   - session.Outcome: what to tell the caller.
func (s *sharedSession) abandon(message *session.Message, reason error) session.Outcome {
	s.mu.Lock()
	defer s.release()
	defer notify(s.room)

	return s.session.Abandon(message, reason)
}

// abandonRequests ends the wait of a call for requests.
//
// Parameters:
//   - requests: the requests.
//
// Returns:
//   - []*session.Request: those whose outcome is known already. The caller has to report it.
func (s *sharedSession) abandonRequests(requests []*session.Request) []*session.Request {
	s.mu.Lock()
	defer s.release()

	var known []*session.Request

	for _, request := range requests {
		select {
		case <-request.Done():
			known = append(known, request)
		default:
			s.session.AbandonRequest(request)
		}
	}

	return known
}

// acknowledge notes that the application is done with a message of the broker.
//
// Parameters:
//   - received: the exchange of the message.
//   - code: the reason code for the broker.
//   - reason: the explanation for the broker, or empty.
//
// Returns:
//   - error: the reason why the version cannot carry the answer, or nil.
func (s *sharedSession) acknowledge(received *session.Delivery, code ReasonCode, reason string) error {
	s.mu.Lock()
	defer s.release()

	return s.session.Acknowledge(received, code, reason) //nolint:wrapcheck // The error names the packet.
}

// begin starts a connection.
//
// Parameters:
//   - terms: the terms of the connection.
func (s *sharedSession) begin(terms session.Terms) {
	s.mu.Lock()
	defer s.release()

	s.outage = nil
	s.session.Begin(terms)
}

// close ends every wait for good. The next batch then holds only acknowledgements.
//
// Parameters:
//   - reason: why the client has stopped.
func (s *sharedSession) close(reason error) {
	s.mu.Lock()
	defer s.release()

	s.session.Close(reason)
	notify(s.room)
}

// doubt notes that the broker can have replaced the session by a new one.
func (s *sharedSession) doubt() {
	s.mu.Lock()
	defer s.release()

	s.session.Doubt()
}

// end ends the connection.
//
// Parameters:
//   - reason: why it ended.
func (s *sharedSession) end(reason error) {
	s.mu.Lock()
	defer s.release()

	s.outage = reason
	s.session.End(reason)
}

// fail notes why there is no connection. It leaves the exchanges with the broker as they are, so a connection that is
// about to end can still confirm messages.
//
// Parameters:
//   - reason: the reason. A later one takes its place.
func (s *sharedSession) fail(reason error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.outage = reason
}

// handle acts on a packet of the broker other than a message.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (s *sharedSession) handle(received packet.Packet) error {
	s.mu.Lock()
	defer s.release()

	return s.session.Handle(received) //nolint:wrapcheck // The error names the packet.
}

// lapse returns why a call ends whose context has ended.
//
// Parameters:
//   - ctx: the context.
//
// Returns:
//   - error: the cause of the end of the context. Without a connection it also wraps the reason for that.
func (s *sharedSession) lapse(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.outage == nil {
		return context.Cause(ctx)
	}

	return fmt.Errorf("%w: %w", context.Cause(ctx), s.outage)
}

// next returns the packets to write next, after it has stored the changes behind them. Only one goroutine at
// a time can call it.
//
// Parameters:
//   - batch: the slice to append to.
//
// Returns:
//   - []byte: the extended slice, or batch after an error.
//   - error: the reason why the connection has to end, or nil.
func (s *sharedSession) next(batch []byte) ([]byte, error) {
	extended, changes, err := s.take(batch)
	if err != nil {
		return batch, err
	}

	// The session is free meanwhile, because a disk can be slow.
	err = s.save(changes)
	if err != nil {
		return batch, err
	}

	return extended, nil
}

// publish adds a message to the queue and waits for room in it.
//
// Parameters:
//   - ctx: bounds the wait.
//   - publish: the message. Nobody can change it from now on.
//
// Returns:
//   - *session.Message: the message in the queue.
//   - error: an [ErrClosed] or the cause of the end of the context, or nil.
func (s *sharedSession) publish(ctx context.Context, publish *packet.Publish) (*session.Message, error) {
	// The lifetime of the message starts with the call.
	now := time.Now()

	err := s.queuing.Take(ctx)
	if err != nil {
		return nil, fmt.Errorf("waiting for room in the queue: %w", s.lapse(ctx))
	}
	defer s.queuing.Pass()

	for {
		message, err := s.tryPublish(publish, now)
		if err == nil {
			return message, nil
		}

		if !errors.Is(err, session.ErrFull) {
			return nil, err
		}

		select {
		case <-s.room:
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for room in the queue: %w", s.lapse(ctx))
		}
	}
}

// receive notes a message of the broker.
//
// Parameters:
//   - publish: the message. It gets its topic when the broker sent only an alias.
//
// Returns:
//   - *session.Delivery: the exchange of the message, or nil when the application got the message before.
//   - error: the reason why the connection has to end, or nil.
func (s *sharedSession) receive(publish *packet.Publish) (*session.Delivery, error) {
	s.mu.Lock()
	defer s.release()

	return s.session.Receive(publish) //nolint:wrapcheck // The error names the packet.
}

// release unlocks the session after a change, and wakes the writer when there is something to write.
func (s *sharedSession) release() {
	if s.session.Ready() {
		notify(s.wake)
	}

	s.mu.Unlock()
}

// resumable reports whether the client has a session that the broker can resume.
//
// Returns:
//   - bool: true when it has.
func (s *sharedSession) resumable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.session.ClientID() != ""
}

// subscribe makes requests for subscriptions.
//
// Parameters:
//   - packets: the packets. The session replaces their packet identifiers.
//
// Returns:
//   - []*session.Request: the request of each packet.
func (s *sharedSession) subscribe(packets []*packet.Subscribe) []*session.Request {
	s.mu.Lock()
	defer s.release()

	requests := make([]*session.Request, 0, len(packets))
	for _, subscribe := range packets {
		requests = append(requests, s.session.Subscribe(subscribe))
	}

	return requests
}

// take takes the packets to write next and the changes behind them.
//
// Parameters:
//   - batch: the slice to append to.
//
// Returns:
//   - []byte: the extended slice.
//   - session.Changes: the changes, or nil.
//   - error: the reason why the connection has to end, or nil.
func (s *sharedSession) take(batch []byte) ([]byte, session.Changes, error) {
	s.mu.Lock()
	defer s.release()
	defer notify(s.room)

	return s.session.Next(batch, time.Now()) //nolint:wrapcheck // The error names the packet.
}

// tryPublish adds a message to the queue if there is room.
//
// Parameters:
//   - publish: the message.
//   - now: when the lifetime of the message starts.
//
// Returns:
//   - *session.Message: the message in the queue.
//   - error: a [session.ErrFull], an [ErrClosed] or nil.
func (s *sharedSession) tryPublish(publish *packet.Publish, now time.Time) (*session.Message, error) {
	s.mu.Lock()
	defer s.release()

	return s.session.Publish(publish, now) //nolint:wrapcheck // The error is that of the client.
}

// unsubscribe makes a request to end subscriptions.
//
// Parameters:
//   - unsubscribe: the packet. The session replaces its packet identifier.
//
// Returns:
//   - []*session.Request: the only request.
func (s *sharedSession) unsubscribe(unsubscribe *packet.Unsubscribe) []*session.Request {
	s.mu.Lock()
	defer s.release()

	return []*session.Request{s.session.Unsubscribe(unsubscribe)}
}

// wrote notes that the packets of the last batch are written.
func (s *sharedSession) wrote() {
	s.mu.Lock()
	defer s.release()

	s.session.Wrote()
}

// notify puts a signal into a channel with room for one. It never blocks, and a signal that nobody has taken
// yet stands for this one too.
//
// Parameters:
//   - signal: the channel.
func notify(signal chan<- struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

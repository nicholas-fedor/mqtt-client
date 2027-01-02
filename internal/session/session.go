// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Session is the session of a client. Any goroutine can call its methods, and it outlives each connection.
type Session struct {
	// state is what the client and the broker exchange.
	state *state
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
	// mu guards state and outage.
	mu sync.Mutex
}

// errNotConnected is the reason why there is no connection before the first one.
var errNotConnected = errors.New("no connection yet")

// New returns a session without any state.
//
// Parameters:
//   - hooks: the functions of the caller.
//   - limit: the most memory that the messages in the queue take, in bytes.
//   - store: keeps the session when the program ends, or nil.
//
// Returns:
//   - *Session: the session.
func New(hooks Hooks, limit int, store Store) *Session {
	return &Session{
		state: newState(hooks, limit, store != nil), store: store, outage: errNotConnected,
		wake: make(chan struct{}, 1), queuing: order.NewTurn(), room: make(chan struct{}, 1), mu: sync.Mutex{},
	}
}

// Abandon ends the wait of a call for a message.
//
// The caller can change the memory of the message afterwards.
//
// Parameters:
//   - message: the message.
//   - reason: why the call ends.
//
// Returns:
//   - Outcome: what to tell the caller.
func (s *Session) Abandon(message *Message, reason error) Outcome {
	s.mu.Lock()
	defer s.release()
	defer notify(s.room)

	return s.state.abandon(message, reason)
}

// AbandonRequests ends the wait of a call for requests.
//
// Parameters:
//   - requests: the requests.
//
// Returns:
//   - []*Request: those whose outcome is known already. The caller has to report it.
func (s *Session) AbandonRequests(requests []*Request) []*Request {
	s.mu.Lock()
	defer s.release()

	var known []*Request

	for _, request := range requests {
		select {
		case <-request.Done():
			known = append(known, request)
		default:
			s.state.abandonRequest(request)
		}
	}

	return known
}

// Acknowledge notes that the application is done with a message of the broker. One at QoS 0 has no answer, so
// nothing happens.
//
// Parameters:
//   - received: the exchange of the message.
//   - code: the reason code for the broker.
//   - reason: the explanation for the broker, or empty.
//
// Returns:
//   - error: the reason why the version cannot carry the answer, or nil.
func (s *Session) Acknowledge(received *Delivery, code packet.ReasonCode, reason string) error {
	s.mu.Lock()
	defer s.release()

	return s.state.acknowledge(received, code, reason)
}

// Begin starts a connection.
//
// Parameters:
//   - terms: the terms of the connection.
func (s *Session) Begin(terms Terms) {
	s.mu.Lock()
	defer s.release()

	s.outage = nil
	s.state.begin(terms)
}

// Close ends every wait for good. The next batch then holds only acknowledgements.
//
// Parameters:
//   - reason: why the client has stopped.
func (s *Session) Close(reason error) {
	s.mu.Lock()
	defer s.release()

	s.state.close(reason)
	notify(s.room)
}

// Doubt notes that the broker can have replaced the session by a new one.
func (s *Session) Doubt() {
	s.mu.Lock()
	defer s.release()

	s.state.doubt()
}

// End ends the connection.
//
// Parameters:
//   - reason: why it ended.
func (s *Session) End(reason error) {
	s.mu.Lock()
	defer s.release()

	s.outage = reason
	s.state.end(reason)
}

// Fail notes why there is no connection. It leaves the exchanges with the broker as they are, so a connection that is
// about to end can still confirm messages.
//
// Parameters:
//   - reason: the reason. A later one takes its place.
func (s *Session) Fail(reason error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.outage = reason
}

// Handle acts on a packet of the broker other than a message.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (s *Session) Handle(received packet.Packet) error {
	s.mu.Lock()
	defer s.release()

	return s.state.handle(received)
}

// Lapse returns why a call ends whose context has ended.
//
// Parameters:
//   - ctx: the context.
//
// Returns:
//   - error: the cause of the end of the context. Without a connection it also wraps the reason for that.
func (s *Session) Lapse(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.outage == nil {
		return context.Cause(ctx)
	}

	return fmt.Errorf("%w: %w", context.Cause(ctx), s.outage)
}

// Next returns the packets to write next, after it has stored the changes behind them. Only one goroutine at
// a time can call it.
//
// Parameters:
//   - batch: the slice to append to.
//
// Returns:
//   - []byte: the extended slice, or batch after an error.
//   - error: the reason why the connection has to end, or nil.
func (s *Session) Next(batch []byte) ([]byte, error) {
	extended, unsaved, err := s.take(batch)
	if err != nil {
		return batch, err
	}

	// The session is free meanwhile, because a disk can be slow.
	err = s.save(unsaved)
	if err != nil {
		return batch, err
	}

	return extended, nil
}

// Publish adds a message to the queue and waits for room in it.
//
// Parameters:
//   - ctx: bounds the wait.
//   - publish: the message. Nobody can change it until its outcome is known or [Session.Abandon] returns.
//
// Returns:
//   - *Message: the message in the queue.
//   - error: the reason why the session is closed, the cause of the end of the context, or nil.
func (s *Session) Publish(ctx context.Context, publish *packet.Publish) (*Message, error) {
	// The lifetime of the message starts with the call.
	now := time.Now()

	err := s.queuing.Take(ctx)
	if err != nil {
		return nil, fmt.Errorf("waiting for room in the queue: %w", s.Lapse(ctx))
	}
	defer s.queuing.Pass()

	for {
		message, err := s.tryPublish(publish, now)
		if err == nil {
			return message, nil
		}

		if !errors.Is(err, errFull) {
			return nil, err
		}

		select {
		case <-s.room:
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for room in the queue: %w", s.Lapse(ctx))
		}
	}
}

// Receive notes a message of the broker.
//
// Parameters:
//   - publish: the message. It gets its topic when the broker sent only an alias.
//
// Returns:
//   - *Delivery: the exchange of the message, or nil when the application got the message before.
//   - error: the reason why the connection has to end, or nil.
func (s *Session) Receive(publish *packet.Publish) (*Delivery, error) {
	s.mu.Lock()
	defer s.release()

	return s.state.receive(publish)
}

// Resumable reports whether the client has a session that the broker can resume.
//
// Returns:
//   - bool: true when it has.
func (s *Session) Resumable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.state.clientID != ""
}

// Subscribe makes requests for subscriptions.
//
// Parameters:
//   - packets: the packets. The session replaces their packet identifiers.
//
// Returns:
//   - []*Request: the request of each packet.
func (s *Session) Subscribe(packets []*packet.Subscribe) []*Request {
	s.mu.Lock()
	defer s.release()

	requests := make([]*Request, 0, len(packets))
	for _, subscribe := range packets {
		requests = append(requests, s.state.request(subscribe, nil))
	}

	return requests
}

// Unsubscribe makes a request to end subscriptions.
//
// Parameters:
//   - unsubscribe: the packet. The session replaces its packet identifier.
//
// Returns:
//   - []*Request: the only request.
func (s *Session) Unsubscribe(unsubscribe *packet.Unsubscribe) []*Request {
	s.mu.Lock()
	defer s.release()

	return []*Request{s.state.request(nil, unsubscribe)}
}

// Wake tells the writer that there is something to write that does not belong to the session.
func (s *Session) Wake() {
	notify(s.wake)
}

// Woken returns the channel that tells the writer that there is something to write.
//
// Returns:
//   - <-chan struct{}: the channel. It gets one value for all that has happened since the last one.
func (s *Session) Woken() <-chan struct{} {
	return s.wake
}

// Wrote notes that the packets of the last batch are written.
func (s *Session) Wrote() {
	s.mu.Lock()
	defer s.release()

	s.state.wrote()
}

// release unlocks the session after a change, and wakes the writer when there is something to write.
func (s *Session) release() {
	if s.state.ready() {
		notify(s.wake)
	}

	s.mu.Unlock()
}

// take takes the packets to write next and the changes behind them.
//
// Parameters:
//   - batch: the slice to append to.
//
// Returns:
//   - []byte: the extended slice.
//   - changes: the changes, or nil.
//   - error: the reason why the connection has to end, or nil.
func (s *Session) take(batch []byte) ([]byte, changes, error) {
	s.mu.Lock()
	defer s.release()
	defer notify(s.room)

	return s.state.next(batch, time.Now())
}

// tryPublish adds a message to the queue if there is room.
//
// Parameters:
//   - publish: the message.
//   - now: when the lifetime of the message starts.
//
// Returns:
//   - *Message: the message in the queue.
//   - error: an [errFull], the reason why the session is closed, or nil.
func (s *Session) tryPublish(publish *packet.Publish, now time.Time) (*Message, error) {
	s.mu.Lock()
	defer s.release()

	return s.state.publish(publish, now)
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

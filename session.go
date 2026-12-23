// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// sharedSession is the session of a client. The calls of the application and the goroutines of the
// connection share it, and it outlives each connection.
type sharedSession struct {
	// session holds the state.
	session *session.Session
	// wake tells the writer of the connection that there is something to write.
	wake chan struct{}
	// queuing is the turn of the call that adds a message to the queue. The others wait in order.
	queuing turn
	// room tells the call that has the turn that the queue has become shorter.
	room chan struct{}
	// mu guards session.
	mu sync.Mutex
}

// newSharedSession returns a session without any state.
//
// Parameters:
//   - limit: the most memory that the messages in the queue take, in bytes.
//   - report: takes an error that no call waits for. It must not wait.
//
// Returns:
//   - *sharedSession: the session.
func newSharedSession(limit int, report func(failure error)) *sharedSession {
	return &sharedSession{
		session: session.New(session.Hooks{Refusal: newReasonError, Report: report}, limit, false),
		wake:    make(chan struct{}, 1), queuing: newTurn(), room: make(chan struct{}, 1), mu: sync.Mutex{},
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

// end ends the connection.
//
// Parameters:
//   - reason: why it ended.
func (s *sharedSession) end(reason error) {
	s.mu.Lock()
	defer s.release()

	s.session.End(reason)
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

// next returns the packets to write next.
//
// Parameters:
//   - batch: the slice to append to.
//
// Returns:
//   - []byte: the extended slice.
//   - error: the reason why the connection has to end, or nil.
func (s *sharedSession) next(batch []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.release()

	// There are no changes to store, because the session ends with the connection.
	batch, _, err := s.session.Next(batch, time.Now())

	notify(s.room)

	return batch, err //nolint:wrapcheck // The error names the packet.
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

	err := s.queuing.take(ctx)
	if err != nil {
		return nil, fmt.Errorf("waiting for room in the queue: %w", err)
	}
	defer s.queuing.pass()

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
			return nil, fmt.Errorf("waiting for room in the queue: %w", context.Cause(ctx))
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

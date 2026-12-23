// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"maps"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Session is the state of a session. The caller makes sure that only one method runs at a time.
type Session struct {
	// link is what the parts share.
	link *link
	// outbox holds the messages to the broker.
	outbox *outbox
	// requests holds the requests to the broker and the subscriptions.
	requests *requests
	// inbox holds the messages from the broker.
	inbox *inbox
	// closed is the reason why the session is closed for good, or nil.
	closed error
	// clientID is the client identifier of a lasting session, or empty.
	clientID string
}

// New returns a session without any state.
//
// Parameters:
//   - hooks: the functions of the caller.
//   - limit: the most memory that the messages in the queue take, in bytes.
//   - stored: whether the caller stores a session that outlives its connection.
//
// Returns:
//   - *Session: the session.
func New(hooks Hooks, limit int, stored bool) *Session {
	link := &link{
		failure: nil, changes: nil, keys: map[string]struct{}{}, answers: nil,
		terms: Terms{}, open: false, stored: stored, //nolint:exhaustruct // There is no connection yet.
	}
	identifiers := &identifiers{used: [1024]uint64{}, count: 0, last: 0}

	return &Session{
		link: link,
		outbox: &outbox{
			link: link, identifiers: identifiers, hooks: &hooks, messages: map[uint16]*Message{},
			waiting: queue{first: nil, last: nil, size: 0}, resend: nil, written: nil, aliases: newAliases(0), order: 0,
			active: 0, limit: limit,
		},
		requests: &requests{
			link: link, identifiers: identifiers, hooks: &hooks, subscriptions: map[string]subscription{},
			waiting: nil, pending: nil,
		},
		inbox: &inbox{
			link: link, deliveries: map[uint16]*Delivery{}, unanswered: [2][]*Delivery{}, topics: nil, active: 0,
		},
		closed: nil, clientID: "",
	}
}

// Abandon notes that nobody waits for a message anymore. One that was not sent is withdrawn. A later
// failure of one that was sent goes to [Hooks.Report].
//
// Parameters:
//   - message: the message.
//   - reason: why nobody waits.
//
// Returns:
//   - Outcome: what to tell the one who waited. It is an [ErrUnconfirmed] when the outcome is still open.
func (s *Session) Abandon(message *Message, reason error) Outcome {
	return s.outbox.abandon(message, reason)
}

// AbandonRequest notes that nobody waits for a request anymore. One that is not under way is never sent. A
// later refusal of one that was sent goes to [Hooks.Report].
//
// Parameters:
//   - request: the request.
func (s *Session) AbandonRequest(request *Request) {
	s.requests.abandon(request)
}

// Acknowledge notes that the application is done with a message. A second call for it has no effect.
//
// Parameters:
//   - delivery: the message.
//   - code: the reason code for the broker.
//   - reason: the reason string for the broker, or empty.
//
// Returns:
//   - error: an error that says why the version cannot carry the code or the reason, or nil. The message is
//     not acknowledged after an error.
func (s *Session) Acknowledge(delivery *Delivery, code packet.ReasonCode, reason string) error {
	return s.inbox.acknowledge(delivery, code, reason)
}

// Begin starts a connection. It has no effect once the session is closed.
//
// Parameters:
//   - terms: the terms of the connection.
func (s *Session) Begin(terms Terms) {
	if s.closed != nil {
		return
	}

	s.link.begin(terms)

	s.clientID = ""

	if terms.Lasting {
		s.clientID = terms.ClientID
	} else {
		s.link.clear()
	}

	if !terms.Present {
		s.lose(ErrLost)
	}

	s.link.save(clientKind, func(record []byte) []byte { return append(record, terms.ClientID...) })
	s.requests.begin()
	s.outbox.begin()
	s.inbox.begin()
}

// Clear forgets the session between two connections. The messages that were sent fail with [ErrLost].
func (s *Session) Clear() {
	s.lose(ErrLost)
	s.link.clear()
	clear(s.requests.subscriptions)

	s.clientID = ""
}

// ClientID returns the client identifier of the session.
//
// Returns:
//   - string: the client identifier. It is empty when there is no session that the broker can resume.
func (s *Session) ClientID() string {
	return s.clientID
}

// Close ends every wait for good, and later calls fail at once. What is stored stays, so that a later client
// can go on with it. A connection that is open can still carry the acknowledgements.
//
// Parameters:
//   - reason: the reason.
func (s *Session) Close(reason error) {
	s.closed = reason
	s.outbox.close(reason)
	s.requests.close(reason)
}

// Doubt notes that the broker can have replaced the session by a new one, which it then resumes. The next connection
// renews the subscriptions. There must not be a connection.
func (s *Session) Doubt() {
	s.requests.doubt()
}

// End ends the connection, if there is one.
//
// Parameters:
//   - reason: why it ended.
func (s *Session) End(reason error) {
	if !s.link.open {
		return
	}

	s.link.end()
	s.outbox.end(reason)
	s.requests.end()
	s.inbox.end()

	if !s.link.terms.Lasting {
		s.lose(reason)
	}
}

// Handle acts on a packet of the broker other than a message.
//
// Parameters:
//   - received: the packet.
//
// Returns:
//   - error: the reason why the connection has to end, or nil.
func (s *Session) Handle(received packet.Packet) error {
	var err error

	switch received := received.(type) {
	case *packet.PubAck:
		err = s.outbox.acknowledge(received)
	case *packet.PubRec:
		err = s.outbox.receive(received)
	case *packet.PubRel:
		s.inbox.release(received)
	case *packet.PubComp:
		err = s.outbox.complete(received)
	case *packet.SubAck:
		err = s.requests.answered(received.Type(), received.PacketID, received.ReasonCodes, received.Properties)
	case *packet.UnsubAck:
		err = s.requests.answered(received.Type(), received.PacketID, received.ReasonCodes, received.Properties)
	default:
		err = fmt.Errorf("%w: unexpected %s packet", packet.ErrProtocol, received.Type())
	}

	if err != nil {
		return err
	}

	return s.link.failure
}

// Next returns the packets to send next. The caller first stores the changes and then writes the packets.
//
// Parameters:
//   - dst: the slice to append to. It can be nil.
//   - now: the time.
//
// Returns:
//   - []byte: the extended slice.
//   - Changes: the changes, or nil. The caller hands them back to [Session.Restore] if it cannot store
//     them.
//   - error: the reason why the connection has to end, or nil. There is nothing else after an error.
func (s *Session) Next(dst []byte, now time.Time) ([]byte, Changes, error) {
	if s.link.failure != nil {
		return dst, nil, s.link.failure
	}

	if s.link.open {
		dst = append(dst, s.link.answers...)
		s.link.answers = s.link.answers[:0]

		dst = s.requests.send(dst)
		dst = s.outbox.send(dst, now)
	}

	changes := s.link.changes

	s.link.changes = nil

	return dst, changes, nil
}

// Publish puts a message at the end of the queue.
//
// Parameters:
//   - publish: the message. The session keeps it and nobody can change it from now on.
//   - now: the time.
//
// Returns:
//   - *Message: the message.
//   - error: an [ErrFull], the reason why the session is closed, or nil. An empty queue takes a message of
//     any size.
func (s *Session) Publish(publish *packet.Publish, now time.Time) (*Message, error) {
	if s.closed != nil {
		return nil, s.closed
	}

	return s.outbox.add(publish, now)
}

// Ready reports whether [Session.Next] has something to return.
//
// Returns:
//   - bool: true when it has.
func (s *Session) Ready() bool {
	if len(s.link.changes) > 0 || s.link.failure != nil {
		return true
	}

	return s.link.open && (len(s.link.answers) > 0 || s.requests.ready() || s.outbox.next() != nil)
}

// Receive notes a message from the broker.
//
// Parameters:
//   - publish: the message. It gets its topic when the broker sent only an alias.
//
// Returns:
//   - *Delivery: the exchange of the message, or nil when the application got the message before.
//   - error: the reason why the connection has to end, or nil.
func (s *Session) Receive(publish *packet.Publish) (*Delivery, error) {
	// A message that the application does not get must not count as one that it has.
	if s.link.failure != nil {
		return nil, s.link.failure
	}

	delivery, err := s.inbox.receive(publish)
	if err == nil {
		err = s.link.failure
	}

	if err != nil {
		return nil, err
	}

	return delivery, nil
}

// Restore takes back changes that could not be stored.
//
// Parameters:
//   - changes: the changes that [Session.Next] returned last.
func (s *Session) Restore(changes Changes) {
	maps.Copy(changes, s.link.changes)

	s.link.changes = changes
}

// Subscribe asks the broker for subscriptions.
//
// Parameters:
//   - subscribe: the packet. The session replaces its packet identifier, and nobody can change it from now on.
//
// Returns:
//   - *Request: the request. It has failed already when the session is closed.
func (s *Session) Subscribe(subscribe *packet.Subscribe) *Request {
	return s.request(subscribe, nil)
}

// Unsubscribe asks the broker to end subscriptions.
//
// Parameters:
//   - unsubscribe: the packet. The session replaces its packet identifier, and nobody can change it from now on.
//
// Returns:
//   - *Request: the request. It has failed already when the session is closed.
func (s *Session) Unsubscribe(unsubscribe *packet.Unsubscribe) *Request {
	return s.request(nil, unsubscribe)
}

// Wrote notes that the packets of the last [Session.Next] are written.
func (s *Session) Wrote() {
	s.outbox.wrote()
}

// lose forgets the exchanges that the broker does not go on with.
//
// Parameters:
//   - reason: why the messages that were sent and not acknowledged fail.
func (s *Session) lose(reason error) {
	s.outbox.failSent(reason)
	s.inbox.clear()
}

// request makes a request to the broker.
//
// Parameters:
//   - subscribe: the packet for new subscriptions, or nil.
//   - unsubscribe: the packet to end subscriptions, or nil.
//
// Returns:
//   - *Request: the request.
func (s *Session) request(subscribe *packet.Subscribe, unsubscribe *packet.Unsubscribe) *Request {
	request := s.requests.add(subscribe, unsubscribe)

	if s.closed != nil {
		s.requests.close(s.closed)
	}

	return request
}

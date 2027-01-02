// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Message is a message to the broker.
type Message struct {
	// expires is when the message expires, or the zero time.
	expires time.Time
	// done is closed when the outcome is known.
	done chan struct{}
	// previous and next are the neighbors in the queue.
	previous, next *Message
	// outcome holds what is known of the outcome. It is final when done is closed.
	outcome Outcome
	// publish is the message without a packet identifier. It can share memory with the caller until the message is
	// abandoned. After the PUBREC packet only the topic is left, and once the outcome is known it is empty.
	publish packet.Publish
	// size is the memory that the message takes in the queue.
	size int
	// order is the place of the message among those that were sent, or that of its PUBREL packet.
	order uint64
	// id is the packet identifier, or 0 before the message was sent.
	id uint16
	// stage is how far the message has got.
	stage stage
	// counted reports that the message counts against the limit of the broker.
	counted bool
	// abandoned reports that nobody waits for the outcome.
	abandoned bool
}

// Outcome is what became of a message.
type Outcome struct {
	// Err is the reason why the message was not delivered, or nil.
	Err error
	// Properties holds the properties of the answer, or nil.
	Properties *packet.Properties
	// Code is the reason code of the answer.
	Code packet.ReasonCode
}

// queue holds the messages that were not sent, in order.
type queue struct {
	// first and last are the ends, or nil.
	first, last *Message
	// size is the memory that the messages take.
	size int
}

// stage is how far a message has got.
type stage byte

const (
	// stageWaiting is a message that was not sent.
	stageWaiting stage = iota
	// stageSent is a message that was sent. The broker may have it.
	stageSent
	// stageReleased is a message at QoS 2 that the broker has. A PUBREL packet follows it.
	stageReleased
	// stageDone is a message whose outcome is known.
	stageDone
)

const (
	// overhead is a rough figure for the memory of a message besides its content.
	overhead = 256
	// identifierSize is the memory of a Subscription Identifier.
	identifierSize = 4
)

// The outcomes of a message that the broker did not confirm.
var (
	// ErrUnconfirmed reports a message that was sent and not acknowledged. The broker may have it.
	ErrUnconfirmed = errors.New("message not confirmed")
	// ErrLost reports that the broker lost the session.
	ErrLost = errors.New("broker lost the session")
	// ErrExpired reports a message that expired before it was sent.
	ErrExpired = errors.New("message expired")
)

// errFull reports that the queue has no room for another message.
var errFull = errors.New("queue is full")

// Size returns the memory that a message takes while it waits.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - int: a rough number of bytes.
func Size(publish *packet.Publish) int {
	size := overhead + len(publish.Topic) + len(publish.Payload)

	if properties := publish.Properties; properties != nil {
		size += len(properties.ContentType) + len(properties.ResponseTopic) + len(properties.CorrelationData)
		size += identifierSize * len(properties.SubscriptionIdentifiers)

		for _, property := range properties.UserProperties {
			size += overhead + len(property.Key) + len(property.Value)
		}
	}

	return size
}

// Done returns a channel that is closed when the outcome is known.
//
// Returns:
//   - <-chan struct{}: the channel.
func (m *Message) Done() <-chan struct{} {
	return m.done
}

// Outcome returns what became of the message. It is known once [Message.Done] is closed.
//
// Returns:
//   - Outcome: the outcome.
func (m *Message) Outcome() Outcome {
	return m.outcome
}

// detach gives the message memory of its own.
func (m *Message) detach() {
	m.publish.Payload = bytes.Clone(m.publish.Payload)

	if m.publish.Properties == nil {
		return
	}

	properties := *m.publish.Properties

	properties.CorrelationData = bytes.Clone(properties.CorrelationData)
	properties.UserProperties = slices.Clone(properties.UserProperties)
	m.publish.Properties = &properties
}

// failure describes why the message was not delivered.
//
// Parameters:
//   - reason: the reason.
//
// Returns:
//   - Outcome: the reason with the topic. It is an [ErrUnconfirmed] too when the broker may have the
//     message.
func (m *Message) failure(reason error) Outcome {
	if m.stage != stageWaiting {
		reason = fmt.Errorf("%w: %w", ErrUnconfirmed, reason)
	}

	return Outcome{
		Err: fmt.Errorf("message for %s: %w", errtext.Quote(m.publish.Topic), reason), Properties: nil, Code: 0,
	}
}

// finish makes the outcome known.
//
// Parameters:
//   - outcome: the outcome.
func (m *Message) finish(outcome Outcome) {
	m.outcome = outcome
	m.stage = stageDone
	// The application can keep the message for its outcome, and the payload would stay with it.
	m.publish = packet.Publish{}

	close(m.done)
}

// packet returns the PUBLISH packet of the message.
//
// Parameters:
//   - now: the time, which decides the rest of the lifetime.
//
// Returns:
//   - packet.Publish: the packet. It shares memory with the message.
func (m *Message) packet(now time.Time) packet.Publish {
	publish := m.publish

	publish.PacketID = m.id
	publish.Duplicate = m.stage == stageSent

	if !m.expires.IsZero() {
		properties := *publish.Properties

		// A message that was sent before is sent again even when its time is over.
		properties.MessageExpiryInterval = new(packet.Seconds(max(0, m.expires.Sub(now))))
		publish.Properties = &properties
	}

	return publish
}

// push adds a message to the end.
//
// Parameters:
//   - message: the message.
func (q *queue) push(message *Message) {
	message.previous = q.last

	if q.last == nil {
		q.first = message
	} else {
		q.last.next = message
	}

	q.last = message

	q.size += message.size
}

// remove takes a message out.
//
// Parameters:
//   - message: a message of the queue.
func (q *queue) remove(message *Message) {
	if message.previous == nil {
		q.first = message.next
	} else {
		message.previous.next = message.next
	}

	if message.next == nil {
		q.last = message.previous
	} else {
		message.next.previous = message.previous
	}

	message.previous = nil
	message.next = nil

	q.size -= message.size
}

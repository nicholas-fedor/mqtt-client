// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// outbox holds the messages to the broker until their outcome is known.
type outbox struct {
	// link is what the parts of the session share.
	link *link
	// identifiers hands out the packet identifiers.
	identifiers *identifiers
	// hooks builds and reports errors.
	hooks *Hooks
	// messages holds the messages that were sent and are not acknowledged, by packet identifier.
	messages map[uint16]*Message
	// waiting holds the messages that were not sent.
	waiting queue
	// resend holds the messages of an earlier connection that have to be sent again, in order.
	resend []*Message
	// written holds the messages at QoS 0 of the batch that is being written.
	written []*Message
	// aliases holds the topic aliases of this connection.
	aliases aliases
	// order is the number of messages and PUBREL packets that were sent.
	order uint64
	// active counts the messages that count against the limit of the connection.
	active int
	// limit is the most memory that the messages in waiting take, in bytes.
	limit int
}

// abandon notes that nobody waits for a message anymore.
//
// Parameters:
//   - message: the message.
//   - reason: the outcome of a message that was not sent.
//
// Returns:
//   - Outcome: the outcome of the message, or what is known of it.
func (o *outbox) abandon(message *Message, reason error) Outcome {
	switch message.stage {
	case stageWaiting:
		o.waiting.remove(message)
		o.fail(message, reason)

		return message.outcome
	case stageDone:
		return message.outcome
	default:
		message.abandoned = true
		// The caller can use its memory again, and the message may have to be sent again.
		message.detach()

		return message.failure(reason)
	}
}

// add puts a message at the end of the queue.
//
// Parameters:
//   - publish: the message. The outbox keeps what it points to.
//   - now: the time.
//
// Returns:
//   - *Message: the message.
//   - error: an [errFull], or nil. An empty queue takes a message of any size.
func (o *outbox) add(publish *packet.Publish, now time.Time) (*Message, error) {
	size := Size(publish)
	if o.waiting.first != nil && o.waiting.size+size > o.limit {
		return nil, errFull
	}

	message := &Message{
		expires: time.Time{}, outcome: Outcome{Err: nil, Properties: nil, Code: packet.Success}, publish: *publish,
		done: make(chan struct{}), previous: nil, next: nil, size: size, order: 0, id: 0, stage: stageWaiting,
		counted: false, abandoned: false,
	}

	if publish.Properties != nil && publish.Properties.MessageExpiryInterval != nil {
		message.expires = now.Add(time.Duration(*publish.Properties.MessageExpiryInterval) * time.Second)
	}

	o.waiting.push(message)

	return message, nil
}

// begin starts a connection. The messages that were sent before are sent again.
func (o *outbox) begin() {
	o.aliases = newAliases(o.link.terms.SendAliases)

	for _, message := range o.sent() {
		if message.stage == stageSent {
			o.resend = append(o.resend, message)
		} else {
			// The limit of the broker holds back no PUBREL packet.
			o.link.answer(message.pubRel())
		}
	}
}

// close ends every wait. The records stay, so that a later client can finish what was sent.
//
// Parameters:
//   - reason: the reason.
func (o *outbox) close(reason error) {
	o.failWritten(reason)

	for message := o.waiting.first; message != nil; message = o.waiting.first {
		o.waiting.remove(message)
		o.fail(message, reason)
	}

	for _, message := range o.sent() {
		outcome := message.failure(reason)

		if o.link.holds(messageKey(message.id)) {
			// A later client goes on with it, so there is no failure to report.
			message.finish(outcome)
		} else {
			o.finish(message, outcome)
		}
	}

	clear(o.messages)
}

// end ends a connection.
//
// Parameters:
//   - reason: why it ended.
func (o *outbox) end(reason error) {
	o.failWritten(reason)

	o.resend = nil
	o.active = 0

	for _, message := range o.messages {
		message.counted = false
	}
}

// fail ends a message that was not delivered.
//
// Parameters:
//   - message: the message.
//   - reason: the reason.
func (o *outbox) fail(message *Message, reason error) {
	o.forget(message)
	o.finish(message, message.failure(reason))
}

// failSent ends every message that was sent and is not acknowledged.
//
// Parameters:
//   - reason: the reason.
func (o *outbox) failSent(reason error) {
	for _, message := range o.sent() {
		o.fail(message, reason)
	}
}

// failWritten ends the messages at QoS 0 of the batch that is being written.
//
// Parameters:
//   - reason: the reason.
func (o *outbox) failWritten(reason error) {
	for _, message := range o.written {
		o.fail(message, reason)
	}

	o.written = nil
}

// finish makes the outcome of a message known, and reports a failure that nobody waits for.
//
// Parameters:
//   - message: the message.
//   - outcome: the outcome.
func (o *outbox) finish(message *Message, outcome Outcome) {
	message.finish(outcome)

	if message.abandoned && outcome.Err != nil {
		o.hooks.Report(outcome.Err)
	}
}

// forget ends the use of the packet identifier of a message.
//
// Parameters:
//   - message: the message. It can be without a packet identifier.
func (o *outbox) forget(message *Message) {
	if message.id == 0 {
		return
	}

	if message.counted {
		message.counted = false
		o.active--
	}

	o.identifiers.release(message.id)
	delete(o.messages, message.id)

	if o.link.durable() {
		o.link.remove(messageKey(message.id))
	}
}

// sent returns the messages that were sent and are not acknowledged.
//
// Returns:
//   - []*Message: the messages in the order in which they or their PUBREL packets were sent.
func (o *outbox) sent() []*Message {
	return slices.SortedFunc(maps.Values(o.messages), func(a, b *Message) int { return cmp.Compare(a.order, b.order) })
}

// wrote ends the messages at QoS 0 of a batch that was written.
func (o *outbox) wrote() {
	for _, message := range o.written {
		o.finish(message, message.outcome)
	}

	clear(o.written)

	o.written = o.written[:0]
}

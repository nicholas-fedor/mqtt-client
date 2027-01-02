// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"cmp"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// admit checks whether a message that was not sent before can still be sent. At QoS 1 and 2 it gives the
// message a packet identifier and a record.
//
// Parameters:
//   - message: the message.
//   - now: the time.
//
// Returns:
//   - error: the reason why it cannot be sent, or nil.
func (o *outbox) admit(message *Message, now time.Time) error {
	if !message.expires.IsZero() && !now.Before(message.expires) {
		return ErrExpired
	}

	if message.publish.QoS == packet.AtMostOnce {
		return nil
	}

	o.order++

	message.order = o.order
	message.id = o.identifiers.take()
	o.messages[message.id] = message

	return o.save(message, stageSent)
}

// again returns the first message that has to be sent again.
//
// Returns:
//   - *Message: the message, or nil when there is none.
func (o *outbox) again() *Message {
	// The broker can answer a message before it is sent again.
	for len(o.resend) > 0 && o.resend[0].stage != stageSent {
		o.skip()
	}

	if len(o.resend) == 0 {
		return nil
	}

	return o.resend[0]
}

// encode writes a message with the topic alias that it gets, if any.
//
// Parameters:
//   - dst: the slice to append to.
//   - message: the message.
//   - now: the time.
//
// Returns:
//   - []byte: the extended slice, or dst as it was after an error.
//   - error: an error that says what is wrong with the packet, or nil.
func (o *outbox) encode(dst []byte, message *Message, now time.Time) ([]byte, error) {
	publish := message.packet(now)

	alias, known := o.aliases.find(publish.Topic)
	if alias == 0 {
		return o.link.terms.Append(dst, &publish)
	}

	short := publish
	properties := *cmp.Or(publish.Properties, new(packet.Properties))

	properties.TopicAlias = alias
	short.Properties = &properties

	if known {
		short.Topic = ""
	}

	extended, err := o.link.terms.Append(dst, &short)
	if err != nil {
		// The packet may be too large only because of the alias.
		return o.link.terms.Append(dst, &publish)
	}

	if !known {
		o.aliases.assign(publish.Topic, alias)
	}

	return extended, nil
}

// giveUp fails a message that the connection cannot carry.
//
// Parameters:
//   - message: the message.
//   - reason: the reason.
func (o *outbox) giveUp(message *Message, reason error) {
	if message.stage != stageSent || message.publish.QoS != packet.ExactlyOnce {
		o.fail(message, reason)

		return
	}

	// If the broker has the message, it takes the next one with the same packet identifier for a repetition.
	// A PUBREL packet ends the exchange, and it is no error when the broker does not have the message.
	rest := *message

	rest.done = make(chan struct{})
	rest.abandoned = false
	o.messages[rest.id] = &rest

	o.release(&rest, Outcome{Err: nil, Properties: nil, Code: packet.Success})
	o.link.answer(rest.pubRel())
	o.finish(message, message.failure(reason))
}

// next returns the message to send next.
//
// Returns:
//   - *Message: the message, or nil when none can be sent now. A message at QoS 0 waits behind the others,
//     so the order is always that of the calls.
func (o *outbox) next() *Message {
	full := o.active >= int(o.link.terms.SendMaximum)

	if again := o.again(); again != nil {
		if full {
			return nil
		}

		return again
	}

	switch message := o.waiting.first; {
	case message == nil || message.publish.QoS == packet.AtMostOnce:
		return message
	case full || !o.identifiers.free():
		return nil
	default:
		return message
	}
}

// save writes the record of a message.
//
// Parameters:
//   - message: the message.
//   - reached: how far it has got when the record counts.
//
// Returns:
//   - error: an error that says why the message cannot be stored, or nil.
func (o *outbox) save(message *Message, reached stage) error {
	// Most sessions are not stored, and then even the key is a waste.
	if !o.link.durable() {
		return nil
	}

	var err error

	o.link.save(messageKey(message.id), func(record []byte) []byte {
		record, err = message.record(record, reached)

		return record
	})

	return err
}

// send writes messages until the batch is full.
//
// Parameters:
//   - dst: the slice to append to.
//   - now: the time.
//
// Returns:
//   - []byte: the extended slice.
func (o *outbox) send(dst []byte, now time.Time) []byte {
	for message := o.next(); message != nil && len(dst) < batchSize; message = o.next() {
		extended, err := o.write(dst, message, now)
		if err != nil {
			o.giveUp(message, RequestError(err))

			continue
		}

		dst = extended
	}

	return dst
}

// skip takes the first message out of those that have to be sent again.
func (o *outbox) skip() {
	// The slice must not keep the memory of a message that is acknowledged.
	o.resend[0] = nil
	o.resend = o.resend[1:]
}

// write takes a message out of its queue and writes it.
//
// Parameters:
//   - dst: the slice to append to.
//   - message: the message that [outbox.next] returned.
//   - now: the time.
//
// Returns:
//   - []byte: the extended slice, or dst as it was after an error.
//   - error: the reason why the message cannot be sent, or nil.
func (o *outbox) write(dst []byte, message *Message, now time.Time) ([]byte, error) {
	if message.stage == stageSent {
		o.skip()
	} else {
		o.waiting.remove(message)

		err := o.admit(message, now)
		if err != nil {
			return dst, err
		}
	}

	extended, err := o.encode(dst, message, now)
	if err != nil {
		return dst, err
	}

	message.stage = stageSent

	if message.id == 0 {
		o.written = append(o.written, message)
	} else {
		message.counted = true
		o.active++
	}

	return extended, nil
}

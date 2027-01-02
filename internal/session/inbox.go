// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// inbox holds the messages from the broker until their exchange is over.
type inbox struct {
	// link is what the parts of the session share.
	link *link
	// deliveries holds the messages by packet identifier.
	deliveries map[uint16]*Delivery
	// unanswered holds the messages of this connection that wait for their PUBACK or PUBREC packet, in the
	// order in which they arrived. QoS 1 and QoS 2 each have a queue.
	unanswered [2][]*Delivery
	// topics holds the topics of the aliases that the broker can use. Alias 1 is the first.
	topics []string
	// active counts the messages that count against the limit of the client.
	active int
}

// acknowledge notes that the application is done with a message, and answers what can be answered.
//
// Parameters:
//   - delivery: the message. One at QoS 0, one that is acknowledged already, or one whose session is gone
//     changes nothing.
//   - code: the reason code for the broker.
//   - reason: the reason string for the broker, or empty.
//
// Returns:
//   - error: an error that says why the version cannot carry the reason, or nil. The message is not
//     acknowledged after an error.
func (i *inbox) acknowledge(delivery *Delivery, code packet.ReasonCode, reason string) error {
	if i.deliveries[delivery.id] != delivery || delivery.acknowledged {
		return nil
	}

	if code != packet.Success || reason != "" {
		_, err := packet.Append(nil, i.link.terms.Version, delivery.answer(code, reason))
		if err != nil {
			return err //nolint:wrapcheck // The error names the packet.
		}
	}

	delivery.acknowledged = true
	delivery.code = code
	delivery.reason = reason

	if delivery.qos == packet.ExactlyOnce && !code.IsError() {
		// The answer can have to wait for another message or for the next connection.
		i.record(delivery)
	}

	i.flush(delivery.qos)

	return nil
}

// answer sends the PUBACK or PUBREC packet of a message.
//
// Parameters:
//   - delivery: the message.
func (i *inbox) answer(delivery *Delivery) {
	terms := &i.link.terms

	// A refusal that the version cannot carry becomes a success, and then a PUBREL packet follows.
	code := terms.code(delivery.code)

	if delivery.qos == packet.ExactlyOnce && !code.IsError() {
		delivery.code = code
		delivery.received = true

		i.record(delivery)
	} else {
		i.forget(delivery)
	}

	answer := delivery.answer(code, "")

	if delivery.reason != "" && terms.Version == packet.V5 {
		explained := delivery.answer(code, delivery.reason)

		_, err := terms.Append(nil, explained)
		if err == nil {
			answer = explained
		}
	}

	i.link.answer(answer)
}

// attach puts a message in the queue of those that wait for their answer.
//
// Parameters:
//   - delivery: the message.
//
// Returns:
//   - error: a [packet.ErrReceiveMaximum] when the broker sent too many, or nil.
func (i *inbox) attach(delivery *Delivery) error {
	if !delivery.counted {
		if limit := i.link.terms.ReceiveMaximum; limit != 0 && i.active >= int(limit) {
			return fmt.Errorf("%w: more than %d messages", packet.ErrReceiveMaximum, limit)
		}

		delivery.counted = true
		i.active++
	}

	queue := i.queue(delivery.qos)

	*queue = append(*queue, delivery)

	return nil
}

// begin starts a connection.
func (i *inbox) begin() {
	i.topics = make([]string, i.link.terms.ReceiveAliases) //nolint:makezero // The positions stand for aliases.
}

// clear forgets every message.
func (i *inbox) clear() {
	for _, delivery := range i.deliveries {
		i.forget(delivery)
	}
}

// end ends a connection.
func (i *inbox) end() {
	i.unanswered = [2][]*Delivery{}
	i.active = 0

	for _, delivery := range i.deliveries {
		delivery.counted = false
	}
}

// flush sends the answers that nothing holds up. The answers for each QoS keep the order of the messages.
//
// Parameters:
//   - qos: the QoS.
func (i *inbox) flush(qos packet.QoS) {
	queue := i.queue(qos)

	for len(*queue) > 0 && (*queue)[0].acknowledged {
		delivery := (*queue)[0]

		(*queue)[0] = nil
		*queue = (*queue)[1:]

		// A PUBREL packet can end the exchange before the repeated message gets its answer.
		if i.deliveries[delivery.id] == delivery {
			i.answer(delivery)
		}
	}
}

// forget ends the exchange of a message.
//
// Parameters:
//   - delivery: the message.
func (i *inbox) forget(delivery *Delivery) {
	if delivery.counted {
		delivery.counted = false
		i.active--
	}

	delete(i.deliveries, delivery.id)

	if delivery.qos == packet.ExactlyOnce && i.link.durable() {
		i.link.remove(deliveryKey(delivery.id))
	}
}

// queue returns the queue of a QoS.
//
// Parameters:
//   - qos: the QoS, which is not 0.
//
// Returns:
//   - *[]*Delivery: the messages that wait for their answer.
func (i *inbox) queue(qos packet.QoS) *[]*Delivery {
	return &i.unanswered[qos-1]
}

// receive notes a message from the broker.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - *Delivery: the exchange of the message, or nil when the application got the message before.
//   - error: the reason why the connection has to end, or nil.
func (i *inbox) receive(publish *packet.Publish) (*Delivery, error) {
	err := i.resolve(publish)
	if err != nil {
		return nil, err
	}

	delivery := &Delivery{
		reason: "", id: publish.PacketID, qos: publish.QoS, code: packet.Success, acknowledged: false,
		received: false, counted: false,
	}
	if publish.QoS == packet.AtMostOnce {
		return delivery, nil
	}

	known := i.deliveries[publish.PacketID]
	if known != nil && known.repeats(publish) {
		return nil, i.repeat(known)
	}

	if known != nil {
		if known.counted {
			return nil, unexpected(publish.Type(), publish.PacketID)
		}

		// The broker has given the packet identifier to another message since the last connection.
		i.forget(known)
	}

	err = i.attach(delivery)
	if err != nil {
		return nil, err
	}

	i.deliveries[delivery.id] = delivery

	return delivery, nil
}

// record stores that the application has a message at QoS 2, unless that is stored already. A later client then
// does not pass the message on again.
//
// Parameters:
//   - delivery: the message.
func (i *inbox) record(delivery *Delivery) {
	if i.link.durable() && !i.link.holds(deliveryKey(delivery.id)) {
		i.link.save(deliveryKey(delivery.id), func(record []byte) []byte { return record })
	}
}

// release ends the exchange of a message at QoS 2.
//
// Parameters:
//   - rel: the PUBREL packet of the broker.
func (i *inbox) release(rel *packet.PubRel) {
	code := packet.Success

	delivery := i.deliveries[rel.PacketID]
	if delivery != nil && delivery.received {
		i.forget(delivery)
	} else {
		code = i.link.terms.code(packet.PacketIdentifierNotFound)
	}

	i.link.answer(&packet.PubComp{Properties: nil, PacketID: rel.PacketID, ReasonCode: code})
}

// repeat answers a message that arrived again.
//
// Parameters:
//   - known: the message.
//
// Returns:
//   - error: a [packet.ErrReceiveMaximum] when the broker sent too many, or nil.
func (i *inbox) repeat(known *Delivery) error {
	if slices.Contains(*i.queue(known.qos), known) {
		// The answer is still to come.
		return nil
	}

	err := i.attach(known)
	if err != nil {
		return err
	}

	i.flush(known.qos)

	return nil
}

// resolve replaces the topic alias of a message by its topic.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - error: a [packet.ErrTopicAlias] or [packet.ErrProtocol], or nil.
func (i *inbox) resolve(publish *packet.Publish) error {
	if publish.Properties == nil || publish.Properties.TopicAlias == 0 {
		return nil
	}

	alias := int(publish.Properties.TopicAlias)
	if alias > len(i.topics) {
		return fmt.Errorf("%w: %d is above the maximum of %d", packet.ErrTopicAlias, alias, len(i.topics))
	}

	switch {
	case publish.Topic != "":
		i.topics[alias-1] = publish.Topic
	case i.topics[alias-1] == "":
		return fmt.Errorf("%w: the topic alias %d has no topic", packet.ErrProtocol, alias)
	default:
		publish.Topic = i.topics[alias-1]
	}

	return nil
}

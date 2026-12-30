// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

const (
	// recordVersion is the first byte of each record. It names the layout of the rest.
	recordVersion = 1
	// separator ends the kind of a record in its key.
	separator = "/"
	// clientKind is the key of the record with the client identifier.
	clientKind = "client"
	// messageKind starts the key of a message to the broker. Its packet identifier follows.
	messageKind = "message"
	// deliveryKind starts the key of a message from the broker. Its packet identifier follows.
	deliveryKind = "delivery"
	// subscriptionKind starts the key of a subscription. Its topic filter follows.
	subscriptionKind = "subscription"
	// anyID is the packet identifier in the record of a subscription, which has none.
	anyID = 1
)

// ErrRecord reports a record that this package did not write.
var ErrRecord = errors.New("unreadable record")

// appendRecord adds the packet to a record.
//
// Parameters:
//   - record: the record so far.
//   - content: the packet. It is written for 5.0, which has all that 3.1.1 has.
//
// Returns:
//   - []byte: the record, or nil after an error.
//   - error: an error that says what is wrong with the packet, or nil.
func appendRecord(record []byte, content packet.Packet) ([]byte, error) {
	record, err := packet.Append(record, packet.V5, content)
	if err != nil {
		return nil, fmt.Errorf("storing it: %w", err)
	}

	return record, nil
}

// contentOf returns the content of a record.
//
// Parameters:
//   - key: the key of the record.
//   - record: the record as it is in the store.
//
// Returns:
//   - []byte: the record without its version.
//   - error: an [ErrRecord] for an empty record or another version, or nil.
func contentOf(key string, record []byte) ([]byte, error) {
	if len(record) == 0 || record[0] != recordVersion {
		return nil, fmt.Errorf("%w %q: unknown version", ErrRecord, key)
	}

	return record[1:], nil
}

// deliveryKey returns the key of a message from the broker.
//
// Parameters:
//   - id: the packet identifier.
//
// Returns:
//   - string: the key.
func deliveryKey(id uint16) string {
	return deliveryKind + separator + strconv.Itoa(int(id))
}

// messageKey returns the key of a message to the broker.
//
// Parameters:
//   - id: the packet identifier.
//
// Returns:
//   - string: the key.
func messageKey(id uint16) string {
	return messageKind + separator + strconv.Itoa(int(id))
}

// parseID returns the packet identifier in a key.
//
// Parameters:
//   - key: the key without its prefix.
//
// Returns:
//   - uint16: the packet identifier.
//   - error: an [ErrRecord], or nil.
func parseID(key string) (uint16, error) {
	id, err := strconv.ParseUint(key, 10, 16)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%w: packet identifier %q", ErrRecord, key)
	}

	return uint16(id), nil
}

// parseMessage reads the record of a message to the broker.
//
// Parameters:
//   - id: the packet identifier.
//   - content: the record without its version.
//
// Returns:
//   - *Message: the message. Nobody waits for it.
//   - error: an [ErrRecord], or nil.
func parseMessage(id uint16, content []byte) (*Message, error) {
	const (
		orderAt   = 1
		expiresAt = orderAt + 8
		packetAt  = expiresAt + 8
	)

	if len(content) < packetAt {
		return nil, fmt.Errorf("%w: it is too short", ErrRecord)
	}

	reached := stage(content[0])

	publish, err := parsePacket[*packet.Publish](content[packetAt:])
	if err != nil {
		return nil, err
	}

	released := reached == stageReleased && publish.QoS == packet.ExactlyOnce
	if !released && (reached != stageSent || publish.QoS == packet.AtMostOnce) {
		return nil, fmt.Errorf("%w: stage %d at %s", ErrRecord, reached, publish.QoS)
	}

	publish.PacketID = 0

	message := &Message{
		expires: time.Time{}, outcome: Outcome{Err: nil, Properties: nil, Code: packet.Success}, publish: *publish,
		done: make(chan struct{}), previous: nil, next: nil, size: Size(publish),
		order: binary.BigEndian.Uint64(content[orderAt:]), id: id, stage: reached, counted: false, abandoned: true,
	}

	if publish.Properties != nil && publish.Properties.MessageExpiryInterval != nil {
		milliseconds := binary.BigEndian.Uint64(content[expiresAt:])

		message.expires = time.UnixMilli(int64(milliseconds)) //nolint:gosec // Any number is a time.
	}

	return message, nil
}

// parsePacket reads the packet in a record.
//
// Parameters:
//   - content: the bytes of the packet.
//
// Returns:
//   - Wanted: the packet.
//   - error: an [ErrRecord] when there is another packet or none, or nil.
func parsePacket[Wanted packet.Packet](content []byte) (Wanted, error) { //nolint:ireturn // It is a type of packet.
	var none Wanted

	source := bytes.NewReader(content)

	read, err := packet.NewReader(source, packet.V5, 0).Read()
	if err != nil {
		return none, fmt.Errorf("%w: %w", ErrRecord, err)
	}

	wanted, ok := read.(Wanted)
	if !ok {
		return none, fmt.Errorf("%w: it holds a %s", ErrRecord, read.Type())
	}

	return wanted, nil
}

// parseSubscription reads the record of a subscription.
//
// Parameters:
//   - filter: the topic filter.
//   - content: the record without its version.
//
// Returns:
//   - subscription: the subscription.
//   - error: an [ErrRecord], or nil.
func parseSubscription(filter string, content []byte) (subscription, error) {
	var none subscription

	if len(content) == 0 {
		return none, fmt.Errorf("%w: it is too short", ErrRecord)
	}

	subscribe, err := parsePacket[*packet.Subscribe](content[1:])
	if err != nil {
		return none, err
	}

	if len(subscribe.Subscriptions) != 1 || subscribe.Subscriptions[0].Filter != filter {
		return none, fmt.Errorf("%w: it holds other topic filters", ErrRecord)
	}

	return subscription{subscribe: subscribe, confirmed: content[0] != 0, doubted: false}, nil
}

// subscriptionKey returns the key of a subscription.
//
// Parameters:
//   - filter: the topic filter.
//
// Returns:
//   - string: the key.
func subscriptionKey(filter string) string {
	return subscriptionKind + separator + filter
}

// record appends the content of the record of a message.
//
// Parameters:
//   - record: the record so far.
//   - reached: how far the message has got when the record counts.
//
// Returns:
//   - []byte: the record, or nil after an error.
//   - error: an error that says what is wrong with the message, or nil.
func (m *Message) record(record []byte, reached stage) ([]byte, error) {
	publish := m.publish

	publish.PacketID = m.id

	record = append(slices.Grow(record, m.size), byte(reached))
	record = binary.BigEndian.AppendUint64(record, m.order)
	record = binary.BigEndian.AppendUint64(record, uint64(m.expires.UnixMilli()))

	return appendRecord(record, &publish)
}

// record appends the content of the record of a subscription.
//
// Parameters:
//   - record: the record so far.
//
// Returns:
//   - []byte: the record.
func (s *subscription) record(record []byte) []byte {
	if s.confirmed {
		record = append(record, 1)
	} else {
		record = append(record, 0)
	}

	identified := *s.subscribe

	identified.PacketID = anyID

	record, _ = appendRecord(record, &identified) //nolint:errcheck // The broker got the same packet.

	return record
}

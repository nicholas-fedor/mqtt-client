// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// rig is a session with the caller that it needs.
type rig struct {
	*Session

	// t is the test.
	t *testing.T
	// records holds what the session has stored.
	records map[string][]byte
	// now is the time.
	now time.Time
	// reports holds the errors that no call waits for.
	reports []error
	// terms holds the terms of the next connection.
	terms Terms
}

// queueLimit is the most memory that the queue of a session takes.
const queueLimit = 1 << 20

var (
	// errStub is an error of the caller.
	errStub = errors.New("stub")
	// errRefused is a refusal by the broker.
	errRefused = errors.New("refused")
)

// newRig returns a session that is stored and not connected. Its connections allow everything.
func newRig(t *testing.T) *rig {
	t.Helper()

	terms := Terms{
		ClientID: "c", SendMaximum: 10, ReceiveMaximum: 10, MaximumQoS: packet.ExactlyOnce, Version: packet.V5,
		Lasting: true, Present: true, Retain: true, Wildcards: true, Identifiers: true, Shared: true,
	}
	rig := &rig{t: t, records: map[string][]byte{}, now: time.Unix(1000, 0), terms: terms}

	rig.Session = New(rig.hooks(), queueLimit, true)

	return rig
}

// connected returns a session with a connection. The function changes the terms.
func connected(t *testing.T, change func(terms *Terms)) *rig {
	t.Helper()

	rig := newRig(t)
	change(&rig.terms)
	rig.begin()

	return rig
}

// hooks returns the functions of the caller.
func (r *rig) hooks() Hooks {
	return Hooks{
		Refusal: func(kind packet.Type, code packet.ReasonCode, subject string, _ *packet.Properties) error {
			return fmt.Errorf("%w: %s %s %s", errRefused, kind, code, subject)
		},
		Report: func(failure error) { r.reports = append(r.reports, failure) },
	}
}

// begin starts a connection.
func (r *rig) begin() {
	r.t.Helper()
	r.Begin(r.terms)
}

// reconnect ends the connection and starts another one.
func (r *rig) reconnect() {
	r.t.Helper()
	r.End(errStub)
	r.begin()
}

// restart returns a new session with what this one has stored.
func (r *rig) restart() *rig {
	r.t.Helper()

	next := newRig(r.t)
	next.records = r.records
	next.now = r.now
	next.terms = r.terms
	require.NoError(r.t, next.Load(maps.Clone(r.records)))

	return next
}

// next stores the changes, writes the packets and returns them.
func (r *rig) next() []packet.Packet {
	r.t.Helper()

	sent, changes, err := r.Next(nil, r.now)
	require.NoError(r.t, err)

	save, remove := changes.Split()
	maps.Copy(r.records, save)

	for _, key := range remove {
		delete(r.records, key)
	}

	r.Wrote()

	return r.read(sent)
}

// read returns the packets in a batch.
func (r *rig) read(sent []byte) []packet.Packet {
	r.t.Helper()

	var packets []packet.Packet

	reader := packet.NewReader(bytes.NewReader(sent), r.terms.Version, 0)

	next, err := reader.Read()
	for err == nil {
		packets = append(packets, next)
		next, err = reader.Read()
	}

	require.ErrorIs(r.t, err, io.EOF)

	return packets
}

// expect fails the test when the session does not send exactly these packets next.
func (r *rig) expect(packets ...packet.Packet) {
	r.t.Helper()
	assert.Equal(r.t, len(packets) > 0, r.Ready() && len(packets) > 0, "Ready")
	assert.Equal(r.t, packets, r.next())
	assert.False(r.t, r.Ready(), "Ready after a batch")
}

// handle passes packets of the broker to the session.
func (r *rig) handle(received ...packet.Packet) {
	r.t.Helper()

	for _, next := range received {
		require.NoError(r.t, r.Handle(next))
	}
}

// publish queues a message with its topic as the payload.
func (r *rig) publish(topic string, qos packet.QoS) *Message {
	r.t.Helper()

	return r.queue(message(topic, qos, 0))
}

// queue queues a message.
func (r *rig) queue(publish *packet.Publish) *Message {
	r.t.Helper()

	queued, err := r.Publish(publish, r.now)
	require.NoError(r.t, err)

	return queued
}

// message returns a PUBLISH packet with its topic as the payload.
func message(topic string, qos packet.QoS, id uint16) *packet.Publish {
	return &packet.Publish{Topic: topic, Payload: []byte(topic), QoS: qos, PacketID: id}
}

// repeated returns a PUBLISH packet that is sent again.
func repeated(topic string, qos packet.QoS, id uint16) *packet.Publish {
	publish := message(topic, qos, id)
	publish.Duplicate = true

	return publish
}

// subscribeTo returns a SUBSCRIBE packet for topic filters at QoS 1.
func subscribeTo(id uint16, filters ...string) *packet.Subscribe {
	subscribe := &packet.Subscribe{PacketID: id}
	for _, filter := range filters {
		subscribe.Subscriptions = append(
			subscribe.Subscriptions,
			packet.Subscription{Filter: filter, QoS: packet.AtLeastOnce},
		)
	}

	return subscribe
}

// keys returns the keys of records in order.
func keys(records map[string][]byte) []string {
	return slices.Sorted(maps.Keys(records))
}

// isDone reports whether a wait is over.
func isDone(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// assertDelivered checks that a message is delivered.
func assertDelivered(t *testing.T, message *Message) {
	t.Helper()
	require.True(t, isDone(message.Done()), "no outcome")
	require.NoError(t, message.Outcome().Err)
	assert.Zero(t, message.publish, "a message that is delivered holds no payload")
}

// assertFailed checks that a message failed for all of the given reasons.
func assertFailed(t *testing.T, message *Message, reasons ...error) {
	t.Helper()
	require.True(t, isDone(message.Done()), "no outcome")

	for _, reason := range reasons {
		require.ErrorIs(t, message.Outcome().Err, reason)
	}
}

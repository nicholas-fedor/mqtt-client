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

// memory is a store in memory. Its errors are those that the test wants.
type memory struct {
	records           map[string][]byte
	loading, applying error
}

// rig is the state of a session with what it needs around it.
type rig struct {
	*state
	memory

	// t is the test.
	t *testing.T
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

// Apply changes the records.
func (m *memory) Apply(save map[string][]byte, remove []string) error {
	if m.applying != nil {
		return m.applying
	}

	maps.Copy(m.records, save)

	for _, key := range remove {
		delete(m.records, key)
	}

	return nil
}

// Load returns the records.
func (m *memory) Load() (map[string][]byte, error) {
	if m.loading != nil {
		return nil, m.loading
	}

	return maps.Clone(m.records), nil
}

// newRig returns the state of a session that is stored and not connected. Its connections allow everything.
func newRig(t *testing.T) *rig {
	t.Helper()

	terms := Terms{
		ClientID: "c", SendMaximum: 10, ReceiveMaximum: 10, MaximumQoS: packet.ExactlyOnce, Version: packet.V5,
		Lasting: true, Present: true, Retain: true, Wildcards: true, Identifiers: true, Shared: true,
	}
	rig := &rig{t: t, records: map[string][]byte{}, now: time.Unix(1000, 0), terms: terms}

	rig.state = newState(rig.hooks(), queueLimit, true)

	return rig
}

// connected returns the state of a session with a connection. The function changes the terms.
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
	r.state.begin(r.terms)
}

// reconnect ends the connection and starts another one.
func (r *rig) reconnect() {
	r.t.Helper()
	r.end(errStub)
	r.begin()
}

// restart returns the state of a new session with what this one has stored.
func (r *rig) restart() *rig {
	r.t.Helper()

	next := newRig(r.t)
	next.records = r.records
	next.now = r.now
	next.terms = r.terms

	records, err := r.Load()
	require.NoError(r.t, err)
	require.NoError(r.t, next.load(records))

	return next
}

// next stores the changes, writes the packets and returns them.
func (r *rig) next() []packet.Packet {
	r.t.Helper()

	sent, changes, err := r.state.next(nil, r.now)
	require.NoError(r.t, err)

	require.NoError(r.t, r.Apply(changes.split()))
	r.wrote()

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
	assert.Equal(r.t, len(packets) > 0, r.ready() && len(packets) > 0, "ready")
	assert.Equal(r.t, packets, r.next())
	assert.False(r.t, r.ready(), "ready after a batch")
}

// handle passes packets of the broker to the session.
func (r *rig) handle(received ...packet.Packet) {
	r.t.Helper()

	for _, next := range received {
		require.NoError(r.t, r.state.handle(next))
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

	queued, err := r.state.publish(publish, r.now)
	require.NoError(r.t, err)

	return queued
}

// subscribe asks for subscriptions.
func (r *rig) subscribe(subscribe *packet.Subscribe) *Request {
	return r.request(subscribe, nil)
}

// unsubscribe asks to end subscriptions.
func (r *rig) unsubscribe(unsubscribe *packet.Unsubscribe) *Request {
	return r.request(nil, unsubscribe)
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

// start makes a call in a goroutine and returns its result later.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}

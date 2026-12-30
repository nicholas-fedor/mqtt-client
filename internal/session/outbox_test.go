// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestResend proves that a resumed session sends again what is not acknowledged, with the same packet
// identifiers and in order. That is also so after a restart
// [MQTT-3.3.1-1, MQTT-4.3.3-6, MQTT-4.4.0-1, MQTT-4.6.0-1, MQTT-4.6.0-4].
func TestResend(t *testing.T) {
	t.Parallel()

	for name, resume := range map[string]func(rig *rig) *rig{
		"connection": func(rig *rig) *rig { rig.reconnect(); return rig },
		"restart":    func(rig *rig) *rig { next := rig.restart(); next.begin(); return next },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})

			for _, topic := range []string{"a", "b", "c", "d"} {
				rig.publish(topic, packet.ExactlyOnce)
			}

			rig.publish("e", packet.AtLeastOnce)
			rig.next()
			rig.handle(&packet.PubRec{PacketID: 3}, &packet.PubRec{PacketID: 1})
			rig.next()

			rig = resume(rig)
			rig.publish("f", packet.AtLeastOnce)
			rig.expect(
				&packet.PubRel{PacketID: 3}, &packet.PubRel{PacketID: 1}, repeated("b", packet.ExactlyOnce, 2),
				repeated("d", packet.ExactlyOnce, 4), repeated("e", packet.AtLeastOnce, 5),
				message("f", packet.AtLeastOnce, 6),
			)

			rig.handle(&packet.PubComp{PacketID: 1}, &packet.PubComp{PacketID: 3}, &packet.PubRec{PacketID: 2})
			rig.expect(&packet.PubRel{PacketID: 2})
			assert.Empty(t, rig.reports)
		})
	}
}

// TestResendWithinTheLimit proves that the limit of the new connection holds for repeated messages, and
// that new ones wait behind them.
func TestResendWithinTheLimit(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})

	for _, topic := range []string{"a", "b", "c"} {
		rig.publish(topic, packet.AtLeastOnce)
	}

	rig.next()
	rig.publish("d", packet.AtMostOnce)

	rig.terms.SendMaximum = 1
	rig.reconnect()

	for id, topic := range []string{"a", "b"} {
		rig.expect(repeated(topic, packet.AtLeastOnce, uint16(id+1)))
		rig.handle(&packet.PubAck{PacketID: uint16(id + 1)})
	}

	rig.expect(repeated("c", packet.AtLeastOnce, 3), message("d", packet.AtMostOnce, 0))
}

// TestResendRefused proves that a message that the new connection cannot carry fails.
func TestResendRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   error
		change func(terms *Terms)
		name   string
	}{
		{ErrRequestTooLarge, func(terms *Terms) { terms.MaximumPacketSize = 10 }, "size"},
		{packet.ErrUnsupported, func(terms *Terms) { terms.MaximumQoS = packet.AtLeastOnce }, "QoS"},
		{packet.ErrUnsupported, func(terms *Terms) { terms.Retain = false }, "retained message"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(*Terms) {})
			retained := message("abcdef", packet.ExactlyOnce, 0)
			retained.Retain = true
			sent := rig.queue(retained)

			rig.next()
			test.change(&rig.terms)
			rig.reconnect()
			assert.Empty(t, rig.next())
			assertFailed(t, sent, test.want, ErrUnconfirmed)

			// The broker may have the message, so its packet identifier stays in use until the broker is done.
			rig = rig.restart()
			rig.begin()
			rig.expect(&packet.PubRel{PacketID: 1})
			rig.publish("b", packet.AtLeastOnce)
			rig.expect(message("b", packet.AtLeastOnce, 2))
			rig.handle(&packet.PubComp{PacketID: 1, ReasonCode: packet.PacketIdentifierNotFound})
			rig.next()
			assert.Equal(t, []string{"client", "message/2"}, keys(rig.records))
			assert.Empty(t, rig.reports)
		})
	}
}

// TestResendRefusedAtQoS1 proves that a message at QoS 1 that the new connection cannot carry leaves
// nothing behind.
func TestResendRefusedAtQoS1(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent := rig.publish("abcdef", packet.AtLeastOnce)

	rig.next()

	rig.terms.MaximumPacketSize = 10
	rig.reconnect()
	assert.Empty(t, rig.next())
	assertFailed(t, sent, ErrRequestTooLarge, ErrUnconfirmed)
	assert.Equal(t, []string{"client"}, keys(rig.records))
}

// TestResendAnswered proves that a message is not sent again when the broker answers it while it waits for
// that [MQTT-4.3.3-6].
func TestResendAnswered(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.AtLeastOnce)
	acknowledged, received := rig.publish("b", packet.AtLeastOnce), rig.publish("c", packet.ExactlyOnce)
	rig.publish("d", packet.AtLeastOnce)
	rig.next()

	rig.terms.SendMaximum = 1
	rig.reconnect()
	rig.expect(repeated("a", packet.AtLeastOnce, 1))
	rig.handle(&packet.PubAck{PacketID: 2}, &packet.PubRec{PacketID: 3})
	assertDelivered(t, acknowledged)
	rig.expect(&packet.PubRel{PacketID: 3})

	rig.handle(&packet.PubAck{PacketID: 1})
	rig.expect(repeated("d", packet.AtLeastOnce, 4))
	rig.handle(&packet.PubComp{PacketID: 3})
	assertDelivered(t, received)
	assert.Empty(t, rig.next())
}

// TestQueueLimit proves that the queue takes no more memory than it may, except for one message.
func TestQueueLimit(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.outbox.limit = 2 * Size(message("a", packet.AtMostOnce, 0))

	first := rig.publish("a", packet.AtMostOnce)
	rig.publish("b", packet.AtMostOnce)

	_, err := rig.state.publish(message("c", packet.AtMostOnce, 0), rig.now)
	require.ErrorIs(t, err, errFull)

	rig.abandon(first, errStub)
	rig.publish("c", packet.AtMostOnce)

	rig.begin()
	rig.next()

	large := &packet.Publish{Topic: "a", Payload: make([]byte, 1000)}
	rig.queue(large)

	_, err = rig.state.publish(message("d", packet.AtMostOnce, 0), rig.now)
	require.ErrorIs(t, err, errFull)
}

// TestLostSession proves that a message is not sent again when the broker has lost the session. The caller
// learns that it may have arrived.
func TestLostSession(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent, released := rig.publish("a", packet.AtLeastOnce), rig.publish("b", packet.ExactlyOnce)

	rig.next()
	rig.handle(&packet.PubRec{PacketID: 2})
	rig.next()

	waiting := rig.publish("c", packet.AtLeastOnce)
	rig.terms.Present = false
	rig.reconnect()

	assertFailed(t, sent, ErrLost, ErrUnconfirmed)
	assertFailed(t, released, ErrLost, ErrUnconfirmed)
	assert.False(t, isDone(waiting.Done()))
	rig.expect(message("c", packet.AtLeastOnce, 3))
	assert.Equal(t, []string{"client", "message/3"}, keys(rig.records))
}

// TestEnd proves that the messages of a session that ends with its connection fail with it, and that those
// that were not sent go out on the next one.
func TestEnd(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(terms *Terms) { terms.Lasting = false })
	first, second := rig.publish("a", packet.AtMostOnce), rig.publish("b", packet.AtLeastOnce)

	_, _, err := rig.state.next(nil, rig.now)
	require.NoError(t, err)

	waiting := rig.publish("c", packet.AtLeastOnce)

	rig.end(errStub)
	assertFailed(t, first, errStub, ErrUnconfirmed)
	assertFailed(t, second, errStub, ErrUnconfirmed)
	require.EqualError(t, second.Outcome().Err, `message for "b": message not confirmed: stub`)
	assert.False(t, isDone(waiting.Done()))

	rig.terms.Present = false
	rig.begin()
	rig.expect(message("c", packet.AtLeastOnce, 2))
	rig.handle(&packet.PubAck{PacketID: 2})
	assertDelivered(t, waiting)
	assert.Empty(t, rig.records)
}

// TestAbandon proves that a message can be taken back until it is sent. Its later failure is reported,
// because nobody waits for it.
func TestAbandon(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	sent, waiting := rig.publish("a", packet.AtLeastOnce), rig.publish("b", packet.AtLeastOnce)

	outcome := rig.abandon(waiting, errStub)
	assertFailed(t, waiting, errStub)
	assert.Equal(t, waiting.Outcome(), outcome)
	require.NotErrorIs(t, outcome.Err, ErrUnconfirmed)

	rig.expect(message("a", packet.AtLeastOnce, 1))
	outcome = rig.abandon(sent, errStub)
	require.ErrorIs(t, outcome.Err, errStub)
	require.ErrorIs(t, outcome.Err, ErrUnconfirmed)
	assert.False(t, isDone(sent.Done()))
	assert.Empty(t, rig.reports)

	rig.handle(&packet.PubAck{PacketID: 1, ReasonCode: packet.NotAuthorized})
	assertFailed(t, sent, errRefused)
	require.Len(t, rig.reports, 1)
	require.ErrorIs(t, rig.reports[0], errRefused)
	require.ErrorIs(t, rig.abandon(sent, errStub).Err, errRefused, "the outcome was known")
}

// TestClose proves that the end of the client ends every wait. A stored message is no failure, because a
// later client goes on with it.
func TestClose(t *testing.T) {
	t.Parallel()

	for name, lasting := range map[string]bool{"stored": true, "not stored": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := connected(t, func(terms *Terms) { terms.Lasting = lasting })
			sent := rig.publish("a", packet.AtLeastOnce)
			subscribing := rig.subscribe(subscribeTo(0, "a"))

			rig.next()
			rig.abandon(sent, errStub)

			waiting := rig.publish("b", packet.AtLeastOnce)
			unsubscribing := rig.unsubscribe(&packet.Unsubscribe{Filters: []string{"a"}})

			rig.close(errStub)
			assertFailed(t, sent, errStub, ErrUnconfirmed)
			assertFailed(t, waiting, errStub)
			require.NotErrorIs(t, waiting.Outcome().Err, ErrUnconfirmed)
			require.ErrorIs(t, subscribing.Answer().Err, errStub)
			require.ErrorIs(t, unsubscribing.Answer().Err, errStub)

			rig.next()

			if lasting {
				assert.Empty(t, rig.reports)
				assert.Contains(t, rig.records, "message/2")
			} else {
				assert.Len(t, rig.reports, 1)
			}
		})
	}
}

// TestCloseDuringAWrite proves that a message at QoS 0 does not wait for the end of its write once the
// session is closed.
func TestCloseDuringAWrite(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	written := rig.publish("a", packet.AtMostOnce)

	_, _, err := rig.state.next(nil, rig.now)
	require.NoError(t, err)

	rig.close(errStub)
	assertFailed(t, written, errStub, ErrUnconfirmed)

	rig.wrote()
	rig.end(errStub)
}

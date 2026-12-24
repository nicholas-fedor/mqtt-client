// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"io"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestTransportEnds proves how the client ends a connection on which the broker breaks the protocol
// [MQTT-4.8.0-1] or sends reserved flags [MQTT-2.2.2-2]. It also proves that the client sends nothing after
// its DISCONNECT packet [MQTT-3.14.4-1] in 5.0 and [MQTT-3.14.4-2] in 3.1.1.
func TestTransportEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want           error
		name           string
		sent, farewell []byte
		version        Version
	}{
		{packet.ErrProtocol, "second CONNACK packet", accepted, disconnect(0x82), V5},
		{packet.ErrProtocol, "packet of a client", pingReq, disconnect(0x82), V5},
		{packet.ErrProtocol, "AUTH packet that nobody asked for", auth(0x18, "x"), disconnect(0x82), V5},
		{packet.ErrMalformed, "reserved flags [MQTT-3.14.1-1]", []byte{0xE1, 0}, disconnect(0x81), V5},
		{packet.ErrMalformed, "reserved flags [MQTT-3.15.1-1]", []byte{0xF1, 0}, disconnect(0x81), V5},
		{packet.ErrTooLarge, "packet above the limit", wire.Packet(0x30, make([]byte, 100)), disconnect(0x95), V5},
		{packet.ErrProtocol, "packet of a client in 3.1.1", pingReq, nil, V311},
		{packet.ErrProtocol, "DISCONNECT in 3.1.1", normalEnd, nil, V311},
		{packet.ErrMalformed, "reserved flags in 3.1.1", []byte{0xD1, 0}, nil, V311},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				config := Config{Version: test.version, MaximumPacketSize: 50}
				client, broker := opened(t, config, acceptedIn(test.version))

				// The broker is still sending when the client has had enough.
				broker.Send(test.sent, pingResp, pingResp)

				if test.farewell != nil {
					broker.Expect(test.farewell)
				}

				broker.ExpectClose()
				<-client.Done()
				require.ErrorIs(t, client.Err(), test.want)
				require.ErrorIs(t, client.Err(), ErrConnectionLost)
			})
		})
	}
}

// TestTransportDisconnectByTheBroker proves that the reason of the broker reaches the application, and
// that the client closes the connection without an answer [MQTT-4.13.2-1].
func TestTransportDisconnectByTheBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send(wire.Packet(0xE0, []byte{0x8E}, wire.Properties(wire.Property(0x1F, wire.Data("bye")))))
		broker.ExpectClose()
		<-client.Done()
		require.EqualError(
			t,
			client.Err(),
			`client is closed: connection lost: broker ended the connection: Session taken over (0x8E): "bye"`,
		)
		assertReason(t, packet.SessionTakenOver, client.Err())
	})
}

// TestTransportLost proves that the end of the connection inside a packet is an error of its own.
func TestTransportLost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		broker.Send([]byte{0x30, 5, 0})
		broker.Close()
		<-client.Done()
		require.ErrorIs(t, client.Err(), io.ErrUnexpectedEOF)
		assert.NotErrorIs(t, client.Err(), errHungUp)
	})
}

// TestTransportKeepsTheFirstReason proves that what follows the end of a connection does not change its
// reason.
func TestTransportKeepsTheFirstReason(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		transport := client.transport

		transport.fail(errStub)
		transport.fail(errSilent)
		transport.leave(packet.NormalDisconnection, nil)
		broker.ExpectClose()
		<-client.Done()
		require.ErrorIs(t, client.Err(), errStub)
		require.NotErrorIs(t, client.Err(), errSilent)
		require.ErrorIs(t, transport.outcome(), errStub)
	})
}

// TestTransportSendRefusesABadPacket proves that a packet that cannot be written does not reach the
// writer.
func TestTransportSendRefusesABadPacket(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)

		require.ErrorIs(t, client.transport.send(&packet.Publish{Topic: "#"}), packet.ErrMalformed)
	})
}

// TestTransportEndedInProgress proves what a call sees between the end of a connection and the moment
// when the client has noticed it.
func TestTransportEndedInProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)
		transport := client.transport
		transport.fail(errStub)

		_, err := client.current()
		require.ErrorIs(t, err, errStub)
		require.ErrorIs(t, transport.send(new(packet.PingReq)), errStub)
	})
}

// TestTransportLateAlarm proves that an alarm of the keep alive that goes off while the connection ends
// does not close it before the broker has the DISCONNECT packet.
func TestTransportLateAlarm(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		result := start(func() error { return client.Disconnect(t.Context()) })

		synctest.Wait()
		client.transport.check()
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestTransportKeepsTheFarewell proves that what happens after Disconnect does not close the connection
// before the broker has the DISCONNECT packet, also in 3.1.1, which has no packet for an error.
func TestTransportKeepsTheFarewell(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		next func(client *Client, broker *wire.Broker)
	}{
		{"broker breaks the protocol", func(_ *Client, broker *wire.Broker) { broker.Send(pingReq) }},
		{
			"DisconnectWithWill",
			func(client *Client, _ *wire.Broker) { client.transport.leave(packet.DisconnectWithWill, nil) },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{Version: V311}, accepted311)
				result := start(func() error { return client.Disconnect(t.Context()) })

				synctest.Wait()
				test.next(client, broker)
				synctest.Wait()
				broker.Expect(normalEnd)
				broker.Close()
				require.NoError(t, <-result)
			})
		})
	}
}

// TestSpare proves that a large packet does not hold its memory while the connection is idle.
func TestSpare(t *testing.T) {
	t.Parallel()

	assert.Nil(t, spare(make([]byte, spareSize+1)))

	kept := spare(make([]byte, spareSize))
	assert.Empty(t, kept)
	assert.Equal(t, spareSize, cap(kept))
}

// TestTransportLastBatch proves that Disconnect still sends the acknowledgements that wait, but no message.
func TestTransportLastBatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)

		// The writer waits until the broker reads the first message.
		_, err := client.PublishAsync(t.Context(), Message{Topic: "a"})
		require.NoError(t, err)
		synctest.Wait()

		unsent, err := client.PublishAsync(t.Context(), Message{Topic: "b"})
		require.NoError(t, err)
		broker.Send(wire.Packet(0x50, wire.U16(9)))
		synctest.Wait()

		result := start(func() error { return client.Disconnect(t.Context()) })

		synctest.Wait()

		broker.Expect(published(0x30, "a", 0, ""), wire.Packet(0x62, wire.U16(9), []byte{0x92}), normalEnd)
		broker.Close()
		require.NoError(t, <-result)

		_, err = unsent.Wait(t.Context())
		require.ErrorIs(t, err, ErrClosed)
		require.NotErrorIs(t, err, ErrUnconfirmed)
	})
}

// TestTransportEndsWithTheSession proves that the connection ends when the session has an answer that the
// broker does not accept.
func TestTransportEndsWithTheSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, acceptedWith(wire.Property(0x27, wire.U32(3))))

		// The writer finds the problem, since this does not come from the reader.
		synctest.Wait()
		require.ErrorIs(t, client.session.handle(&packet.PubRec{PacketID: 9}), ErrTooLarge)
		broker.Expect(disconnect(0x95))
		broker.ExpectClose()
		<-client.Done()
		require.ErrorIs(t, client.Err(), ErrTooLarge)
	})
}

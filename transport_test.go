// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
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
		transport := client.line.transport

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

// TestTransportWriteFailsAfterTheEnd proves that a write that fails after the end of the connection is decided does not
// replace the reason that a waiting call reports.
func TestTransportWriteFailsAfterTheEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)
		transport := client.line.transport

		synctest.Wait()
		transport.fail(errStub)
		transport.wrote(errSilent)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := client.session.Lapse(ctx)
		require.ErrorIs(t, err, errStub)
		require.NotErrorIs(t, err, errSilent)
	})
}

// TestTransportSendRefusesABadPacket proves that a packet that cannot be written does not reach the
// writer.
func TestTransportSendRefusesABadPacket(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)

		require.ErrorIs(t, client.line.transport.send(&packet.Publish{Topic: "#"}), packet.ErrMalformed)
	})
}

// TestTransportEndedInProgress proves what a call sees between the end of a connection and the moment
// when the client has noticed it. A write that failed before is not the reason.
func TestTransportEndedInProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, _ := opened(t, Config{}, accepted)
		transport := client.line.transport
		transport.wrote(errSilent)
		transport.fail(errStub)

		_, err := client.current()
		require.ErrorIs(t, err, errStub)
		require.NotErrorIs(t, err, errSilent)
		require.EqualError(t, transport.send(new(packet.PingReq)), "connection lost: stub")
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
		client.line.transport.check()
		broker.Expect(normalEnd)
		broker.Close()
		require.NoError(t, <-result)
	})
}

// TestTransportAlarmOrWrite proves that the first one counts when the time of the broker is over and a write fails at
// the same moment. After a failed write the client still gets to the reason of the broker.
func TestTransportAlarmOrWrite(t *testing.T) {
	t.Parallel()

	alarm := func(transport *transport) { transport.checkAlive() }
	write := func(transport *transport) { transport.wrote(errStub) }

	// tests holds the order of the two, and the error of the client.
	tests := map[string]struct {
		// text is the error of the client.
		text string
		// steps holds what happens before the reason of the broker arrives.
		steps []func(transport *transport)
	}{
		"alarm first": {
			"client is closed: connection lost: broker does not react", []func(transport *transport){alarm, write},
		},
		"write first": {
			"client is closed: connection lost: broker ended the connection: Session taken over (0x8E)",
			[]func(transport *transport){write, alarm},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, Config{}, accepted)
				transport := client.line.transport

				time.Sleep(time.Second)
				synctest.Wait()

				transport.mu.Lock()
				transport.keepAlive.pinged, transport.keepAlive.timeout = transport.stream.now(), 0
				transport.mu.Unlock()

				for _, step := range test.steps {
					step(transport)
				}

				broker.Send(disconnect(0x8E))
				<-client.Done()
				require.EqualError(t, client.Err(), test.text)
			})
		})
	}
}

// TestTransportWaitsForTheBroker proves that the client waits no more than a second for a broker that does not close the
// connection after the DISCONNECT packet.
func TestTransportWaitsForTheBroker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{}, accepted)
		begin := time.Now()
		result := start(func() error { return client.Disconnect(t.Context()) })

		broker.Expect(normalEnd)
		require.NoError(t, <-result)
		assert.Equal(t, drainTime, time.Since(begin))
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
			func(client *Client, _ *wire.Broker) { client.line.transport.leave(packet.DisconnectWithWill, nil) },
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

// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestTransportKeepsTheFirstReason proves that what follows the end of a connection does not change its
// reason.
func TestTransportKeepsTheFirstReason(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transport, broker, ended := running(t)

		transport.fail(errStub)
		transport.fail(errSilent)
		transport.Leave(packet.NormalDisconnection, nil)
		broker.ExpectClose()

		reason := <-ended
		require.ErrorIs(t, reason, errStub)
		require.NotErrorIs(t, reason, errSilent)
		require.ErrorIs(t, transport.Outcome(), errStub)
	})
}

// TestTransportWriteFailsAfterTheEnd proves that a write that fails after the end of the connection is decided does not
// replace the reason that a waiting call reports.
func TestTransportWriteFailsAfterTheEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transport, _, _ := running(t)

		synctest.Wait()
		transport.fail(errStub)
		transport.wrote(errSilent)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := transport.session.Lapse(ctx)
		require.ErrorIs(t, err, errStub)
		require.NotErrorIs(t, err, errSilent)
	})
}

// TestTransportCutOff proves that a failed write gives way to the reason of the broker that a read gets.
//
// A read that only finds the connection broken says no more than the write.
func TestTransportCutOff(t *testing.T) {
	t.Parallel()

	refusal := errors.New("status 1008")
	alert := &net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}

	// The cases hold the error of the read, and the reason for the end of the connection.
	for name, test := range map[string]struct{ read, want error }{
		"reason":      {refusal, refusal},
		"TLS alert":   {alert, alert},
		"broken rule": {packet.ErrMalformed, packet.ErrMalformed},
		"end":         {io.EOF, errStub},
		"reset":       {&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, errStub},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				transport, broker, ended := runningOn(t, func(conn net.Conn) net.Conn {
					return &wire.EndingConn{Conn: conn, End: test.read}
				})

				transport.wrote(errStub)
				broker.Close()
				require.ErrorIs(t, <-ended, test.want)
			})
		})
	}
}

// TestTransportSendRefusesABadPacket proves that a packet that cannot be written does not reach the
// writer.
func TestTransportSendRefusesABadPacket(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transport, _, _ := running(t)

		require.ErrorIs(t, transport.send(&packet.Publish{Topic: "#"}), packet.ErrMalformed)
	})
}

// TestTransportEndedInProgress proves what a call sees between the end of a connection and the moment
// when the transport has stopped. A write that failed before is not the reason.
func TestTransportEndedInProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		transport, _, _ := running(t)
		transport.wrote(errSilent)
		transport.fail(errStub)

		err := transport.Reason()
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
		transport, broker, ended := running(t)
		transport.Leave(packet.NormalDisconnection, nil)
		synctest.Wait()
		transport.check()
		broker.Expect(normalEnd)
		broker.Close()
		require.Equal(t, ErrClosed, <-ended)
		require.NoError(t, transport.Outcome())
	})
}

// TestTransportAlarmOrWrite proves that the first one counts when the time of the broker is over and a write fails at
// the same moment. After a failed write the transport still gets to the reason of the broker.
func TestTransportAlarmOrWrite(t *testing.T) {
	t.Parallel()

	alarm := func(transport *Transport) { transport.checkAlive() }
	write := func(transport *Transport) { transport.wrote(errStub) }

	// tests holds the order of the two, and the reason for the end.
	tests := map[string]struct {
		// text is the reason for the end.
		text string
		// steps holds what happens before the reason of the broker arrives.
		steps []func(transport *Transport)
	}{
		"alarm first": {
			"connection lost: broker does not react", []func(transport *Transport){alarm, write},
		},
		"write first": {
			"connection lost: refused: DISCONNECT Session taken over (0x8E)",
			[]func(transport *Transport){write, alarm},
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				transport, broker, ended := running(t)

				time.Sleep(time.Second)
				synctest.Wait()

				transport.mu.Lock()
				transport.keepAlive.pinged, transport.keepAlive.timeout = transport.stream.now(), 0
				transport.mu.Unlock()

				for _, step := range test.steps {
					step(transport)
				}

				broker.Send(disconnect(0x8E))
				require.EqualError(t, <-ended, test.text)
			})
		})
	}
}

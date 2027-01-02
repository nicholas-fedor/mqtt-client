// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// stubAuthenticator fails with the errors that the test wants from its methods.
type stubAuthenticator struct {
	err map[string]error
}

var (
	// errStub is the error of a function that the test supplies.
	errStub = errors.New("stub")
	// errRefused is a refusal by the broker.
	errRefused = errors.New("refused")
)

// The packets of the tests.
var (
	pingReq   = []byte{0xC0, 0}
	normalEnd = []byte{0xE0, 0}
	accepted  = wire.Packet(0x20, []byte{0, 0}, wire.Properties())
	refused   = wire.Packet(0x20, []byte{0, 0x84}, wire.Properties())
)

// Continue answers a challenge.
func (s *stubAuthenticator) Continue(context.Context, []byte) ([]byte, error) {
	return nil, s.err["continue"]
}

// Finish takes the data of the success.
func (s *stubAuthenticator) Finish(context.Context, []byte) error {
	return s.err["finish"]
}

// Method returns the name of the method.
func (s *stubAuthenticator) Method() string {
	return "STUB"
}

// Start returns the first data.
func (s *stubAuthenticator) Start(context.Context) ([]byte, error) {
	return nil, s.err["start"]
}

// disconnect returns the bytes of a 5.0 DISCONNECT packet with a reason code.
func disconnect(code byte) []byte {
	return wire.Packet(0xE0, []byte{code})
}

// refuse returns the error for a refusal by the broker.
func refuse(kind packet.Type, code packet.ReasonCode, _ string, _ *packet.Properties) error {
	return fmt.Errorf("%w: %s %s", errRefused, kind, code)
}

// running returns a transport that runs on a 5.0 connection without a keep alive, the broker, and the reason for the end
// of the connection.
func running(t *testing.T) (*Transport, *wire.Broker, <-chan error) {
	t.Helper()

	return runningOn(t, func(conn net.Conn) net.Conn { return conn })
}

// runningOn does the same as running on a connection that the test can wrap.
func runningOn(t *testing.T, wrap func(conn net.Conn) net.Conn) (*Transport, *wire.Broker, <-chan error) {
	t.Helper()

	opening, err := NewHandshake(&packet.Connect{Version: packet.V5}, 0, nil, refuse)
	require.NoError(t, err)

	network := wire.NewNetwork(t)
	result := start(func() error {
		conn, err := network.Dial(t.Context(), "", "")
		if err != nil {
			return err
		}

		_, err = opening.Run(t.Context(), wrap(conn))

		return err
	})

	broker := network.Accept()
	broker.Receive()
	broker.Send(accepted)
	require.NoError(t, <-result)

	shared := session.New(session.Hooks{Refusal: refuse, Report: func(error) {}}, 1<<20, nil)
	transport := NewTransport(opening, shared, Config{
		Receive:     func(*packet.Publish) error { return nil },
		Terms:       session.Terms{Version: packet.V5},
		PingTimeout: 10 * time.Second,
	})
	t.Cleanup(transport.Close)

	return transport, broker, start(transport.Run)
}

// start makes a call in a goroutine and returns its result later.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}

// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// stubAuthenticator answers each challenge with the challenge in brackets. It notes its calls.
type stubAuthenticator struct {
	err   map[string]error
	calls []string
}

// errStub is the error of a function that the test supplies.
var errStub = errors.New("stub")

// The packets without fields, and those that most connections begin and end with.
var (
	pingReq     = []byte{0xC0, 0}
	pingResp    = []byte{0xD0, 0}
	normalEnd   = []byte{0xE0, 0}
	accepted    = acceptedWith()
	accepted311 = []byte{0x20, 2, 0, 0}
	refusedV5   = []byte{0x20, 3, 0, 0x84, 0}
	refusedV311 = []byte{0x20, 2, 0, 1}
)

// receiveMaximum is the property with the default Receive Maximum of the client.
var receiveMaximum = wire.Property(0x21, wire.U16(256))

// Continue answers a challenge.
func (s *stubAuthenticator) Continue(_ context.Context, challenge []byte) ([]byte, error) {
	return []byte("[" + string(challenge) + "]"), s.note("continue", challenge)
}

// Finish takes the data of the success.
func (s *stubAuthenticator) Finish(_ context.Context, data []byte) error {
	return s.note("finish", data)
}

// Method returns the name of the method.
func (s *stubAuthenticator) Method() string {
	return "STUB"
}

// Start returns the first data.
func (s *stubAuthenticator) Start(context.Context) ([]byte, error) {
	return []byte("first"), s.note("start", nil)
}

// note notes a call and returns the error that the test wants from it.
func (s *stubAuthenticator) note(name string, data []byte) error {
	s.calls = append(s.calls, name+" "+string(data))

	return s.err[name]
}

// auth returns the bytes of an AUTH packet of the stub's method.
func auth(code byte, data string) []byte {
	return wire.Packet(0xF0, []byte{code}, wire.Properties(
		wire.Property(0x15, wire.Data("STUB")), wire.Property(0x16, wire.Data(data)),
	))
}

// connect returns the bytes of a 5.0 CONNECT packet with a clean start and the default limits. The other
// properties come first.
func connect(keepAlive int, clientID string, properties ...[]byte) []byte {
	properties = append(properties, receiveMaximum)

	return wire.Packet(
		0x10, wire.Data("MQTT"), []byte{5, 2}, wire.U16(keepAlive), wire.Properties(properties...), wire.Data(clientID),
	)
}

// connect311 returns the bytes of a 3.1.1 CONNECT packet with a clean session.
func connect311(keepAlive int, clientID string) []byte {
	return wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 2}, wire.U16(keepAlive), wire.Data(clientID))
}

// disconnect returns the bytes of a 5.0 DISCONNECT packet with a reason code.
func disconnect(code byte) []byte {
	return wire.Packet(0xE0, []byte{code})
}

// newClient returns a client that connects to the network, and closes it after the test.
func newClient(t *testing.T, network *wire.Network, config Config) *Client {
	t.Helper()

	config.Dial = network.Dial
	if config.ClientID == "" {
		config.ClientID = "c"
	}

	client, err := New(config)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_ = client.Disconnect(ctx)
		<-client.Done()
	})

	return client
}

// connecting returns a client that is about to connect to the network, and the result of its call.
func connecting(t *testing.T, config Config) (*Client, *wire.Network, <-chan error) {
	t.Helper()

	network := wire.NewNetwork(t)
	client := newClient(t, network, config)

	return client, network, start(func() error { return client.Connect(t.Context()) })
}

// opened returns a client and the broker that has accepted it with the CONNACK packet.
func opened(t *testing.T, config Config, answer []byte) (*Client, *wire.Broker) {
	t.Helper()

	client, network, result := connecting(t, config)

	return client, accept(t, network, result, answer)
}

// accept returns the broker that accepts the client with the CONNACK packet. The result is that of the call
// of Connect.
func accept(t *testing.T, network *wire.Network, result <-chan error, answer []byte) *wire.Broker {
	t.Helper()

	broker := network.Accept()
	broker.Receive()
	broker.Send(answer)
	require.NoError(t, <-result)

	return broker
}

// acceptedIn returns the bytes of a CONNACK packet without properties that accepts the client.
func acceptedIn(version Version) []byte {
	if version == V311 {
		return accepted311
	}

	return accepted
}

// acceptedWith returns the bytes of a CONNACK packet that accepts the client with properties.
func acceptedWith(properties ...[]byte) []byte {
	return wire.Packet(0x20, []byte{0, 0}, wire.Properties(properties...))
}

// published returns the bytes of a 5.0 PUBLISH packet. The first byte holds the flags, and a packet
// identifier of 0 stands for none.
func published(first byte, topic string, id int, payload string, properties ...[]byte) []byte {
	var identifier []byte
	if id != 0 {
		identifier = wire.U16(id)
	}

	return wire.Packet(first, wire.Data(topic), identifier, wire.Properties(properties...), []byte(payload))
}

// ignore is a handler for the tests that do not look at the messages.
func ignore(context.Context, *Delivery) {}

// start makes a call in a goroutine and returns its result later.
func start(call func() error) <-chan error {
	result := make(chan error, 1)

	go func() { result <- call() }()

	return result
}

// assertReason checks that an error is a refusal by the broker with a reason code.
func assertReason(t *testing.T, code ReasonCode, err error) {
	t.Helper()

	refusal, ok := errors.AsType[*ReasonError](err)
	if assert.True(t, ok, "error: %v", err) {
		assert.Equal(t, code, refusal.Code)
	}
}

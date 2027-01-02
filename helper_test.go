// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"errors"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// stubAuthenticator answers each challenge with the challenge in brackets. It notes its calls.
type stubAuthenticator struct {
	err   map[string]error
	calls []string
}

// fragileConn is a connection whose other side can stop reading.
type fragileConn struct {
	net.Conn

	deaf atomic.Bool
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
	resumed     = wire.Packet(0x20, []byte{1, 0}, wire.Properties())
	resumed311  = []byte{0x20, 2, 1, 0}
	refusedV5   = []byte{0x20, 3, 0, 0x84, 0}
	refusedV311 = []byte{0x20, 2, 0, 1}
)

// receiveMaximum is the property with the default Receive Maximum of the client.
var receiveMaximum = wire.Property(0x21, wire.U16(256))

// memory is a store that a test can look into. Its errors are those that the test wants.
type memory struct {
	records           map[string][]byte
	loading, applying error
	mu                sync.Mutex
}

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

// Write fails once the other side is deaf. The client can still read what that side sends.
func (f *fragileConn) Write(data []byte) (int, error) {
	if f.deaf.Load() {
		return 0, errStub
	}

	return f.Conn.Write(data)
}

// deafen makes every later write fail.
func (f *fragileConn) deafen() {
	synctest.Wait()
	f.deaf.Store(true)
}

// Apply changes the records.
func (m *memory) Apply(save map[string][]byte, remove []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.applying != nil {
		return m.applying
	}

	if m.records == nil {
		m.records = map[string][]byte{}
	}

	maps.Copy(m.records, save)

	for _, key := range remove {
		delete(m.records, key)
	}

	return nil
}

// Load returns the records.
func (m *memory) Load() (map[string][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.loading != nil {
		return nil, m.loading
	}

	return maps.Clone(m.records), nil
}

// fail sets the error of each later change, or nil for none.
func (m *memory) fail(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.applying = err
}

// keys returns the keys of the records in order.
func (m *memory) keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Sorted(maps.Keys(m.records))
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

// connectTo returns the bytes of a CONNECT packet for a session that outlives the connection by a minute.
func connectTo(version Version, clientID string) []byte {
	if version == V311 {
		return wire.Packet(0x10, wire.Data("MQTT"), []byte{4, 0}, wire.U16(60), wire.Data(clientID))
	}

	return wire.Packet(
		0x10, wire.Data("MQTT"), []byte{5, 0}, wire.U16(60), wire.Properties(sessionExpiry(60), receiveMaximum),
		wire.Data(clientID),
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

// sessionExpiry returns the Session Expiry Interval property.
func sessionExpiry(seconds uint32) []byte {
	return wire.Property(0x11, wire.U32(seconds))
}

// clientFor returns a client and closes it after the test. Unless the configuration says otherwise, it has the client
// identifier "c", connects to the network and does not connect again.
func clientFor(t *testing.T, network *wire.Network, config Config) *Client {
	t.Helper()

	if config.ClientID == "" {
		config.ClientID = "c"
	}

	return unnamedFor(t, network, config)
}

// unnamedFor returns a client in the same way as clientFor, but without a client identifier.
func unnamedFor(t *testing.T, network *wire.Network, config Config) *Client {
	t.Helper()

	if config.Dial == nil {
		config.Dial = network.Dial
	}

	if config.Retry == nil {
		config.Retry = NoRetry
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
	client := clientFor(t, network, config)

	return client, network, start(func() error { return client.Connect(t.Context()) })
}

// opened returns a client and the broker that has accepted it with the CONNACK packet.
func opened(t *testing.T, config Config, answer []byte) (*Client, *wire.Broker) {
	t.Helper()

	client, network, result := connecting(t, config)

	return client, accept(t, network, result, answer)
}

// fragile returns a client, the broker that has accepted it with the CONNACK packet, and the connection between them.
func fragile(t *testing.T, config Config, answer []byte) (*Client, *wire.Broker, *fragileConn) {
	t.Helper()

	network, conn := wire.NewNetwork(t), new(fragileConn)

	config.Dial = func(ctx context.Context, protocol, address string) (net.Conn, error) {
		dialed, err := network.Dial(ctx, protocol, address)
		if err != nil {
			return nil, err
		}

		conn.Conn = dialed

		return conn, nil
	}

	client := clientFor(t, network, config)
	result := start(func() error { return client.Connect(t.Context()) })

	return client, accept(t, network, result, answer), conn
}

// breakWrite makes a connected client write a packet, which fails.
func breakWrite(t *testing.T, client *Client, conn *fragileConn) {
	t.Helper()

	conn.deafen()
	// The session answers a PUBREC packet for a message that it does not know.
	require.NoError(t, client.session.Handle(&packet.PubRec{PacketID: 9}))
	synctest.Wait()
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

// resumedIn returns the bytes of a CONNACK packet without properties that resumes the session.
func resumedIn(version Version) []byte {
	if version == V311 {
		return resumed311
	}

	return resumed
}

// acceptedWith returns the bytes of a CONNACK packet that accepts the client with properties.
func acceptedWith(properties ...[]byte) []byte {
	return wire.Packet(0x20, []byte{0, 0}, wire.Properties(properties...))
}

// refusedWith returns the bytes of a 5.0 CONNACK packet that refuses the client.
func refusedWith(code byte) []byte {
	return wire.Packet(0x20, []byte{0, code}, wire.Properties())
}

// published returns the bytes of a 5.0 PUBLISH packet. The first byte holds the flags, and a packet
// identifier of 0 stands for none.
func published(first byte, topic string, id int, payload string, properties ...[]byte) []byte {
	return wire.Packet(first, wire.Data(topic), identifier(id), wire.Properties(properties...), []byte(payload))
}

// message311 returns the bytes of a 3.1.1 PUBLISH packet, in the same way as published.
func message311(first byte, topic string, id int, payload string) []byte {
	return wire.Packet(first, wire.Data(topic), identifier(id), []byte(payload))
}

// publishedIn returns the bytes of a PUBLISH packet without properties, in the same way as published.
func publishedIn(version Version, first byte, topic string, id int, payload string) []byte {
	if version == V311 {
		return message311(first, topic, id, payload)
	}

	return published(first, topic, id, payload)
}

// identifier returns the bytes of a packet identifier, or none for 0.
func identifier(id int) []byte {
	if id == 0 {
		return nil
	}

	return wire.U16(id)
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

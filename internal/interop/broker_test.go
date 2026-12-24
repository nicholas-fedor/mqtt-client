// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package interop_test

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/websocket"
)

// broker is a broker in a container.
type broker struct {
	// name is that of its service in the Compose file.
	name string
	// address is where it listens for TCP, and url where it listens for WebSocket. Without an address, the clients
	// use WebSocket.
	address, url string
	// versions holds the versions that it speaks. The client has to choose the first one on its own.
	versions []mqtt.Version
}

// peer is a client with the messages that it receives.
type peer struct {
	*mqtt.Client

	received chan *mqtt.Delivery
}

const (
	// patience is how long a test waits for a message that has to arrive.
	patience = 10 * time.Second
	// silence is how long a test waits for a message that must not arrive.
	silence = 500 * time.Millisecond
)

// compose runs a command for the containers. MQTT_CLIENT_COMPOSE has to be set.
func compose(t *testing.T, arguments ...string) {
	t.Helper()

	command := append(strings.Fields(os.Getenv("MQTT_CLIENT_COMPOSE")), arguments...)

	// The containers are removed after the test, when its context is over.
	output, err := exec.CommandContext(context.WithoutCancel(t.Context()), command[0], command[1:]...).CombinedOutput()
	require.NoError(t, err, "%s", output)
}

// dial opens a connection to the broker.
func (b *broker) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if b.address == "" {
		return websocket.Dialer(b.url, websocket.Options{Header: nil, HTTPClient: nil})(ctx, network, address)
	}

	return new(net.Dialer).DialContext(ctx, network, address)
}

// connect returns a client that is connected to the broker, and disconnects it after the test.
func (b *broker) connect(t *testing.T, config mqtt.Config) *peer {
	t.Helper()

	received := make(chan *mqtt.Delivery, 10_000)

	if config.Dial == nil {
		config.Dial = b.dial
	}

	config.Address = b.address
	config.Handler = mqtt.HandlerFunc(func(_ context.Context, delivery *mqtt.Delivery) { received <- delivery })
	config.OnError = func(err error) { t.Log("reported:", err) }

	client, err := mqtt.New(config)
	require.NoError(t, err)

	require.NoError(t, client.Connect(t.Context()))
	// The context of the test is over by then.
	ctx := context.WithoutCancel(t.Context())
	t.Cleanup(func() { _ = client.Disconnect(ctx) })

	return &peer{Client: client, received: received}
}

// subscribe subscribes to a topic filter.
func (p *peer) subscribe(t *testing.T, subscription mqtt.Subscription) {
	t.Helper()

	_, err := p.Subscribe(t.Context(), subscription)
	require.NoError(t, err)
}

// publish publishes a message.
func (p *peer) publish(t *testing.T, message mqtt.Message) {
	t.Helper()

	_, err := p.Publish(t.Context(), message)
	require.NoError(t, err)
}

// next returns the next message.
func (p *peer) next(t *testing.T) *mqtt.Delivery {
	t.Helper()

	select {
	case delivery := <-p.received:
		return delivery
	case <-time.After(patience):
		require.Fail(t, "no message")

		return nil
	}
}

// quiet checks that no message arrives.
func (p *peer) quiet(t *testing.T) {
	t.Helper()

	select {
	case delivery := <-p.received:
		require.Fail(t, "unexpected message", "%s: %s", delivery.Topic, delivery.Payload)
	case <-time.After(silence):
	}
}

// sessionPresent reports whether the broker resumed the session.
func (p *peer) sessionPresent() bool {
	connection, _ := p.Connection()

	return connection.SessionPresent
}

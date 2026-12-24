// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package interop_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/filestore"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// scenario is a test that every broker has to pass.
type scenario struct {
	// run is the test. The topic belongs to it alone.
	run func(t *testing.T, broker *broker, version mqtt.Version, topic string)
	// name is the name of the test.
	name string
	// host tells whether the test needs what a browser does not have. That is files, programs and the network
	// connection below WebSocket.
	host bool
}

// TestBrokers runs the scenarios against each broker, in each version that it speaks.
func TestBrokers(t *testing.T) {
	t.Parallel()

	if os.Getenv("MQTT_CLIENT_COMPOSE") == "" {
		t.Skip("MQTT_CLIENT_COMPOSE does not name the command for Compose files")
	}

	if runtime.GOOS == "js" {
		t.Skip("a browser cannot start containers, and TestBrowser runs there instead")
	}

	// A broker that fails to start leaves a container too.
	t.Cleanup(func() { compose(t, "down", "--volumes") })

	for _, broker := range []*broker{
		{
			name: "mosquitto", address: "127.0.0.1:18831", url: "ws://127.0.0.1:18832/mqtt",
			versions: []mqtt.Version{mqtt.V5, mqtt.V311},
		},
		{
			name: "emqx", address: "127.0.0.1:18841", url: "ws://127.0.0.1:18842/mqtt",
			versions: []mqtt.Version{mqtt.V5, mqtt.V311},
		},
		{
			name: "nats", address: "127.0.0.1:18851", url: "ws://127.0.0.1:18852/mqtt",
			versions: []mqtt.Version{mqtt.V311},
		},
	} {
		t.Run(broker.name, func(t *testing.T) {
			t.Parallel()
			compose(t, "up", "--detach", broker.name)

			connection, _ := broker.connect(t, mqtt.Config{}).Connection()
			require.Equal(t, broker.versions[0], connection.Version)

			for _, version := range broker.versions {
				for _, scenario := range scenarios() {
					t.Run(version.String()+"/"+scenario.name, func(t *testing.T) {
						scenario.run(t, broker, version, "interop/"+rand.Text())
					})
				}
			}
		})
	}
}

// scenarios returns the tests.
func scenarios() []scenario {
	return []scenario{
		{name: "TCP", run: deliver, host: true},
		{name: "WebSocket", run: func(t *testing.T, target *broker, version mqtt.Version, topic string) {
			t.Helper()
			deliver(t, &broker{name: target.name, address: "", url: target.url, versions: nil}, version, topic)
		}, host: false},
		{name: "browser", run: browse, host: true},
		{name: "retained", run: retain, host: false},
		{name: "order", run: order, host: false},
		{name: "will", run: will, host: true},
		{name: "session", run: resume, host: true},
		{name: "takeover", run: takeOver, host: false},
		{name: "options of 5.0", run: extend, host: false},
		{name: "restart", run: restart, host: true},
	}
}

// deliver proves that messages of every QoS and of all kinds of sizes arrive as they were sent.
func deliver(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	client := broker.connect(t, mqtt.Config{Version: version})
	client.subscribe(t, mqtt.Subscription{Filter: topic, QoS: mqtt.ExactlyOnce})

	for _, size := range []int{0, 1, 127, 128, 70_000, 900_000} {
		for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
			payload := bytes.Repeat([]byte{'x'}, size)
			client.publish(t, mqtt.Message{Topic: topic, Payload: payload, QoS: qos})

			delivery := client.next(t)
			assert.Equal(t, qos, delivery.QoS)
			require.True(t, bytes.Equal(payload, delivery.Payload), "%d bytes of %d", len(delivery.Payload), size)
		}
	}
}

// retain proves that a new subscription gets the retained message.
func retain(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	client := broker.connect(t, mqtt.Config{Version: version})
	client.publish(t, mqtt.Message{Topic: topic, Payload: []byte("kept"), QoS: mqtt.AtLeastOnce, Retain: true})
	client.subscribe(t, mqtt.Subscription{Filter: topic + "/#", QoS: mqtt.AtLeastOnce})

	delivery := client.next(t)
	assert.True(t, delivery.Retain)
	assert.Equal(t, "kept", string(delivery.Payload))

	client.publish(t, mqtt.Message{Topic: topic, Payload: nil, QoS: mqtt.AtLeastOnce, Retain: true})
}

// order proves that many messages at once arrive in their order, and that none is lost.
func order(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	client := broker.connect(t, mqtt.Config{Version: version})

	for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		levels := topic + "/" + strconv.Itoa(int(qos))
		client.subscribe(t, mqtt.Subscription{Filter: levels, QoS: qos})

		for number := range 1000 {
			_, err := client.PublishAsync(t.Context(), mqtt.Message{
				Topic: levels, Payload: []byte(strconv.Itoa(number)), QoS: qos,
			})
			require.NoError(t, err)
		}

		for number := range 1000 {
			require.Equal(t, strconv.Itoa(number), string(client.next(t).Payload), "%s", qos)
		}
	}
}

// will proves that the broker publishes the will only when the client does not leave in good order.
func will(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	watcher := broker.connect(t, mqtt.Config{Version: version})
	watcher.subscribe(t, mqtt.Subscription{Filter: topic, QoS: mqtt.AtLeastOnce})

	var network net.Conn

	config := mqtt.Config{
		Version: version, Will: &mqtt.Will{Topic: topic, Payload: []byte("gone"), QoS: mqtt.AtLeastOnce},
		Retry: mqtt.NoRetry,
		Dial: func(ctx context.Context, protocol, address string) (net.Conn, error) {
			connection, err := broker.dial(ctx, protocol, address)
			if err != nil {
				return nil, err
			}

			network = connection

			return connection, nil
		},
	}

	require.NoError(t, broker.connect(t, config).Disconnect(t.Context()))
	watcher.quiet(t)

	lost := broker.connect(t, config)

	require.NoError(t, network.Close())
	<-lost.Done()
	assert.Equal(t, "gone", string(watcher.next(t).Payload))
}

// resume proves that a session on disk goes on after a restart of the program, and that nothing is left once it has
// ended.
func resume(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	directory := t.TempDir()
	open := func() (*peer, *filestore.Store) {
		store, err := filestore.Open(directory)
		require.NoError(t, err)

		return broker.connect(t, mqtt.Config{Version: version, SessionExpiry: time.Hour, Store: store}), store
	}

	client, store := open()
	assert.False(t, client.sessionPresent())
	client.subscribe(t, mqtt.Subscription{Filter: topic, QoS: mqtt.ExactlyOnce})
	require.NoError(t, client.Disconnect(t.Context()))
	require.NoError(t, store.Close())

	other := broker.connect(t, mqtt.Config{Version: version})
	other.publish(t, mqtt.Message{Topic: topic, Payload: []byte("1"), QoS: mqtt.AtLeastOnce})
	other.publish(t, mqtt.Message{Topic: topic, Payload: []byte("2"), QoS: mqtt.ExactlyOnce})

	client, store = open()
	assert.True(t, client.sessionPresent())
	assert.ElementsMatch(t, []string{"1", "2"}, []string{
		string(client.next(t).Payload), string(client.next(t).Payload),
	})
	client.quiet(t)
	require.NoError(t, client.EndSession(t.Context()))
	require.NoError(t, store.Close())

	client, store = open()
	assert.False(t, client.sessionPresent())
	require.NoError(t, client.EndSession(t.Context()))
	require.NoError(t, store.Close())
}

// takeOver proves that a client learns that another one has taken its place.
func takeOver(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	config := mqtt.Config{Version: version, ClientID: strings.ReplaceAll(topic, "/", "")[:23]}
	if version == mqtt.V311 {
		// The broker does not say why it closes the connection, so the two would throw each other off in turn.
		config.Retry = mqtt.NoRetry
	}

	first := broker.connect(t, config)
	second := broker.connect(t, config)

	<-first.Done()

	if version == mqtt.V5 {
		refusal, ok := errors.AsType[*mqtt.ReasonError](first.Err())
		require.True(t, ok)
		assert.Equal(t, packet.SessionTakenOver, refusal.Code)
	}

	require.NoError(t, second.Disconnect(t.Context()))
}

// extend proves that the options of 5.0 reach the broker and other clients.
func extend(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	if version != mqtt.V5 {
		t.Skip("3.1.1 has none of them")
	}

	config := mqtt.Config{Version: version, InboundTopicAliases: 5, OutboundTopicAliases: 5}
	sender, worker := broker.connect(t, config), broker.connect(t, config)

	sender.subscribe(t, mqtt.Subscription{Filter: topic, QoS: mqtt.AtLeastOnce, NoLocal: true})
	worker.subscribe(t, mqtt.Subscription{Filter: "$share/group/" + topic, QoS: mqtt.AtLeastOnce})

	message := mqtt.Message{
		Topic: topic, Payload: []byte("x"), QoS: mqtt.AtLeastOnce, ContentType: "text/plain", ResponseTopic: "answers",
		CorrelationData: []byte{1, 2}, Expiry: time.Minute, UserProperties: []mqtt.UserProperty{{Key: "a", Value: "b"}},
	}

	// The topic becomes a number after the first message.
	for range 3 {
		sender.publish(t, message)

		delivery := worker.next(t)
		assert.Equal(t, topic, delivery.Topic)
		assert.Equal(t, message.ContentType, delivery.ContentType)
		assert.Equal(t, message.ResponseTopic, delivery.ResponseTopic)
		assert.Equal(t, message.CorrelationData, delivery.CorrelationData)
		assert.Equal(t, message.UserProperties, delivery.UserProperties)
	}

	sender.quiet(t)
}

// restart proves that the client gets over a restart of the broker while it publishes. Each message has an outcome,
// and the subscription is there afterwards.
func restart(t *testing.T, broker *broker, version mqtt.Version, topic string) {
	t.Helper()

	connected := make(chan struct{}, 10)
	client := broker.connect(t, mqtt.Config{
		Version: version, SessionExpiry: time.Hour,
		OnConnect: func(mqtt.Connection) { connected <- struct{}{} },
	})
	client.subscribe(t, mqtt.Subscription{Filter: topic, QoS: mqtt.AtLeastOnce})
	<-connected

	var (
		group sync.WaitGroup
		over  atomic.Bool
	)

	for range 8 {
		group.Go(func() {
			for !over.Load() {
				_, err := client.Publish(t.Context(), mqtt.Message{Topic: topic, Payload: []byte("load"), QoS: mqtt.AtLeastOnce})
				if err != nil && !errors.Is(err, mqtt.ErrUnconfirmed) {
					t.Error(err)
				}

				time.Sleep(time.Millisecond)
			}
		})
	}

	compose(t, "restart", "--timeout", "5", broker.name)
	<-connected
	over.Store(true)
	group.Wait()

	client.publish(t, mqtt.Message{Topic: topic, Payload: []byte("last"), QoS: mqtt.AtLeastOnce})

	for string(client.next(t).Payload) != "last" {
	}

	require.NoError(t, client.EndSession(t.Context()))
}

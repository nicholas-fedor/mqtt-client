// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/mqtttest"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// connect connects a client to a broker until the end of the test.
func connect(t *testing.T, config mqtt.Config) *mqtt.Client {
	t.Helper()

	client, err := mqtt.New(config)
	require.NoError(t, err)
	require.NoError(t, client.Connect(t.Context()))
	t.Cleanup(func() { assert.NoError(t, client.Disconnect(context.WithoutCancel(t.Context()))) })

	return client
}

// TestExamples runs the tests that the examples show.
func TestExamples(t *testing.T) {
	t.Parallel()

	t.Run("NewBroker", testReport)
	t.Run("Broker, answer", testRefusal)
}

// TestPublish proves that a test finds the messages of a client, in both versions and at each QoS.
func TestPublish(t *testing.T) {
	t.Parallel()

	for _, version := range []packet.Version{packet.V311, packet.V5} {
		t.Run(version.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker := mqtttest.NewBroker(t)
				broker.Version = version
				client := connect(t, mqtt.Config{Dial: broker.Dial, Address: "broker.example.com"})

				for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
					_, err := client.Publish(t.Context(), mqtt.Message{
						Topic: "home/door", Payload: []byte(qos.String()), QoS: qos,
					})
					require.NoError(t, err)
				}

				messages := broker.Conns()[0].Received[*packet.Publish]()
				require.Len(t, messages, 3)

				for index, message := range messages {
					assert.Equal(t, "home/door", message.Topic)
					assert.Equal(t, packet.QoS(index), message.QoS)
					assert.Equal(t, message.QoS.String(), string(message.Payload))
				}
			})
		})
	}
}

// TestSubscribe proves that a test can send messages to a subscriber at each QoS, and that the subscriber
// acknowledges them.
func TestSubscribe(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var payloads []string

		broker := mqtttest.NewBroker(t)
		client := connect(t, mqtt.Config{
			Dial: broker.Dial,
			Handler: mqtt.HandlerFunc(func(_ context.Context, delivery *mqtt.Delivery) {
				payloads = append(payloads, string(delivery.Payload))
			}),
		})

		results, err := client.Subscribe(t.Context(), mqtt.Subscription{Filter: "home/#", QoS: mqtt.ExactlyOnce})
		require.NoError(t, err)
		assert.Equal(t, packet.GrantedQoS2, results[0].Code)

		conn := broker.Conns()[0]
		conn.Send(
			&packet.Publish{Topic: "home/door", Payload: []byte("0")},
			&packet.Publish{Topic: "home/door", Payload: []byte("1"), QoS: packet.AtLeastOnce, PacketID: 1},
			&packet.Publish{Topic: "home/door", Payload: []byte("2"), QoS: packet.ExactlyOnce, PacketID: 2},
		)
		synctest.Wait()

		assert.Equal(t, []string{"0", "1", "2"}, payloads)
		assert.Len(t, conn.Received[*packet.PubAck](), 1)
		assert.Len(t, conn.Received[*packet.PubComp](), 1)

		_, err = client.Unsubscribe(t.Context(), "home/#")
		require.NoError(t, err)
	})
}

// TestAnswer proves that a test can refuse one message and accept the others.
func TestAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := mqtttest.NewBroker(t)
		broker.Answer = func(conn *mqtttest.Conn, received packet.Packet) {
			if message, ok := received.(*packet.Publish); ok && message.Topic == "secret" {
				conn.Send(&packet.PubAck{PacketID: message.PacketID, ReasonCode: packet.NotAuthorized})

				return
			}

			conn.Accept(received)
		}

		client := connect(t, mqtt.Config{Dial: broker.Dial})

		_, err := client.Publish(t.Context(), mqtt.Message{Topic: "secret", QoS: mqtt.AtLeastOnce})
		refusal, ok := errors.AsType[*mqtt.ReasonError](err)
		require.True(t, ok)
		assert.Equal(t, packet.NotAuthorized, refusal.Code)

		_, err = client.Publish(t.Context(), mqtt.Message{Topic: "public", QoS: mqtt.AtLeastOnce})
		require.NoError(t, err)
	})
}

// TestReconnect proves that a test can lose a connection, and finds the next one of the client.
func TestReconnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := mqtttest.NewBroker(t)
		client := connect(t, mqtt.Config{Dial: broker.Dial})

		broker.Conns()[0].Close()
		synctest.Wait()

		_, err := client.Publish(t.Context(), mqtt.Message{Topic: "home/door", QoS: mqtt.AtLeastOnce})
		require.NoError(t, err)

		conns := broker.Conns()
		require.Len(t, conns, 2)
		assert.Empty(t, conns[0].Received[*packet.Publish]())
		assert.Len(t, conns[1].Received[*packet.Publish](), 1)
	})
}

// TestHang proves that a broker can leave a client without an answer until the end of the test.
func TestHang(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := mqtttest.NewBroker(t)
		broker.Answer = func(*mqtttest.Conn, packet.Packet) { <-t.Context().Done() }

		client, err := mqtt.New(mqtt.Config{Dial: broker.Dial})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		require.ErrorIs(t, client.Connect(ctx), context.DeadlineExceeded)
		assert.Len(t, broker.Conns()[0].Received[*packet.Connect](), 1)
	})
}

// TestListen proves that a test without a bubble finds a message at QoS 0 when the broker is done with the client.
func TestListen(t *testing.T) {
	t.Parallel()

	broker := mqtttest.NewBroker(t)

	client, err := mqtt.New(mqtt.Config{Address: broker.Listen()})
	require.NoError(t, err)
	require.NoError(t, client.Connect(t.Context()))

	_, err = client.Publish(t.Context(), mqtt.Message{Topic: "home/door"})
	require.NoError(t, err)
	require.NoError(t, client.Disconnect(t.Context()))

	conn := broker.Conns()[0]
	<-conn.Done()
	assert.Len(t, conn.Received[*packet.Publish](), 1)
}

// secure returns the settings for TLS of a broker and its client. The certificate is that of the HTTP servers for
// tests.
func secure(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()

	server := httptest.NewTestServer(t, nil)
	server.StartTLS()

	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())

	return &tls.Config{Certificates: server.TLS.Certificates, MinVersion: tls.VersionTLS13},
		&tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS13}
}

// enter returns a client that has sent its CONNECT packet over TLS and has read nothing since.
func enter(t *testing.T, broker *mqtttest.Broker, secured *tls.Config) *tls.Conn {
	t.Helper()

	conn, err := broker.Dial(t.Context(), "tcp", "")
	require.NoError(t, err)

	hello, err := packet.Append(nil, packet.V5, &packet.Connect{Version: packet.V5, ClientID: "id"})
	require.NoError(t, err)

	client := tls.Client(conn, secured)
	_, err = client.Write(hello)
	require.NoError(t, err)

	return client
}

// TestTLS proves that a client connects with TLS, in memory and over a port.
func TestTLS(t *testing.T) {
	t.Parallel()

	broker := mqtttest.NewBroker(t)

	var secured *tls.Config

	broker.TLS, secured = secure(t)

	connect(t, mqtt.Config{Dial: broker.Dial, TLS: secured})
	connect(t, mqtt.Config{Address: broker.Listen(), TLS: secured})
	assert.Len(t, broker.Conns(), 2)
}

// TestTLSCertificate proves that a client with a certificate does not wait for the broker, although TLS 1.3 lets the
// client write its CONNECT packet before the broker has finished the handshake.
func TestTLSCertificate(t *testing.T) {
	t.Parallel()

	served, secured := secure(t)
	secured.Certificates = served.Certificates
	// With a cache the client gets session tickets.
	secured.ClientSessionCache = tls.NewLRUClientSessionCache(0)

	// Each case has what the broker does with the certificate, and the error of the client.
	for name, test := range map[string]struct {
		// want is a part of the error, or empty for none.
		want string
		// auth is the setting of the broker.
		auth tls.ClientAuthType
	}{
		"accepted": {"", tls.RequireAnyClientCert},
		"refused":  {"remote error: tls: ", tls.RequireAndVerifyClientCert},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker := mqtttest.NewBroker(t)
				broker.TLS = served.Clone()
				broker.TLS.ClientAuth = test.auth

				client, err := mqtt.New(mqtt.Config{Dial: broker.Dial, TLS: secured})
				require.NoError(t, err)

				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()

				begin := time.Now()
				err = client.Connect(ctx)

				assert.Zero(t, time.Since(begin))

				if test.want != "" {
					require.ErrorContains(t, err, test.want)

					return
				}

				require.NoError(t, err)
				require.NoError(t, client.Disconnect(ctx))
			})
		})
	}
}

// TestTLSClose proves that a client gets what the broker sent before it closed the connection, however late the client
// reads it. TLS itself allows no more time for writing after it has closed.
func TestTLSClose(t *testing.T) {
	t.Parallel()

	served, secured := secure(t)

	synctest.Test(t, func(t *testing.T) {
		broker := mqtttest.NewBroker(t)
		broker.TLS = served
		broker.Answer = func(conn *mqtttest.Conn, received packet.Packet) {
			conn.Accept(received)
			conn.Close()
		}

		reader := packet.NewReader(enter(t, broker, secured), packet.V5, 0)

		time.Sleep(time.Minute)

		received, err := reader.Read()
		require.NoError(t, err)
		assert.Equal(t, packet.TypeConnAck, received.Type())
		_, err = reader.Read()
		require.ErrorIs(t, err, io.EOF)
	})
}

// TestTLSBroken proves that a client which sends a broken record can go on writing, although TLS answers with an alert
// that the client does not read.
func TestTLSBroken(t *testing.T) {
	t.Parallel()

	served, secured := secure(t)

	synctest.Test(t, func(t *testing.T) {
		broker := mqtttest.NewBroker(t)
		broker.TLS = served

		near, far := net.Pipe()
		conn := broker.Serve(far)

		require.NoError(t, tls.Client(near, secured).HandshakeContext(t.Context()))

		// The record has the type of application data and 32 bytes that nobody has encrypted.
		broken := append([]byte{23, 3, 3, 0, 32}, make([]byte, 32)...)
		_, err := near.Write(broken)
		require.NoError(t, err)
		<-conn.Done()
		_, err = near.Write(broken)
		require.NoError(t, err)
	})
}

// TestTLSEnd proves that nobody waits for the other side to say goodbye. TLS itself would wait 5 seconds in each case.
func TestTLSEnd(t *testing.T) {
	t.Parallel()

	served, secured := secure(t)

	// Each case has the way in which a client that does not read leaves.
	for name, leave := range map[string]func(t *testing.T, client *tls.Conn){
		"end of the test": func(*testing.T, *tls.Conn) {},
		"end of the client": func(t *testing.T, client *tls.Conn) {
			t.Helper()

			farewell, err := packet.Append(nil, packet.V5, &packet.Disconnect{})
			require.NoError(t, err)
			_, err = client.Write(farewell)
			require.NoError(t, err)
			require.NoError(t, client.Close())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()

				t.Cleanup(func() { assert.Zero(t, time.Since(begin)) })

				broker := mqtttest.NewBroker(t)
				broker.TLS = served

				client := enter(t, broker, secured)
				_, err := packet.NewReader(client, packet.V5, 0).Read()
				require.NoError(t, err)
				synctest.Wait()

				leave(t, client)
			})
		})
	}
}

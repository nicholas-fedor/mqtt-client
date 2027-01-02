// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// serverBusy is a refusal that can pass.
var serverBusy = refusedWith(0x89)

// stubError is an error of a dial function that says whether it is permanent.
type stubError bool

// Error describes the error.
func (p stubError) Error() string { return "stub" }

// Permanent reports whether the error is permanent.
func (p stubError) Permanent() bool { return bool(p) }

// record notes what happens to a client.
type record struct {
	// events holds the calls of the hooks.
	events []string
	// failures holds the calls of Retry, which run beside the hooks.
	failures []string
	mu       sync.Mutex
}

// addf notes a call.
func (r *record) addf(calls *[]string, format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	*calls = append(*calls, fmt.Sprintf(format, args...))
}

// all returns the calls of the hooks and those of Retry, once nothing else happens.
func (r *record) all() (events, failures []string) {
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.events, r.failures
}

// watching returns a configuration that notes every event. The client waits a second before each attempt.
func (r *record) watching(config Config) Config {
	config.OnConnect = func(connection Connection) { r.addf(&r.events, "present: %t", connection.SessionPresent) }
	config.OnDisconnect = func(reason error) { r.addf(&r.events, "lost: %v", reason) }
	config.OnError = func(err error) { r.addf(&r.events, "error: %v", err) }
	config.Retry = func(failures int, err error) (time.Duration, bool) {
		r.addf(&r.failures, "%d: %v", failures, err)

		return time.Second, true
	}

	return config
}

// failing returns a dial function that fails some times and then connects to the network.
func failing(network *wire.Network, times int) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, protocol, address string) (net.Conn, error) {
		if times > 0 {
			times--

			return nil, errStub
		}

		return network.Dial(ctx, protocol, address)
	}
}

// failingAt returns a dial function of which one call fails, counted from 1. None fails when the error is nil.
func failingAt(
	network *wire.Network, call int64, failure error,
) func(context.Context, string, string) (net.Conn, error) {
	var dials atomic.Int64

	return func(ctx context.Context, protocol, address string) (net.Conn, error) {
		if dials.Add(1) == call && failure != nil {
			return nil, failure
		}

		return network.Dial(ctx, protocol, address)
	}
}

// TestConnectTriesAgain proves that Connect tries again after an error that can pass, and that the
// application learns of each failure.
func TestConnectTriesAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events := new(record)
		network := wire.NewNetwork(t)
		client := clientFor(t, network, events.watching(Config{Dial: failing(network, 2)}))
		begin := time.Now()
		result := start(func() error { return client.Connect(t.Context()) })

		broker := network.Accept()
		assert.Equal(t, 2*time.Second, time.Since(begin))
		broker.Receive()
		broker.Send(serverBusy)
		broker.ExpectClose()

		broker = network.Accept()
		broker.Receive()
		broker.Close()
		accept(t, network, result, accepted)
		assert.Equal(t, 4*time.Second, time.Since(begin))

		refused := "opening the connection: stub"
		busy := "broker refused the connection: Server busy (0x89)"
		hungUp := "waiting for the CONNACK packet: broker closed the connection"

		calls, failures := events.all()
		assert.Equal(t, []string{
			"error: " + refused, "error: " + refused, "error: " + busy, "error: " + hungUp, "present: false",
		}, calls)
		assert.Equal(t, []string{"1: " + refused, "2: " + refused, "3: " + busy, "4: " + hungUp}, failures)
	})
}

// TestConnectGivesUp proves that some errors end Connect at once, and that nothing is left running then.
func TestConnectGivesUp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want       error
		name, text string
		answer     []byte
		config     Config
	}{
		{
			packet.ErrMalformed, "HTTP", "server does not speak MQTT: malformed packet: reserved flags are set in PUBACK",
			[]byte("HTTP/1.1 400 Bad Request"),
			Config{},
		},
		{
			packet.ErrMalformed,
			"a single byte",
			"server does not speak MQTT: malformed packet: reserved flags are set in PUBACK",
			[]byte("H"),
			Config{},
		},
		{
			io.ErrUnexpectedEOF, "greeting like the start of a packet",
			"server does not speak MQTT: reading PUBLISH: unexpected EOF", []byte("220 a"),
			Config{},
		},
		{
			packet.ErrMalformed, "TLS alert", "broker expects TLS: malformed packet: TLS alert",
			[]byte("\x15\x03\x03\x00\x02\x02\x0a"),
			Config{},
		},
		{nil, "refusal", "broker refused the connection: Bad User Name or Password (0x86)", refusedWith(0x86), Config{}},
		{
			errStub, "credentials", "credentials: stub", nil,
			Config{Credentials: func(context.Context) (Credentials, error) { return Credentials{}, errStub }},
		},
		{
			errStub, "authenticator", "authentication: stub", nil,
			Config{Authenticator: &stubAuthenticator{err: map[string]error{"start": errStub}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				events := new(record)
				_, network, result := connecting(t, events.watching(test.config))

				if test.answer != nil {
					broker := network.Accept()
					broker.Receive()
					broker.Send(test.answer)
				}

				err := <-result
				require.EqualError(t, err, test.text)
				assert.LessOrEqual(t, time.Since(begin), time.Second, "a broker that does not read takes up a second")

				if test.want != nil {
					require.ErrorIs(t, err, test.want)
				}

				calls, failures := events.all()
				assert.Empty(t, calls)
				assert.Empty(t, failures)
			})
		})
	}
}

// TestConnectEndsWithItsContext proves that the error of a call that gives up has the last failure, and that
// Connect can be called again.
func TestConnectEndsWithItsContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events := new(record)
		network := wire.NewNetwork(t)
		client := clientFor(t, network, events.watching(Config{Dial: failing(network, 3)}))

		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()

		err := client.Connect(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, errStub)

		accept(t, network, start(func() error { return client.Connect(t.Context()) }), accepted)

		_, failures := events.all()
		assert.Equal(t, "1: opening the connection: stub", failures[2], "the failures of the first call do not count")
	})
}

// TestConnectOnce proves that Connect makes one attempt with NoRetry, and that only the call reports it.
func TestConnectOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, nil, Config{Dial: failing(nil, 1), OnError: func(err error) { t.Error(err) }})

		require.ErrorIs(t, client.Connect(t.Context()), errStub)
		synctest.Wait()
	})
}

// TestReconnect proves that the client connects again after it has lost the connection. A call of Connect
// waits for that, and so does a message.
func TestReconnect(t *testing.T) {
	t.Parallel()

	for name, version := range map[string]Version{"5.0": V5, "3.1.1": V311} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				events := new(record)
				client, network, result := connecting(t, events.watching(Config{Version: version}))
				broker := accept(t, network, result, acceptedIn(version))

				broker.Close()
				synctest.Wait()

				_, connected := client.Connection()
				assert.False(t, connected)

				result = start(func() error { return client.Connect(t.Context()) })
				sent := publishing(t.Context(), client, Message{Topic: "t"})

				broker = accept(t, network, result, acceptedIn(version))
				broker.Receive()
				require.NoError(t, <-sent)
				require.NoError(t, client.Connect(t.Context()))

				reason := "connection lost: broker closed the connection"
				calls, failures := events.all()
				assert.Equal(t, []string{"present: false", "lost: " + reason, "present: false"}, calls)
				assert.Equal(t, []string{"1: " + reason}, failures)
			})
		})
	}
}

// TestReconnectCountsShortConnections proves that a connection that is lost within a minute counts as another
// failure in a row, and that a longer one ends the row.
func TestReconnectCountsShortConnections(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var counts []int

		_, network, result := connecting(t, Config{
			KeepAlive: NoKeepAlive,
			Retry: func(failures int, _ error) (time.Duration, bool) {
				counts = append(counts, failures)

				return 0, true
			},
		})

		broker := accept(t, network, result, accepted)

		for _, lifetime := range []time.Duration{0, 59 * time.Second, time.Minute, 0} {
			time.Sleep(lifetime)
			broker.Close()

			broker = network.Accept()
			broker.Receive()
			broker.Send(accepted)
		}

		synctest.Wait()
		assert.Equal(t, []int{1, 2, 1, 2}, counts)
	})
}

// TestReconnectAfterARefusal proves that a refusal does not stop a client that the broker has accepted before.
func TestReconnectAfterARefusal(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events := new(record)
		_, network, result := connecting(t, events.watching(Config{}))

		accept(t, network, result, accepted).Close()

		broker := network.Accept()
		broker.Receive()
		broker.Send(refusedWith(0x87))
		broker.ExpectClose()

		broker = network.Accept()
		broker.Receive()
		broker.Send(accepted)

		refusal := "broker refused the connection: Not authorized (0x87)"
		calls, failures := events.all()
		assert.Equal(t, []string{"error: " + refusal, "present: false"}, calls[2:])
		assert.Equal(t, "2: "+refusal, failures[1])
	})
}

// TestReconnectAfterAPermanentError proves that a permanent error of the dial function does not stop a client that the
// broker has accepted before. Retry gets the error.
func TestReconnectAfterAPermanentError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		events, network := new(record), wire.NewNetwork(t)
		client := clientFor(t, network, events.watching(Config{
			Dial: failingAt(network, 2, stubError(true)),
		}))

		result := start(func() error { return client.Connect(t.Context()) })
		accept(t, network, result, accepted).Close()

		broker := network.Accept()
		broker.Receive()
		broker.Send(accepted)

		calls, failures := events.all()
		assert.Equal(t, "present: false", calls[len(calls)-1])
		require.Len(t, failures, 2)
		assert.Contains(t, failures[1], "stub")
	})
}

// TestReconnectWhileTemporary proves what a Retry function gets from IsTemporary. The client comes back after a
// DISCONNECT packet with Not authorized and after a busy broker. A failure that needs someone to act stops it.
func TestReconnectWhileTemporary(t *testing.T) {
	t.Parallel()

	// The error of the last dial is nil when the broker refuses the login.
	for name, final := range map[string]error{
		"refused login":        nil,
		"permanent dial error": stubError(true),
		"bad certificate":      &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				network := wire.NewNetwork(t)
				client := clientFor(t, network, Config{
					Retry: func(_ int, err error) (time.Duration, bool) { return time.Second, IsTemporary(err) },
					Dial:  failingAt(network, 4, final),
				})

				result := start(func() error { return client.Connect(t.Context()) })
				accept(t, network, result, accepted).Send(disconnect(0x87))

				broker := network.Accept()
				broker.Receive()
				broker.Send(serverBusy)

				broker = network.Accept()
				broker.Receive()
				broker.Send(accepted)
				broker.Close()

				if final == nil {
					broker = network.Accept()
					broker.Receive()
					broker.Send(refusedWith(0x87))
				}

				<-client.Done()
				require.ErrorIs(t, client.Err(), ErrClosed)
				assert.False(t, IsTemporary(client.Err()))
			})
		})
	}
}

// TestReconnectStops proves what stops the client for good. A client whose session another one has taken over
// must not take it back.
func TestReconnectStops(t *testing.T) {
	t.Parallel()

	t.Run("taken over", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			events := new(record)
			client, network, result := connecting(t, events.watching(Config{}))

			accept(t, network, result, accepted).Send(disconnect(0x8E))
			<-client.Done()
			assertReason(t, packet.SessionTakenOver, client.Err())

			calls, failures := events.all()
			assert.Len(t, calls, 2)
			assert.Empty(t, failures)
		})
	})

	t.Run("Retry", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			client, network, result := connecting(t, Config{
				Retry: func(failures int, _ error) (time.Duration, bool) { return 0, failures < 2 },
			})

			accept(t, network, result, accepted).Close()
			network.Accept().Close()
			<-client.Done()
			require.ErrorIs(t, client.Err(), ErrClosed)
			require.ErrorContains(t, client.Err(), "CONNACK")
		})
	})
}

// TestReconnectEnds proves that Disconnect ends a client that waits for its next attempt or is at it.
func TestReconnectEnds(t *testing.T) {
	t.Parallel()

	for name, attempt := range map[string]bool{"during the wait": false, "during the attempt": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				events := new(record)
				client, network, result := connecting(t, events.watching(Config{}))

				accept(t, network, result, accepted).Close()

				if attempt {
					broker := network.Accept()
					broker.Receive()

					go broker.Expect(normalEnd)
				}

				synctest.Wait()

				waiting := start(func() error { return client.Connect(t.Context()) })

				synctest.Wait()
				require.NoError(t, client.Disconnect(t.Context()))
				assert.Equal(t, ErrClosed, <-waiting)

				calls, failures := events.all()
				assert.Len(t, calls, 2, "the end of the attempt is not an error")
				assert.Len(t, failures, 1)
			})
		})
	}
}

// TestReconnectCallsTellWhy proves that a call that gives up without a connection tells why there is none.
func TestReconnectCallsTellWhy(t *testing.T) {
	t.Parallel()

	calls := map[string]func(ctx context.Context, client *Client) error{
		"Connect": func(ctx context.Context, client *Client) error { return client.Connect(ctx) },
		"Publish": func(ctx context.Context, client *Client) error {
			_, err := client.Publish(ctx, Message{Topic: "t"})

			return err
		},
		"Wait": func(ctx context.Context, client *Client) error {
			publication, err := client.PublishAsync(ctx, Message{Topic: "t"})
			if err == nil {
				_, err = publication.Wait(ctx)
			}

			return err
		},
		"Subscribe": func(ctx context.Context, client *Client) error {
			_, err := client.Subscribe(ctx, Subscription{Filter: "t"})

			return err
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, network, result := connecting(t, Config{
					Handler: HandlerFunc(ignore), Retry: func(int, error) (time.Duration, bool) { return time.Hour, true },
				})
				broker := accept(t, network, result, accepted)

				broker.Send(disconnect(0x8B))
				broker.ExpectClose()
				synctest.Wait()

				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()

				err := call(ctx, client)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				assertReason(t, packet.ServerShuttingDown, err)
			})
		})
	}
}

// TestReconnectQueueTellsWhy proves that a call that waits behind another one for room in the queue tells why there is
// no connection.
func TestReconnectQueueTellsWhy(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, wire.NewNetwork(t), Config{MaximumQueueSize: 1})
		_, err := client.PublishAsync(t.Context(), Message{Topic: "t"})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		first := publishing(t.Context(), client, Message{Topic: "t"})

		synctest.Wait()

		_, err = client.PublishAsync(ctx, Message{Topic: "t"})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "no connection yet")
		require.NoError(t, client.Disconnect(t.Context()))
		require.ErrorIs(t, <-first, ErrClosed)
	})
}

// TestCallsBeforeConnect proves that a call that gives up tells when there was no connection yet, or why the
// first attempt failed.
func TestCallsBeforeConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := clientFor(t, nil, Config{Dial: failing(nil, 1)})

		publish := func() error {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			_, err := client.Publish(ctx, Message{Topic: "t"})

			return err
		}

		require.ErrorContains(t, publish(), "no connection yet")
		require.Error(t, client.Connect(t.Context()))

		err := publish()
		require.ErrorIs(t, err, errStub)
		assert.NotContains(t, err.Error(), "no connection yet")
	})
}

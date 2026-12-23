// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestKeepAliveNext proves what is due at a time, for a client that can be silent for 40 seconds and gives
// the broker 10 seconds to react.
func TestKeepAliveNext(t *testing.T) {
	t.Parallel()

	const second = time.Second

	tests := []struct {
		name          string
		before, after keepAlive
		now, arrival  time.Duration
		wait          time.Duration
		ping          bool
	}{
		{
			name: "nothing is due", now: 20 * second, arrival: 10 * second, wait: 15 * second,
			before: keepAlive{lastWrite: 5 * second}, after: keepAlive{lastWrite: 5 * second},
		},
		{
			name: "broker is silent", now: 30 * second, arrival: 0, wait: 10 * second, ping: true,
			before: keepAlive{lastWrite: 29 * second}, after: keepAlive{lastWrite: 29 * second, pinged: 30 * second, waits: true},
		},
		{
			name: "broker has reacted", now: 40 * second, arrival: 31 * second, wait: 20 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second}, after: keepAlive{lastWrite: 30 * second},
		},
		{
			name: "broker has not reacted yet", now: 35 * second, arrival: 0, wait: 5 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second},
		},
		{
			name: "broker does not react", now: 40 * second, arrival: 0, wait: 0,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second},
		},
		{
			name: "write is under way", now: 40 * second, arrival: 0, wait: 15 * second,
			before: keepAlive{lastWrite: 30 * second, pinged: 30 * second, writeDue: 45 * second},
			after:  keepAlive{lastWrite: 30 * second, pinged: 30 * second, writeDue: 45 * second},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			for _, state := range []*keepAlive{&test.before, &test.after} {
				state.interval = 30 * second
				state.timeout = 10 * second
			}

			ping, wait := test.before.next(test.now, test.arrival)
			assert.Equal(t, test.ping, ping)
			assert.Equal(t, test.wait, wait)
			assert.Equal(t, test.after, test.before)
		})
	}
}

// TestKeepAlive proves that the client sends a PINGREQ packet before the keep alive passes
// [MQTT-3.1.2-20] in 5.0 and [MQTT-3.1.2-23] in 3.1.1, and that it uses the keep alive of the broker
// [MQTT-3.1.2-21] and [MQTT-3.2.2-21].
func TestKeepAlive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		answer   []byte
		config   Config
		interval time.Duration
	}{
		{"default", accepted, Config{}, 45 * time.Second},
		{"3.1.1", accepted311, Config{Version: V311, KeepAlive: 8 * time.Second}, 6 * time.Second},
		{"broker", acceptedWith(wire.Property(0x13, wire.U16(20))), Config{}, 15 * time.Second},
		{"broker, against none", acceptedWith(wire.Property(0x13, wire.U16(4))), Config{KeepAlive: NoKeepAlive}, 3 * time.Second},
		{"longest", accepted, Config{KeepAlive: maxKeepAlive}, maxKeepAlive * 3 / 4},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, test.config, test.answer)

				connection, _ := client.Connection()
				assert.Equal(t, test.interval*4/3, connection.KeepAlive)

				for range 3 {
					begin := time.Now()

					broker.Expect(pingReq)
					assert.Equal(t, test.interval, time.Since(begin))
					broker.Send(pingResp)
				}
			})
		})
	}
}

// TestKeepAliveAfterASlowAnswer proves that the time that the broker takes to accept the client counts as
// silence of the client [MQTT-3.1.2-20].
func TestKeepAliveAfterASlowAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, network, result := connecting(t, Config{KeepAlive: 20 * time.Second})
		broker := network.Accept()
		broker.Receive()

		begin := time.Now()

		time.Sleep(10 * time.Second)
		broker.Send(accepted)
		require.NoError(t, <-result)
		broker.Expect(pingReq)
		assert.Equal(t, 15*time.Second, time.Since(begin))
	})
}

// TestKeepAliveBehindALargePacket proves that the broker has the whole time to react after a write that
// holds a large packet in front of the PINGREQ packet.
func TestKeepAliveBehindALargePacket(t *testing.T) {
	t.Parallel()

	const second = time.Second

	alive := newKeepAlive(0, 4*second, 10*second)

	alive.writing(1*second, slowestRate)

	ping, _ := alive.next(3*second, 0)
	require.True(t, ping)

	alive.wrote(4 * second)
	alive.writing(4*second, 20*slowestRate)
	alive.wrote(23 * second)

	_, wait := alive.next(24*second, 0)
	assert.Equal(t, 2*second, wait)

	_, wait = alive.next(32*second, 0)
	assert.Equal(t, 1*second, wait)
}

// TestKeepAliveOff proves that the client stays silent without a keep alive, also when the broker asks
// for that.
func TestKeepAliveOff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		answer []byte
		config Config
	}{
		{"client", accepted, Config{KeepAlive: NoKeepAlive}},
		{"broker", acceptedWith(wire.Property(0x13, wire.U16(0))), Config{}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client, broker := opened(t, test.config, test.answer)

				time.Sleep(1000 * time.Hour)

				result := start(func() error { return client.Disconnect(t.Context()) })

				broker.Expect(normalEnd)
				broker.Close()
				require.NoError(t, <-result)
			})
		})
	}
}

// TestKeepAliveWhileTheBrokerSends proves that packets of the broker do not take the place of those that
// the client has to send.
func TestKeepAliveWhileTheBrokerSends(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, broker := opened(t, Config{KeepAlive: 40 * time.Second}, accepted)
		begin := time.Now()

		for range 2 {
			time.Sleep(10 * time.Second)
			broker.Send(pingResp)
		}

		broker.Expect(pingReq)
		assert.Equal(t, 30*time.Second, time.Since(begin))

		// Any packet shows that the broker is there.
		broker.Send(pingResp)
		time.Sleep(20 * time.Second)
		broker.Expect(pingReq)
	})
}

// TestKeepAliveDeadBroker proves that the client gives up a connection whose broker does not react,
// whether it reads the PINGREQ packet or not.
func TestKeepAliveDeadBroker(t *testing.T) {
	t.Parallel()

	for name, reads := range map[string]bool{"broker reads": true, "broker does not read": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				config := Config{KeepAlive: 20 * time.Second, PingTimeout: 4 * time.Second}
				client, broker := opened(t, config, accepted)
				begin := time.Now()

				if reads {
					broker.Expect(pingReq)
				}

				<-client.Done()
				assert.InDelta(t, 19, time.Since(begin).Seconds(), 0.01)
				require.ErrorIs(t, client.Err(), errSilent)
				require.ErrorIs(t, client.Err(), ErrConnectionLost)
			})
		})
	}
}

// TestKeepAliveSlowAnswer proves that the client sends packets in time while it waits for the broker, and
// that those do not give the broker more time.
func TestKeepAliveSlowAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client, broker := opened(t, Config{KeepAlive: 4 * time.Second, PingTimeout: 10 * time.Second}, accepted)
		begin := time.Now()

		for range 4 {
			broker.Expect(pingReq)
		}

		assert.Equal(t, 12*time.Second, time.Since(begin))
		<-client.Done()
		assert.Equal(t, 13*time.Second, time.Since(begin))
	})
}

// TestKeepAliveSlowWrite proves that a large packet gets time in proportion to its size before the
// connection counts as dead.
func TestKeepAliveSlowWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		config := Config{KeepAlive: 20 * time.Second, PingTimeout: 4 * time.Second}
		client, _ := opened(t, config, accepted)
		begin := time.Now()

		client.transport.mu.Lock()
		client.transport.outgoing = wire.Packet(0x30, make([]byte, 40*slowestRate-5))
		client.transport.wakeWriter()
		client.transport.mu.Unlock()

		<-client.Done()
		assert.InDelta(t, 44, time.Since(begin).Seconds(), 0.01)
	})
}

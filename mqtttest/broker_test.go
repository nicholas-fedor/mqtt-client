// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestBrokerConns proves that the broker returns the connections of its clients in order, also those that have ended.
// One without a CONNECT packet has no client yet.
func TestBrokerConns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		broker := NewBroker(t)
		join(t, broker, packet.V5)
		synctest.Wait()
		assert.Empty(t, broker.Conns())

		join(t, broker, packet.V5).login().send(&packet.Disconnect{})
		join(t, broker, packet.V311).login()

		conns := broker.Conns()
		require.Len(t, conns, 2)
		assert.Equal(t, packet.V5, conns[0].Received[*packet.Connect]()[0].Version)
		assert.Equal(t, packet.V311, conns[1].Received[*packet.Connect]()[0].Version)
		assert.Equal(t, "broker.example.com:1883", conns[0].Address)
	})
}

// TestBrokerVersion proves that a broker of one version refuses the clients of the other one in the format of 3.1.1.
// Neither its Answer function nor its connections show them, and its end does not wait for one that does not read.
func TestBrokerVersion(t *testing.T) {
	t.Parallel()

	// Each version of a broker has the version that it refuses.
	for speaks, refused := range map[packet.Version]packet.Version{packet.V5: packet.V311, packet.V311: packet.V5} {
		t.Run(speaks.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker := NewBroker(t)
				broker.Version = speaks
				broker.Answer = func(conn *Conn, received packet.Packet) {
					assert.Equal(t, speaks, conn.Received[*packet.Connect]()[0].Version)
					conn.Accept(received)
				}

				client := join(t, broker, refused)
				client.open()

				answer, err := io.ReadAll(client.conn)
				require.NoError(t, err)
				assert.Equal(t, []byte{0x20, 2, 0, 1}, answer)
				assert.Empty(t, broker.Conns())

				join(t, broker, refused).open()
				join(t, broker, speaks).login()
				synctest.Wait()
				require.Len(t, broker.Conns(), 1)
				assert.Equal(t, speaks, broker.Conns()[0].Received[*packet.Connect]()[0].Version)
			})
		})
	}
}

// TestBrokerListen proves that the broker accepts connections on a port until the end of the test.
func TestBrokerListen(t *testing.T) {
	t.Parallel()

	ends := record(t)
	broker := NewBroker(ends)
	address := broker.Listen()

	conn, err := new(net.Dialer).DialContext(t.Context(), "tcp", address)
	require.NoError(t, err)

	client := newPeer(t, conn, packet.V5).login()
	assert.Empty(t, broker.Conns()[0].Address)

	ends.end()
	client.expectEnd()

	_, err = new(net.Dialer).DialContext(t.Context(), "tcp", address)
	require.Error(t, err)
}

// TestBrokerServe proves that the broker takes a connection that the test has opened, and closes it after the end of
// the test. The other methods do not wait for that.
func TestBrokerServe(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ends := record(t)
		broker := NewBroker(ends)

		near, far := net.Pipe()
		conn := broker.Serve(far)

		newPeer(t, near, packet.V5).login()
		assert.Same(t, conn, broker.Conns()[0])
		assert.Empty(t, conn.Address)

		ends.end()

		near, far = net.Pipe()

		go func() {
			late := broker.Serve(slow{far})
			late.Send(&packet.PingResp{})
			<-late.Done()
		}()

		newPeer(t, near, packet.V5).expectEnd()
		assert.Len(t, broker.Conns(), 1)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Empty(t, ends.noted())
	})
}

// TestBrokerClose proves that the end of the test ends the connections and waits for the Answer function.
func TestBrokerClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ends := record(t)
		broker := NewBroker(ends)
		broker.Answer = func(*Conn, packet.Packet) { time.Sleep(time.Minute) }

		client := join(t, broker, packet.V5)
		client.open()

		begin := time.Now()

		ends.end()
		assert.Equal(t, time.Minute, time.Since(begin))
		client.expectEnd()
	})
}

// TestBrokerCloseSlow proves that connections that take a minute to close do so at the same time.
func TestBrokerCloseSlow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ends := record(t)
		broker := NewBroker(ends)

		for range 3 {
			near, far := net.Pipe()
			broker.Serve(slow{far})
			newPeer(t, near, packet.V5).login()
		}

		begin := time.Now()

		ends.end()
		assert.Equal(t, time.Minute, time.Since(begin))
	})
}

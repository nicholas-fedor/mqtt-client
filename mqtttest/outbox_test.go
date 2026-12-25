// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestOutboxOrder proves that writing and closing do not wait, and that the client gets every byte in order before the
// connection ends.
func TestOutboxOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		box := newOutbox(far)

		go box.deliver()

		data := []byte("one ")
		_, err := box.Write(data)
		require.NoError(t, err)
		synctest.Wait()
		copy(data, "two ")
		_, err = box.Write(data)
		require.NoError(t, err)
		require.NoError(t, box.Close())
		_, err = box.Write(data)
		require.ErrorIs(t, err, net.ErrClosed)

		got, err := io.ReadAll(near)
		require.NoError(t, err)
		assert.Equal(t, "one two ", string(got))
	})
}

// TestOutboxDeliver proves that the broker still reads what a client has sent when it cannot write to it.
func TestOutboxDeliver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		conn := NewBroker(t).Serve(deaf{far})
		client := newPeer(t, near, packet.V5)

		client.open()
		synctest.Wait()
		client.send(&packet.Publish{Topic: "a"})
		require.NoError(t, near.Close())
		<-conn.Done()
		assert.Len(t, conn.Received[*packet.Publish](), 1)
	})
}

// TestOutboxPort proves that a client on a port gets everything that was sent before the end, although the broker has
// not read all of its packets by then.
func TestOutboxPort(t *testing.T) {
	t.Parallel()

	// The broker reads on after the release.
	held, release := context.WithCancel(t.Context())
	defer release()

	broker := NewBroker(t)
	broker.Answer = func(conn *Conn, received packet.Packet) {
		conn.Accept(received)
		<-held.Done()
	}

	network, err := new(net.Dialer).DialContext(t.Context(), "tcp", broker.Listen())
	require.NoError(t, err)

	client := newPeer(t, network, packet.V5).login()
	conn := broker.Conns()[0]
	message := &packet.Publish{Topic: "a", Payload: make([]byte, 1<<20)}

	client.send(&packet.PingReq{})
	conn.Send(message)
	conn.Close()
	client.expect(message)
	client.expectEnd()
	release()
	require.NoError(t, network.Close())
	<-conn.Done()
	assert.Len(t, conn.Received[*packet.PingReq](), 1)
}

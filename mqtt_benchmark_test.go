// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client"
	"github.com/nicholas-fedor/mqtt-client/filestore"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// batch is how many messages an iteration of a benchmark carries.
const batch = 256

// connect returns a client that is connected over TCP, and the broker's end of its connection.
func connect(b *testing.B, config mqtt.Config) (*mqtt.Client, net.Conn) {
	b.Helper()

	listener, err := new(net.ListenConfig).Listen(b.Context(), "tcp", "127.0.0.1:0")
	require.NoError(b, err)

	config.Address = listener.Addr().String()
	client, err := mqtt.New(config)
	require.NoError(b, err)

	result := make(chan error, 1)

	go func() { result <- client.Connect(b.Context()) }()

	conn, err := listener.Accept()
	require.NoError(b, err)

	broker := wire.NewBroker(b, conn)
	broker.Receive()
	broker.Send([]byte{0x20, 3, 0, 0, 0})
	require.NoError(b, <-result)

	b.Cleanup(func() {
		_ = conn.Close()
		_ = client.Disconnect(b.Context())
		_ = listener.Close()
	})

	return client, conn
}

// acknowledge acknowledges the messages of the client until the connection ends. It knows only the packets of the
// benchmarks, so that it takes little time.
func acknowledge(conn net.Conn) {
	reader := bufio.NewReaderSize(conn, 1<<20)
	writer := bufio.NewWriterSize(conn, 1<<16)

	for {
		header, err := reader.ReadByte()
		if err != nil {
			return
		}

		length, _ := binary.ReadUvarint(reader)

		body, err := reader.Peek(int(length))
		if err != nil {
			return
		}

		switch header {
		case 0x32:
			id := 2 + binary.BigEndian.Uint16(body)
			_, _ = writer.Write([]byte{0x40, 2, body[id], body[id+1]})
		case 0x34:
			id := 2 + binary.BigEndian.Uint16(body)
			_, _ = writer.Write([]byte{0x50, 2, body[id], body[id+1]})
		case 0x62:
			_, _ = writer.Write([]byte{0x70, 2, body[0], body[1]})
		default:
		}

		_, _ = reader.Discard(len(body))

		if reader.Buffered() == 0 {
			_ = writer.Flush()
		}
	}
}

// BenchmarkConnectWhileConnected calls Connect on a client that is connected.
func BenchmarkConnectWhileConnected(b *testing.B) {
	client, _ := connect(b, mqtt.Config{})

	b.ReportAllocs()

	for b.Loop() {
		err := client.Connect(b.Context())
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPublish publishes messages without waiting in between.
func BenchmarkPublish(b *testing.B) {
	for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		for _, size := range []int{16, 4096} {
			b.Run(fmt.Sprintf("%s/%d bytes", qos, size), func(b *testing.B) {
				client, conn := connect(b, mqtt.Config{})
				go acknowledge(conn)
				publish(b, client, mqtt.Message{Topic: "home/kitchen/temperature", Payload: make([]byte, size), QoS: qos})
			})
		}
	}
}

// BenchmarkPublishStored publishes messages of a session on disk.
func BenchmarkPublishStored(b *testing.B) {
	for _, qos := range []mqtt.QoS{mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		b.Run(qos.String(), func(b *testing.B) {
			store, err := filestore.Open(b.TempDir())
			require.NoError(b, err)
			b.Cleanup(func() { _ = store.Close() })

			client, conn := connect(b, mqtt.Config{SessionExpiry: mqtt.Forever, Store: store})
			go acknowledge(conn)
			publish(b, client, mqtt.Message{Topic: "home/kitchen/temperature", Payload: make([]byte, 16), QoS: qos})
		})
	}
}

// publish publishes a batch in each iteration and waits for all of it.
func publish(b *testing.B, client *mqtt.Client, message mqtt.Message) {
	b.Helper()

	publications := make([]*mqtt.Publication, batch)

	b.ReportAllocs()
	b.SetBytes(int64(batch * len(message.Payload)))

	for b.Loop() {
		for i := range publications {
			// The check of testify would take a quarter of the time.
			publication, err := client.PublishAsync(b.Context(), message)
			if err != nil {
				b.Fatal(err)
			}

			publications[i] = publication
		}

		for _, publication := range publications {
			_, err := publication.Wait(b.Context())
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "messages/s")
}

// BenchmarkPublishAndWait publishes one message at a time.
func BenchmarkPublishAndWait(b *testing.B) {
	for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		for _, size := range []int{4, 65536} {
			b.Run(fmt.Sprintf("%s/%d bytes", qos, size), func(b *testing.B) {
				client, conn := connect(b, mqtt.Config{})
				go acknowledge(conn)

				message := mqtt.Message{Topic: "home/kitchen/temperature", Payload: make([]byte, size), QoS: qos}

				b.ReportAllocs()

				for b.Loop() {
					_, err := client.Publish(b.Context(), message)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkReceive receives messages from the broker.
func BenchmarkReceive(b *testing.B) {
	for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		for _, size := range []int{16, 4096} {
			b.Run(fmt.Sprintf("%s/%d bytes", qos, size), func(b *testing.B) {
				receive(b, mqtt.Config{}, qos, size)
			})
		}
	}
}

// BenchmarkReceiveStored receives messages for a session on disk. It holds only those at QoS 2.
func BenchmarkReceiveStored(b *testing.B) {
	store, err := filestore.Open(b.TempDir())
	require.NoError(b, err)
	b.Cleanup(func() { _ = store.Close() })

	receive(b, mqtt.Config{SessionExpiry: mqtt.Forever, Store: store}, mqtt.ExactlyOnce, 16)
}

// receive receives a batch in each iteration, until the client has handled and acknowledged all of it.
func receive(b *testing.B, config mqtt.Config, qos mqtt.QoS, size int) {
	b.Helper()

	handled := make(chan struct{})
	count := 0
	config.ReceiveMaximum = batch
	config.Handler = mqtt.HandlerFunc(func(context.Context, *mqtt.Delivery) {
		if count++; count%batch == 0 {
			handled <- struct{}{}
		}
	})

	_, conn := connect(b, config)

	var packets, releases []byte

	for id := range uint16(batch) {
		var err error

		packets, err = packet.Append(packets, packet.V5, &packet.Publish{
			Topic: "home/kitchen/temperature", Payload: make([]byte, size), QoS: qos, PacketID: id + 1,
		})
		require.NoError(b, err)

		releases = binary.BigEndian.AppendUint16(append(releases, 0x62, 2), id+1)
	}

	answers := make([]byte, 4*batch)

	b.ReportAllocs()
	b.SetBytes(int64(batch * size))

	for b.Loop() {
		_, err := conn.Write(packets)
		require.NoError(b, err)
		<-handled

		if qos > mqtt.AtMostOnce {
			_, err = io.ReadFull(conn, answers)
			require.NoError(b, err)
		}

		if qos == mqtt.ExactlyOnce {
			_, err = conn.Write(releases)
			require.NoError(b, err)

			_, err = io.ReadFull(conn, answers)
			require.NoError(b, err)
		}
	}

	b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "messages/s")
}

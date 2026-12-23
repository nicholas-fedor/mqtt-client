// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet_test

import (
	"testing"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// loop returns the same bytes without end.
type loop struct {
	data []byte
	next int
}

// messages holds the messages of the benchmarks.
func messages() map[string]*packet.Publish {
	small := &packet.Publish{Topic: "home/kitchen/temperature", Payload: []byte("21.5")}
	acknowledged := &packet.Publish{Topic: small.Topic, Payload: small.Payload, QoS: packet.AtLeastOnce, PacketID: 1}

	described := *acknowledged
	described.Properties = &packet.Properties{
		ContentType: "text/plain", MessageExpiryInterval: new(uint32(60)),
		UserProperties: []packet.UserProperty{{Key: "source", Value: "sensor"}},
	}

	return map[string]*packet.Publish{
		"small":      small,
		"QoS 1":      acknowledged,
		"properties": &described,
		"64 KiB":     {Topic: small.Topic, Payload: make([]byte, 64<<10)},
	}
}

// Read copies the next bytes.
func (l *loop) Read(into []byte) (int, error) {
	count := copy(into, l.data[l.next:])
	l.next = (l.next + count) % len(l.data)

	return count, nil
}

// BenchmarkAppend writes messages into the same slice.
func BenchmarkAppend(b *testing.B) {
	for name, message := range messages() {
		b.Run(name, func(b *testing.B) {
			var buffer []byte

			b.ReportAllocs()

			for b.Loop() {
				buffer, _ = packet.Append(buffer[:0], packet.V5, message)
			}

			b.SetBytes(int64(len(buffer)))
		})
	}
}

// BenchmarkRead reads the same message again and again.
func BenchmarkRead(b *testing.B) {
	for name, message := range messages() {
		b.Run(name, func(b *testing.B) {
			encoded, err := packet.Append(nil, packet.V5, message)
			if err != nil {
				b.Fatal(err)
			}

			reader := packet.NewReader(&loop{data: encoded, next: 0}, packet.V5, 0)

			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))

			for b.Loop() {
				_, err = reader.Read()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMatch matches a filter with both wildcards.
func BenchmarkMatch(b *testing.B) {
	for b.Loop() {
		packet.Match("home/+/temperature/#", "home/kitchen/temperature/now")
	}
}

// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet_test

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// ExampleAppend writes a message.
func ExampleAppend() {
	encoded, err := packet.Append(nil, packet.V5, &packet.Publish{
		Topic:   "home/door",
		Payload: []byte("open"),
	})
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Printf("% x\n", encoded)
	// Output: 30 10 00 09 68 6f 6d 65 2f 64 6f 6f 72 00 6f 70 65 6e
}

// ExampleReader reads what a broker sends.
func ExampleReader() {
	connection := bytes.NewReader([]byte{
		0x20, 2, 0, 0, // CONNACK
		0x31, 4, 0, 1, 'a', '!', // PUBLISH with the retain flag
		0x40, 2, 0, 0, // PUBACK for packet identifier 0, which breaks a rule
	})
	reader := packet.NewReader(connection, packet.V311, 0)

	for {
		next, err := reader.Read()
		if err != nil {
			fmt.Println(err)
			fmt.Println(errors.Is(err, packet.ErrProtocol), packet.CodeOf(err))

			return
		}

		switch received := next.(type) {
		case *packet.ConnAck:
			fmt.Println("connected:", received.ReasonCode)
		case *packet.Publish:
			fmt.Printf("%s: %s\n", received.Topic, received.Payload)
		}
	}
	// Output:
	// connected: Success (0x00)
	// a: !
	// reading PUBACK: protocol error: packet identifier is 0
	// true Protocol Error (0x82)
}

// ExampleMatch matches topics.
func ExampleMatch() {
	fmt.Println(packet.Match("home/+/temperature", "home/kitchen/temperature"))
	fmt.Println(packet.Match("home/#", "garden/gate"))
	// Output:
	// true
	// false
}

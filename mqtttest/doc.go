// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package mqtttest provides a broker for the tests of programs that use MQTT.
//
// The broker runs in the process of the test and speaks MQTT 5.0 and 3.1.1. It accepts every client, message and
// subscription, unless the test says otherwise. It does not pass messages on, and it keeps no sessions, retained
// messages or wills. A test itself sends what a client should receive.
//
// # Connecting
//
// [NewBroker] returns a broker that lasts as long as the test. [Broker.Dial] connects a client to it in memory:
//
//	broker := mqtttest.NewBroker(t)
//	client, err := mqtt.New(mqtt.Config{Dial: broker.Dial})
//
// [Broker.Listen] opens a port for a program that takes an address. [Broker.Serve] takes a connection of any other
// kind. This handler of an HTTP server takes one over WebSocket, with the package github.com/coder/websocket:
//
//	func(w http.ResponseWriter, r *http.Request) {
//		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"mqtt"}})
//		if err == nil {
//			// The context of the request ends when the handler returns.
//			broker.Serve(websocket.NetConn(context.Background(), conn, websocket.MessageBinary))
//		}
//	}
//
// # Checking What a Client Sends
//
// [Broker.Conns] returns the connections, and [Conn.Received] the packets of a connection:
//
//	messages := broker.Conns()[0].Received[*packet.Publish]()
//
// The broker has a packet before it answers it. A message at QoS 1 or 2 is therefore there when the client has
// published it. A message at QoS 0 has no answer, so the test has to wait. It can disconnect the client and then wait
// for [Conn.Done].
//
// # Sending to a Client
//
// [Conn.Send] sends any packet of a broker, such as a message for a subscriber or a DISCONNECT packet:
//
//	broker.Conns()[0].Send(&packet.Publish{Topic: "home/door", Payload: []byte("open")})
//
// # Changing the Answers
//
// [Broker.Answer] handles the packets of the clients. It calls [Conn.Accept] for those that it does not care about:
//
//	broker.Answer = func(conn *mqtttest.Conn, received packet.Packet) {
//		if received.Type() == packet.TypeConnect {
//			conn.Send(&packet.ConnAck{ReasonCode: packet.NotAuthorized})
//
//			return
//		}
//
//		conn.Accept(received)
//	}
//
// It can also call [Conn.Close] to lose the connection. A function that returns without an answer leaves the client
// waiting. One that waits for the end of the test's context also stops reading, like a broker that hangs:
//
//	broker.Answer = func(*mqtttest.Conn, packet.Packet) { <-t.Context().Done() }
//
// # Time
//
// The connections in memory work in a bubble of [testing/synctest], where a test does not wait for the time to pass.
// The broker has to be made in the same bubble. There [testing/synctest.Wait] waits until the broker has every packet
// that the client has sent.
package mqtttest

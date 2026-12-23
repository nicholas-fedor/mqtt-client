// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package mqtt is a client for MQTT 5.0 and 3.1.1.
//
// # Connecting
//
// [New] checks a [Config], and [Client.Connect] opens the first connection. From then on the client connects again on
// its own, until [Client.Disconnect]. [Client.Done] and [Client.Err] tell when and why it has stopped by itself.
//
// The client uses 5.0, and 3.1.1 with a broker that refuses 5.0. [Client.Connection] describes the connection.
//
// # Publishing
//
// [Client.Publish] waits until the broker has the message. [Client.PublishAsync] puts it in a queue and tells the
// outcome later. Both also work without a connection, and the message then waits for one.
//
// # Receiving
//
// [Client.Subscribe] asks the broker for messages. They go to the [Handler] of the configuration, one at a time and in
// order. A [Router] is a handler that picks a function by topic filter. The client acknowledges a message when the
// handler returns, or leaves that to [Delivery.Ack].
//
// # Sessions
//
// A session holds the subscriptions and the messages that are not acknowledged yet. It ends with the connection unless
// [Config.SessionExpiry] keeps it. With a [Store] it also outlives the program. The filestore package has one that
// keeps it on disk.
//
// # Errors
//
// A refusal by the broker is a [*ReasonError]. An [ErrUnconfirmed] reports a message that the broker may or may not
// have, so sending it again can deliver it twice. Something that the connection cannot carry is an [ErrUnsupported].
// Errors that no call returns go to [Config.OnError].
//
// # Transports
//
// The client connects over TCP and TLS. [Config.Dial] takes any other transport, such as the one of the websocket
// module.
package mqtt

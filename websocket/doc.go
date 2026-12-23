// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package websocket connects an MQTT client to a broker over WebSocket.
//
// [Dialer] returns a function for the Dial field of the client's configuration. The URL holds everything about the
// address, so the configuration needs none:
//
//	client, err := mqtt.New(mqtt.Config{
//		Dial: websocket.Dialer("wss://broker.example.com/mqtt", websocket.Options{}),
//	})
//
// # TLS and Proxies
//
// A URL with the scheme wss uses TLS. Its settings and those of a proxy belong to [Options.HTTPClient], because the
// connection starts as an HTTP request. The TLS field of the client's configuration stays empty. It would run TLS a
// second time inside the WebSocket connection.
//
// # Changing Tokens
//
// The URL and [Options.Header] are the same for every connection. When one of them holds a token that expires, call
// Dialer inside a dial function of your own.
//
// # Errors
//
// Some errors of the function have a method Permanent that returns true. They report something that another attempt
// does not repair, such as a wrong path. The client then stops trying for the first connection. It judges on its own
// whether a certificate checks out.
package websocket

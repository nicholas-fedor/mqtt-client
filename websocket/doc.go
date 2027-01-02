// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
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
// An HTTP proxy opens a tunnel to the broker for both schemes, and it has to allow that for the port of the broker.
// [Options.HTTPClient] says what the tunnel needs.
//
// # Changing Tokens
//
// The URL and [Options.Header] are the same for every connection. When one of them holds a token that expires, call
// Dialer inside a dial function of your own.
//
// # Errors
//
// Some errors of the function have a method Permanent that returns true. They report something that another attempt
// does not repair, such as a wrong path. The client then stops trying for the first connection. After that one, the
// Retry function of its configuration decides instead, and the default tries again. The client judges on its own
// whether a certificate checks out.
//
// A server that closes the connection because of an error sends a status code and a reason. [errors.As] finds them as a
// [*CloseError] in the errors of the client. The reason can repeat a password or a token, so remove it before you log
// such an error.
//
// # Browsers
//
// A program that is built with GOOS=js and GOARCH=wasm uses the WebSocket object of the browser. Nothing else gets a
// browser program to a broker. The browser makes the HTTP request on its own, with these consequences:
//
//   - TLS and proxies are matters of the browser. A function with an [Options.Header] or an [Options.HTTPClient]
//     returns an error that matches [errors.ErrUnsupported], so no token gets lost without notice.
//   - A token has to go into the URL or into the password of MQTT.
//   - The browser does not tell a program why a connection fails. There is no [*StatusError], and the client tries
//     again after a wrong path too, until its context ends. The console of the browser shows the reason.
//   - A message of the broker arrives only when the browser has all of it. The PingTimeout of the client's
//     configuration has to be longer than the largest message takes.
package websocket

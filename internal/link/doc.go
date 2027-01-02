// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package link runs one connection to a broker.
//
// [Dial] opens the network connection. A [Handshake] sends the CONNECT packet and waits until the broker accepts the
// client. A [Transport] then carries the session until the connection ends. The caller decides when to connect and with
// what, and it gives a refusal by the broker its error.
//
// # Goroutines
//
// One goroutine reads and another one writes. The one that reads waits for nothing but the connection, so a slow
// application cannot stop the keep alive.
package link

// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package session holds the state of a session on the side of the client.
//
// It decides what to send and what an incoming packet means. It has no goroutines, no lock and no
// connection. The caller serializes the calls and carries the bytes.
//
// # Durability
//
// Each change that has to survive a restart comes out of [Session.Next] together with the packets that
// depend on it. The caller stores the changes first and sends the packets after that.
package session

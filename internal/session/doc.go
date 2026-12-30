// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package session holds the session of a client.
//
// The state decides what to send and what an incoming packet means. It has no goroutines, no lock and no connection. A
// [Session] shares it between goroutines, stores its changes and wakes the writer of the connection.
//
// # Durability
//
// Each change that has to survive a restart is in the store before [Session.Next] returns the packets that depend on
// it.
package session

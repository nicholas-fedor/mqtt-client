// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package packet reads and writes the packets of MQTT 5.0 and 3.1.1.
//
// It covers both directions, so a client, a broker or a proxy can use it. It holds no connection and
// no session.
//
// # Reading
//
// A [Reader] reads packets from a connection. It checks each packet against the rules of its
// version. An error matches [ErrMalformed], [ErrProtocol] or one of the other errors of this package,
// and [CodeOf] gives the reason code to report it with.
//
// # Writing
//
// [Append] writes a packet to a byte slice. It refuses a packet that the receiver would have to
// refuse, and a packet that asks for something its version does not have.
//
// # Versions
//
// Both versions use the same types. The return codes of 3.1.1 become the reason codes of 5.0 that
// mean the same, so a caller handles one set of codes.
//
// # Topics
//
// [ValidateTopicName] and [ValidateTopicFilter] check topics, and [Match] tells whether a filter
// matches a name.
package packet

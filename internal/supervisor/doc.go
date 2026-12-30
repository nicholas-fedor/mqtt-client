// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package supervisor gets a client connected and keeps it connected.
//
// An [Opener] finds a version that the broker accepts, has the broker discard a session that the client does not know,
// and decides after each failure whether and when to try again. The caller supplies the CONNECT packet and the retry
// policy.
package supervisor

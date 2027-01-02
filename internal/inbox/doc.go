// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package inbox passes the messages of the broker to the application, one at a time and in the order in which they
// arrive. It limits their memory, and it counts and reports those that nobody handles.
package inbox

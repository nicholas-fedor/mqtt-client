// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package journal has the format of the file that holds a session.
//
// A journal holds changes to a set of records. A change that a crash cut short does not count, and any other damage is
// an error. The package works on bytes in memory and leaves the file to its caller.
package journal

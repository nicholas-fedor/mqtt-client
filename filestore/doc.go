// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package filestore keeps the state of an MQTT session in a directory, so that it survives a restart of
// the program.
//
// A store holds one session. Two clients need two directories.
//
// # Durability
//
// A change is on the disk when [Store.Apply] returns. A crash at any moment leaves the state as it was
// before or after the change that was under way, never a part of it. Damage in the middle of the file is
// an [ErrCorrupt] and not a smaller session.
//
// # Contents
//
// The directory holds the messages in the clear. Only the user of the program can read what the store
// creates.
//
// # Platforms
//
// The store locks its directory. On a system where Go has no file locks, such as Plan 9 or a browser, [Open] fails
// with [errors.ErrUnsupported].
package filestore

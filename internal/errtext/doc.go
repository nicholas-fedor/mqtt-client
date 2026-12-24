// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package errtext keeps the text of others in error messages short and on one line.
//
// Applications write errors to their logs. A broker, or another client through its topics, could otherwise add lines to
// such a log or control the terminal that shows it.
package errtext

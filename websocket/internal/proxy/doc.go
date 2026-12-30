// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

// Package proxy sends the HTTP requests of an attempt to connect, through the proxy that the application chooses.
//
// A [Transport] opens the tunnel through an HTTP proxy itself. The HTTP client opens one only for a request with TLS,
// and it drops the status code of a refusal. The other settings of the application apply as they are.
//
// The package has no code for a browser, which knows its own proxy.
package proxy

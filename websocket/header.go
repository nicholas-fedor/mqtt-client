// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"maps"
	"net/http"
	"slices"
)

// respell gives the fields that the HTTP client or the module handles itself their usual spelling, because both look
// only for that one. A field that is spelled host would go out next to the Host field of the HTTP client.
//
// Parameters:
//   - header: the header. It stays as it is.
//
// Returns:
//   - [http.Header]: a copy. When such a field has more than one spelling, the first one that is not empty counts. The
//     usual one comes first, and the others follow in alphabetical order. The names of all other fields stay, because a
//     server can want a certain spelling.
func respell(header http.Header) http.Header {
	respelled := header.Clone()

	for _, name := range slices.Sorted(maps.Keys(header)) {
		switch usual := http.CanonicalHeaderKey(name); usual {
		case name:
			// The copy has the field already.
		case "Accept-Encoding", "Content-Length", "Host", "Proxy-Authorization", "Trailer", "Transfer-Encoding",
			"User-Agent":
			if respelled.Get(usual) == "" {
				respelled[usual] = respelled[name]
			}

			delete(respelled, name)
		default:
		}
	}

	return respelled
}

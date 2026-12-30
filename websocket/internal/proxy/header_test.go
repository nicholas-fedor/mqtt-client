// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestRespell proves which fields get their usual spelling, and that the header of the application stays as it is.
func TestRespell(t *testing.T) {
	t.Parallel()

	// Each case has the header of an application and the copy that goes out.
	for name, test := range map[string]struct {
		// header is the header, and want the copy.
		header, want http.Header
	}{
		"no header":     {nil, nil},
		"usual":         {http.Header{"Host": {"a"}}, http.Header{"Host": {"a"}}},
		"small letters": {http.Header{"user-agent": {"a"}}, http.Header{"User-Agent": {"a"}}},
		"capitals":      {http.Header{"PROXY-AUTHORIZATION": {"a"}}, http.Header{"Proxy-Authorization": {"a"}}},
		"two spellings": {http.Header{"HOST": {"b"}, "Host": {"a"}}, http.Header{"Host": {"a"}}},
		"no usual one":  {http.Header{"host": {"b"}, "HOST": {"a"}}, http.Header{"Host": {"a"}}},
		"empty value":   {http.Header{"user-agent": {""}}, http.Header{"User-Agent": {""}}},
		"empty values":  {http.Header{"Host": {""}, "HOST": {""}, "host": {"a"}}, http.Header{"Host": {"a"}}},
		"other field":   {http.Header{"X-API-KEY": {"a"}}, http.Header{"X-API-KEY": {"a"}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			before := test.header.Clone()

			assert.Equal(t, test.want, Respell(test.header))
			assert.Equal(t, before, test.header)
		})
	}
}

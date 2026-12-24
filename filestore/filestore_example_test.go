// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package filestore_test

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/nicholas-fedor/mqtt-client/filestore"
)

// ExampleOpen writes a record and reads it after a restart. A client does this itself when the Store field of its
// configuration takes the store.
func ExampleOpen() {
	parent, err := os.MkdirTemp("", "")
	if err != nil {
		fmt.Println(err)

		return
	}
	defer os.RemoveAll(parent)

	directory := filepath.Join(parent, "session")

	store, err := filestore.Open(directory)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(store.Apply(map[string][]byte{"key": []byte("record")}, nil))
	fmt.Println(store.Close())

	store, err = filestore.Open(directory)
	if err != nil {
		fmt.Println(err)

		return
	}

	records, err := store.Load()
	fmt.Printf("%s %v\n", records["key"], err)
	fmt.Println(store.Close())
	// Output:
	// <nil>
	// <nil>
	// record <nil>
	// <nil>
}

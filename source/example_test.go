// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"errors"
	"fmt"

	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3"
)

// Take a store's options as text, as a form or a configuration file has
// them, for source.Open.
func ExampleDecodeOptions() {
	opts, err := source.DecodeOptions("s3", map[string]string{"region": "eu-west-1", "profile": "archive"})
	if err != nil {
		panic(err)
	}
	fmt.Println(opts.S3.Region, opts.S3.Profile)

	_, err = source.DecodeOptions("s3", map[string]string{"fips": "yes"})
	var refused *source.OptionError
	if errors.As(err, &refused) {
		fmt.Println(refused.Option, "refused:", refused.Err)
	}
	// Output:
	// eu-west-1 archive
	// fips refused: want true or false
}

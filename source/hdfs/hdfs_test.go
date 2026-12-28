// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/hdfs"
)

func TestHDFSProtocolRegistration(t *testing.T) {
	protocols := source.Protocols()
	if len(protocols) != 1 || protocols[0].Name != "hdfs" || protocols[0].Scheme != "hdfs" {
		t.Fatalf("Protocols() = %+v, want hdfs alone", protocols)
	}
	p := protocols[0]
	if want := (source.Capabilities{List: true, Live: false, Refresh: false}); p.Capabilities != want {
		t.Errorf("Capabilities = %+v, want %+v", p.Capabilities, want)
	}
	if p.Anonymous {
		t.Error("Anonymous = true, want false")
	}

	opts, err := source.DecodeOptionValues("hdfs", map[string][]string{
		"namenode":  {"https://nn2.example:9871", "https://nn1.example:9871"},
		"ca_bundle": {"/etc/hdfs-ca.pem"},
	})
	if err != nil {
		t.Fatalf("DecodeOptionValues: %v", err)
	}
	if want := []string{"https://nn2.example:9871", "https://nn1.example:9871"}; !slices.Equal(opts.HDFS.NameNodes, want) {
		t.Errorf("NameNodes = %q, want %q", opts.HDFS.NameNodes, want)
	}
	if opts.CABundle != "/etc/hdfs-ca.pem" {
		t.Errorf("CABundle = %q, want /etc/hdfs-ca.pem", opts.CABundle)
	}
	if opts.CanRefresh("hdfs") {
		t.Error("CanRefresh(hdfs) = true, want false")
	}

	// Open and RequestURL return listing.ErrUnsupported for valid hdfs:// addresses.
	for _, addr := range []string{"hdfs://analytics", "hdfs://analytics/"} {
		src, err := source.Open(context.Background(), addr, opts)
		if src != nil {
			src.Close()
		}
		if src != nil || !errors.Is(err, listing.ErrUnsupported) || errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("Open(%q) = (%v, %v), want (nil, ErrUnsupported)", addr, src, err)
		}
		if _, err := source.RequestURL(context.Background(), addr, opts); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("RequestURL(%q) = %v, want ErrUnsupported", addr, err)
		}
	}

	// Invalid addresses (including malformed nameservices) return
	// listing.ErrInvalidRequest — never ErrUnsupported — for both Open and
	// RequestURL, without leaking secrets.
	const secret = "SAMPLESECRET"
	for _, addr := range []string{
		"hdfs://",
		"hdfs://analytics/data",
		"hdfs://bad name",
		"hdfs://analytics%20prod",
		"hdfs://ns!",
		"hdfs://ns!" + secret,
		"hdfs://user:" + secret + "@analytics",
		"hdfs://bad name?delegation=" + secret,
		"hdfs://analytics/data?delegation=" + secret,
	} {
		_, err := source.Open(context.Background(), addr, opts)
		if !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("Open(%q) = %v, want ErrInvalidRequest alone", addr, err)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("Open(%q) leaked secret: %v", addr, err)
		}
		_, err = source.RequestURL(context.Background(), addr, opts)
		if !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("RequestURL(%q) = %v, want ErrInvalidRequest alone", addr, err)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("RequestURL(%q) leaked secret: %v", addr, err)
		}
	}
}

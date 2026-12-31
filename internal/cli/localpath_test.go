// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/registry"
)

// TestLocalPath: a URL, with its slashes or without, is no local path, whatever
// is in the directory; ./ before it, and a drive, make it one, shown as typed.
func TestLocalPath(t *testing.T) {
	t.Chdir(t.TempDir())
	if runtime.GOOS != "windows" { // where no directory has such a name
		for _, dir := range []string{"s3:", "https:"} {
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
	}
	for path, u := range map[string]string{
		"s3:/b/p": "s3://b/p", "s3:b/p": "s3://b/p", "S3:b": "s3://b", "t3:/b": "t3://b", "gs:b": "gs://b", "az:/a/c": "az://a/c", "hdfs:/nn/p": "hdfs://nn/p",
		"https:/h/p": "https://h/p", "http:h": "http://h", "s3a:/b/p": "s3a://b/p", "abfss:/c": "abfss://c", "s3:": "s3://", "S3///b/p": "s3://[redacted]",
	} {
		if got, ok := registry.MistypedURL(path); !ok || got != u {
			t.Errorf("%s: %s, %v, want %s", path, got, ok, u)
		}
		if err := CheckLocal("--report", path); err == nil || !strings.Contains(err.Error(), "want a local path ("+LocalPathAdvice(path)) {
			t.Errorf("--report %s: %v, want it refused", path, err)
		}
		var file string
		if err := File(&file).Set(path); err == nil || !strings.Contains(err.Error(), LocalPathAdvice(path)) || file != "" {
			t.Errorf("%s: a file flag took %q, %v", path, file, err)
		}
	}
	local := []string{"", "-", "r.json", "./s3:/b/p", "./s3:b", "C:/x", "c:x", "/a:b/c", "a:b", "dir/s3:/x", "2026-01-01T00:00:00Z.json",
		".//backup:2026@host", "..//backup:2026@host", "/backup:2026@host", "C:/Users/me@example.org", "user@host:dir", "./s3//b/p", "//server/share", "dir//r.json"}
	if runtime.GOOS == "windows" {
		local = append(local, `C:reports@home\inventory`) // below the drive's current directory
	}
	for _, path := range local {
		var file string
		if err := File(&file).Set(path); err != nil || file != path || CheckLocal("--report", path) != nil {
			t.Errorf("%s refused: %v", path, err)
		}
		if got := registry.RedactPlace(path); got != path {
			t.Errorf("%s shown as %s", path, got)
		}
	}
	if err := CheckLocal("--report", "s3:b/p?X-Amz-Signature=CANARY"); strings.Contains(err.Error(), "CANARY") {
		t.Error(err)
	}
}

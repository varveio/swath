// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package shellword

import "testing"

// TestQuoteFor: a word the shell of the platform would change is quoted
// for it: zsh expands a leading '=' (=ls is ls's path), so it is quoted
// with POSIX single quotes; on Windows, where cmd and PowerShell take
// neither single quotes nor a POSIX escape, in double quotes (a Windows
// path holds no '"'), its backslashes and drive colon plain.
func TestQuoteFor(t *testing.T) {
	for _, c := range []struct{ goos, in, want string }{
		{"linux", "=ls", "'=ls'"},
		{"linux", "--output=/d", "--output=/d"},
		{"darwin", "=x/y", "'=x/y'"},
		{"windows", `C:\data\ds`, `C:\data\ds`},
		{"windows", `C:\my data\ds`, `"C:\my data\ds"`},
		{"windows", "=ls", `"=ls"`},
		{"windows", "", `""`},
		{"windows", "a,b", `"a,b"`},
		{"windows", "%PATH%", `"%PATH%"`},
		{"windows", "--output=C:\\ds", "--output=C:\\ds"},
		{"windows", `C:\my data\`, `"C:\my data\\"`},
		{"windows", `say "hi"`, `"say \"hi\""`},
	} {
		if got := QuoteFor(c.goos, c.in); got != c.want {
			t.Errorf("QuoteFor(%s, %q) = %s, want %s", c.goos, c.in, got, c.want)
		}
	}
}

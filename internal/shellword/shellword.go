// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package shellword quotes a word for the shell, so that a command or a
// value swath prints can be pasted as it is printed.
package shellword

import (
	"runtime"
	"strings"
)

// Quote is s as one word of this platform's shell (QuoteFor).
func Quote(s string) string { return QuoteFor(runtime.GOOS, s) }

// QuoteFor is s as one shell word on goos: as it is when it holds only
// characters no shell there treats specially and does not begin with '='
// (zsh expands =cmd to its path), otherwise quoted: in POSIX single quotes,
// or on Windows, where cmd and PowerShell take neither, in double quotes
// (a Windows path holds no '"'; one in another argument is escaped as the
// program's argument parser reads it).
func QuoteFor(goos, s string) string {
	plain := "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_./=:,+@%"
	if goos == "windows" {
		plain = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_./=:\\"
	}
	if s != "" && !strings.HasPrefix(s, "=") && strings.Trim(s, plain) == "" {
		return s
	}
	if goos != "windows" {
		return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
	}
	// The Windows argument rules (syscall.EscapeArg's): backslashes before
	// a '"', or before the closing quote, are doubled, and the '"' escaped.
	var b strings.Builder
	b.WriteByte('"')
	slashes := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			slashes++
		case '"':
			b.WriteString(strings.Repeat(`\`, slashes+1))
			slashes = 0
		default:
			slashes = 0
		}
		b.WriteByte(s[i])
	}
	b.WriteString(strings.Repeat(`\`, slashes))
	b.WriteByte('"')
	return b.String()
}

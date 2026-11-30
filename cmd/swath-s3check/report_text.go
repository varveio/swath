// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// excerpt is at most n bytes of s, cut on a character boundary.
func excerpt(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + fmt.Sprintf(" ... (%d bytes)", len(s))
}

// printable is s with control characters and invalid UTF-8 bytes written
// as escapes, so a line stays one line and no byte the store sent acts on
// the reader's terminal.
func printable(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r < 0x20 || r == 0x7f || r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case r >= 0x80 && r < 0xa0:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// mdText is prose for Markdown: its control characters shown, and the
// characters Markdown would read as markup taken literally.
func mdText(s string) string {
	return printable(strings.NewReplacer(`\`, `\\`, "`", "\\`", "*", `\*`, "_", `\_`, "[", `\[`, "]", `\]`,
		"<", `\<`, ">", `\>`, "|", `\|`).Replace(s))
}

// code is s as inline code.
func code(s string) string {
	s = printable(s)
	if !strings.Contains(s, "`") {
		return "`" + s + "`"
	}
	f := fence(s, "`")
	return f + " " + s + " " + f
}

// fenced is lines as a code block.
func fenced(lines []string) string { return fencedAs("", lines) }

// fencedAs is lines as a code block of language lang.
func fencedAs(lang string, lines []string) string {
	s := strings.Join(lines, "\n")
	f := fence(s, "```")
	return f + lang + "\n" + s + "\n" + f + "\n\n"
}

// fence is the shortest run of backticks, from f, that s does not hold:
// longer than any run in s, so s cannot end the span or block.
func fence(s, f string) string {
	for strings.Contains(s, f) {
		f += "`"
	}
	return f
}

// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package manual

import (
	"fmt"
	"regexp"
	"strings"
)

// Fence retains the displayed source, including its final newline, with only
// the list indentation removed. Marker is the example ID immediately above it.
type Fence struct {
	Line               int
	Lang, Body, Marker string
}

var opener = regexp.MustCompile("^([ \t]*(?:(?:[-*+]|[0-9]+[.)])[ \t]+)?)(`{3,}|~{3,})(.*)$")
var marker = regexp.MustCompile("^<!-- example: ([a-z0-9][a-z0-9-]*) -->$")
var comment = regexp.MustCompile("(?s)<!--.*?-->")

// Remove only the enclosing blockquote markers, leaving quoted program
// output and indentation within the fence intact.
func unquote(line string, max int) (string, int) {
	depth := 0
	for depth < max {
		tail, ok := strings.CutPrefix(strings.TrimLeft(line, " \t"), ">")
		if !ok {
			break
		}
		line = strings.TrimPrefix(tail, " ")
		depth++
	}
	return line, depth
}

// Markdown separates prose and examples in one pass so both checks agree on
// the end of a nested fence. Comments in a code sample are literal bytes.
func Markdown(body string) (string, []Fence, error) {
	lines := strings.Split(strings.ReplaceAll(body, "\r\n", "\n"), "\n")
	var prose strings.Builder
	var fences []Fence
	var id string
	inComment := false
	for i := 0; i < len(lines); i++ {
		line, depth := unquote(lines[i], len(lines[i]))
		trim := strings.TrimSpace(line)
		if m := marker.FindStringSubmatch(trim); !inComment && m != nil && id == "" {
			id = m[1]
			continue
		}
		m := opener.FindStringSubmatch(line)
		if inComment || m == nil {
			if id != "" {
				return "", nil, fmt.Errorf("line %d: marker %s needs a fence", i+1, id)
			}
			if !inComment && strings.HasPrefix(trim, "<!-- example:") {
				return "", nil, fmt.Errorf("line %d: malformed example marker", i+1)
			}
			for rest := line; rest != ""; {
				token := "<!--"
				if inComment {
					token = "-->"
				}
				_, tail, found := strings.Cut(rest, token)
				if !found {
					break
				}
				inComment = !inComment
				rest = tail
			}
			prose.WriteString(line + "\n")
			continue
		}
		start := i
		var code strings.Builder
		for i++; i < len(lines); i++ {
			content, _ := unquote(lines[i], depth)
			end := strings.TrimSpace(content)
			if len(end) >= len(m[2]) && strings.Trim(end, m[2][:1]) == "" {
				break
			}
			indent := strings.Repeat(" ", len(m[1]))
			code.WriteString(strings.TrimPrefix(content, indent) + "\n")
		}
		if i == len(lines) {
			return "", nil, fmt.Errorf("line %d: unclosed fence", start+1)
		}
		fences = append(fences, Fence{start + 1, strings.TrimSpace(m[3]), code.String(), id})
		id = ""
	}
	if id != "" || inComment {
		return "", nil, fmt.Errorf("unfinished marker or comment")
	}
	return comment.ReplaceAllString(prose.String(), ""), fences, nil
}

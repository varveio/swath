// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"net/url"
	"slices"
	"strings"
)

// shownQuery are the query parameters ShownQuery shows: where and how much
// a listing asks for. Any other (a token, a credential, an Azure SAS, a
// continuation token) is [redacted], name and value.
var shownQuery = []string{"comp", "delimiter", "endOffset", "include", "list-type", "max-keys", "maxResults", "maxresults", "prefix", "restype", "start-after", "startFrom", "startOffset", "versions"}

// minBareParam is the shortest parameter value HideParam finds without its
// name: a shorter one could be part of any word.
const minBareParam = 8

// HideParam is text, a service's message about the request u, without the
// value u gives parameter name (a continuation token): as it is, escaped as
// in the query, or escaped once more.
func HideParam(text string, u *url.URL, name string) string {
	v := u.Query().Get(name)
	if v == "" {
		return text
	}
	prefix := ""
	if len(v) < minBareParam {
		prefix = name + "="
	}
	escaped := url.QueryEscape(v)
	for _, form := range []string{url.QueryEscape(escaped), escaped, v} {
		text = strings.ReplaceAll(text, prefix+form, prefix+"[redacted]")
	}
	return text
}

// ShownURL is a request's URL as an error shows it: with its query as
// ShownQuery shows it.
func ShownURL(u *url.URL) string {
	shown := *u
	shown.RawQuery = ShownQuery(u.RawQuery)
	return shown.String()
}

// ShownQuery is a request's raw query as the request log and an error show
// it, its parameters by name.
func ShownQuery(raw string) string {
	q, _ := url.ParseQuery(raw) // what does not parse is not shown
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var shown []string
	for _, k := range keys {
		for _, v := range q[k] {
			if slices.Contains(shownQuery, k) {
				shown = append(shown, url.QueryEscape(k)+"="+url.QueryEscape(v))
			} else {
				shown = append(shown, "[redacted]") // name and value: a malformed SAS (?zSECRET) is all name
			}
		}
	}
	return strings.Join(shown, "&")
}

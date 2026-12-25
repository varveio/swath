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

// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import "testing"

// TestUnXML: what XML 1.0 cannot carry, raw or as a character reference,
// and the element holding it; what it allows is not flagged.
func TestUnXML(t *testing.T) {
	for _, c := range []struct {
		body string
		elem string
		bad  bool
	}{
		{"<A><Key>x\x01</Key></A>", "Key", true},
		{"<A><NextContinuationToken>c&#x01;/x</NextContinuationToken></A>", "NextContinuationToken", true},
		{"<A><Prefix>\xc3</Prefix></A>", "Prefix", true},
		{"<A><K>&#16;</K></A>", "K", true},
		{"<A><K>&#31;</K></A>", "K", true},
		{"<A><K>&#9;&#10;&#13;&#x9;&#xA;&#xD;&#32;&#x20;</K></A>", "", false},
		{"<A><K>tab\there</K></A>", "", false},
		{"<A><K>&#65535;</K></A>", "K", true},
		{"<A><K>&#xFFFE;</K></A>", "K", true},
		{"<A><K>&#xd800;</K></A>", "K", true}, // a surrogate
		{"<A><K>&#x110000;</K></A>", "K", true},
		{"<A><K>&#99999999999999999999;</K></A>", "K", true},
		{"<A><K>&#xD7FF;&#xE000;&#xFFFD;&#x10000;&#1114111;&#x00041;</K></A>", "", false},
		// A reference in a CDATA section or a comment is text, not a
		// reference: it is not what is wrong, and does not name the element.
		{"<A><C><![CDATA[&#1;]]></C><!-- &#1; --></A>", "", false},
		{"<A><C><![CDATA[&#1; <K>]]></C><Key>x\x01</Key></A>", "Key", true},
		// The element holding the fault is the one open there, not the
		// tag written nearest before it.
		{"<A><Key>ok</Key>\x01</A>", "A", true},
		{"<A><C><![CDATA[<K>]]>\x01</C></A>", "C", true},
	} {
		elem, bad := unXML([]byte(c.body))
		if bad != c.bad || elem != c.elem {
			t.Errorf("%q: got %q %v, want %q %v", c.body, elem, bad, c.elem, c.bad)
		}
	}
}

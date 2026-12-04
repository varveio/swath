// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/jsontime"
)

// reportPaths is every JSON path of the run report's own schema, from its
// Go types: one line per field, "a.b.c type" ("[]" marks an array's
// elements). The provider's statistics (source.stats) are the provider's,
// documented with its counters (docs/internals/counters.md).
func reportPaths() []string {
	var out []string
	var walk func(prefix string, t reflect.Type)
	walk = func(prefix string, t reflect.Type) {
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		switch {
		case t == reflect.TypeOf(time.Time{}), t == reflect.TypeOf(jsontime.Time{}):
			out = append(out, prefix+" time")
			return
		case t.Kind() == reflect.Slice:
			if t.Elem().Kind() == reflect.Struct {
				walk(prefix+"[]", t.Elem())
				return
			}
			out = append(out, prefix+" []"+t.Elem().Kind().String())
			return
		case t.Kind() == reflect.Map:
			out = append(out, prefix+" map")
			return
		case t.Kind() == reflect.Interface:
			out = append(out, prefix+" any")
			return
		case t.Kind() != reflect.Struct:
			out = append(out, prefix+" "+t.Kind().String())
			return
		}
		for i := range t.NumField() {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if !f.IsExported() || name == "-" || name == "" {
				continue
			}
			p := name
			if prefix != "" {
				p = prefix + "." + name
			}
			walk(p, f.Type)
		}
	}
	walk("", reflect.TypeOf(Report{}))
	slices.Sort(out)
	return out
}

// TestReportSchemaGolden: the run report's schema is testdata's golden
// file; a change to it shows in review as a diff of it. Run with
// UPDATE=1 to rewrite it.
func TestReportSchemaGolden(t *testing.T) {
	const golden = "testdata/report-schema.golden"
	got := "report_version " + strconv.Itoa(ReportVersion) + "\n" + strings.Join(reportPaths(), "\n") + "\n"
	if os.Getenv("UPDATE") != "" {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Fatalf("the run report's schema changed: run UPDATE=1 go test ./internal/inventory -run TestReportSchemaGolden\ngot:\n%s", got)
	}
}

// TestDocsReportSchema resolves the paths in the lookup column against the
// object named by each table. A stable field must be on the run report page
// and a diagnostics field on the diagnostics page, even for shared leaf names.
func TestDocsReportSchema(t *testing.T) {
	for _, page := range []string{"reference/run-report.md", "reference/report-diagnostics.md"} {
		b, err := os.ReadFile(docs.Path(t, page))
		if err != nil {
			t.Fatal(err)
		}
		_, tail, begin := strings.Cut(string(b), "<!-- report:begin -->")
		body, _, end := strings.Cut(tail, "<!-- report:end -->")
		if !begin || !end {
			t.Fatalf("%s lacks the report field tables", page)
		}
		want := make(map[string]bool)
		for _, entry := range reportPaths() {
			path, _, _ := strings.Cut(entry, " ")
			if strings.HasPrefix(path, "diagnostics.") == (page == "reference/report-diagnostics.md") {
				want[path] = true
			}
		}
		var prefix string
		for line := range strings.Lines(body) {
			row, ok := strings.CutPrefix(line, "| ")
			if !ok {
				continue
			}
			cell, _, _ := strings.Cut(row, " |")
			switch {
			case cell == "Field":
				prefix = ""
			case strings.HasPrefix(cell, "Field in "):
				prefix = strings.Trim(strings.TrimPrefix(cell, "Field in "), "`") + "."
			default:
				for name := range strings.SplitSeq(cell, ", ") {
					path := prefix + strings.Trim(name, "`")
					if !want[path] {
						t.Errorf("%s: unexpected or duplicate field %q", page, path)
					}
					delete(want, path)
				}
			}
		}
		for path := range want {
			t.Errorf("%s: missing report field %q", page, path)
		}
	}
}

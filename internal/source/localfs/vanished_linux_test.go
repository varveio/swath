// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestNativeVanishedTypes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		typ     uint8
		dirs    int64
		resolve bool
	}{
		{"directory", unix.DT_DIR, 1, false},
		{"unknown", unix.DT_UNKNOWN, 1, false},
		{"unknown-resolved-regular", unix.DT_UNKNOWN, 1, true},
		{"regular", unix.DT_REG, 0, false},
		{"symlink", unix.DT_LNK, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			p, err := New(root, Options{Fields: Stat})
			if err != nil {
				t.Fatal(err)
			}
			// Hold a decoded parent entry until stat, with its original d_type.
			sc := scratch{names: []byte("gone"), ents: []entry{{nameLen: 4, typ: tc.typ}}}
			fd := rootFD(t, root)
			if tc.resolve {
				mk(t, root, "gone", false)
				p.resolveUnknown(fd, &sc)
				if sc.ents[0].typ != unix.DT_REG || !sc.ents[0].unknown {
					t.Fatalf("unknown-type resolution did not engage: %+v", sc.ents[0])
				}
				if err := os.Remove(filepath.Join(root, "gone")); err != nil {
					t.Fatal(err)
				}
			}
			buildKeys("", &sc)
			var st Stats
			rows, err := p.statInto(context.Background(), fd, root, sc.names, sc.keys, sc.ents, &st)
			if err != nil || len(rows) != 0 || st.Vanished != 1 || st.VanishedDirs != tc.dirs || st.StatErrors != 0 || st.Errors() != 1 {
				t.Fatalf("vanished=%d, vanished_dirs=%d (want %d), stat_errors=%d, errors=%d; rows=%v err=%v", st.Vanished, st.VanishedDirs, tc.dirs, st.StatErrors, st.Errors(), rows, err)
			}
		})
	}
}

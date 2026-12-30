// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/objfile"
)

// MaxManifestBytes bounds a report's manifest: an S3 Inventory of 100,000
// files has one of about 20 MB.
const MaxManifestBytes = 64 << 20

// ReadManifest reads a local manifest, refusing one over MaxManifestBytes
// as a remote read does.
func ReadManifest(p string) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, WrapSource(err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > MaxManifestBytes {
		return nil, fmt.Errorf("manifest %s: %w: over %d bytes", p, objfile.ErrTooLarge, MaxManifestBytes)
	}
	return b, nil
}

// File is a data file of a store's report.
type File struct {
	Key  string // its name in the bucket the report was delivered to
	Size int64  // 0 when the manifest does not give it, until it is opened
	MD5  string // lowercase hex ("" when the manifest does not give it)
	// Path is the local file read: found beside a local manifest, or a copy
	// (Fetcher), and "" while there is none.
	Path string

	version string // the objfile.Object's Identity when first opened
	checked bool   // Path's bytes are of MD5
}

// Is takes size for the file's own, unless the manifest gives another.
func (f *File) Is(size int64) error {
	if f.Size != 0 && size != f.Size {
		return fmt.Errorf("%d bytes, the manifest says %d", size, f.Size)
	}
	f.Size = size
	return nil
}

// check reads the file's bytes from r for the MD5 the manifest gives, if any.
func (f *File) check(ctx context.Context, r io.Reader) error {
	if f.MD5 != "" {
		sum, err := md5Of(ctx, r)
		if err != nil {
			return err
		}
		if sum != f.MD5 {
			return fmt.Errorf("MD5 %s, the manifest says %s", sum, f.MD5)
		}
	}
	f.checked = true
	return nil
}

// checkLocal is check of the file at Path.
func (f *File) checkLocal(ctx context.Context) error {
	if f.MD5 == "" {
		return nil
	}
	in, err := os.Open(f.Path)
	if err != nil {
		return WrapSource(err)
	}
	defer in.Close()
	if err := f.check(ctx, in); err != nil {
		return fmt.Errorf("%s: %w", f.Path, err)
	}
	return nil
}

// TotalBytes are the files' bytes, as far as their sizes are known.
func TotalBytes(files []File) int64 {
	var n int64
	for i := range files {
		n += files[i].Size
	}
	return n
}

const (
	fetchChunk    = 4 << 20 // the bytes of one ranged read
	fetchRequests = 32      // ranged reads at once, of all the files
	fetchFiles    = 8       // files a Fetch copies at once
)

// Fetcher has a report's files ready to read, each checked against the size
// and MD5 the manifest gives. It copies those in a bucket to a local directory:
// each while it is read, so that the report need not fit there, or all of them.
// Every copy of a file is of the version first opened. A local file, whose size
// is checked where it is found (File.Is), is read where it is. A nil Fetcher
// has nothing to copy or check.
type Fetcher struct {
	root   string
	bucket objfile.Opener // nil: every file is local
	files  []File
	dir    string
	bufs   chan []byte // one for each request, made when first used

	StageMs int64 // the time Stage took
}

// NewFetcher returns the Fetcher of files in the bucket at root (s3://BUCKET,
// gs://BUCKET), which o opens; its copies go to dir. A nil o means that every
// file already has a local Path: none is copied, and dir is not made.
func NewFetcher(root string, o objfile.Opener, files []File, dir string) (*Fetcher, error) {
	if o == nil {
		return &Fetcher{files: files}, nil
	}
	f := &Fetcher{root: root, bucket: o, files: files, dir: dir, bufs: make(chan []byte, fetchRequests)}
	for range fetchRequests {
		f.bufs <- nil
	}
	return f, os.MkdirAll(dir, 0o755)
}

// Fetch copies the files numbered, a few at once: each one's Path is its copy
// until done removes it. One that is local, or was staged, stays, and is
// checked once. A failure stops the rest and leaves no copy.
func (f *Fetcher) Fetch(ctx context.Context, files []int) (done func(), err error) {
	if f == nil {
		return func() {}, nil
	}
	copies := slices.DeleteFunc(slices.Clone(files), func(i int) bool { return f.files[i].Path != "" })
	done = func() {
		for _, i := range copies {
			if p := f.files[i].Path; p != "" {
				f.files[i].Path = ""
				_ = os.Remove(p) // or it goes with the scratch directory
			}
		}
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(fetchFiles)
	for _, i := range files {
		if file := &f.files[i]; file.Path == "" {
			g.Go(func() error { return f.copy(ctx, i) })
		} else if !file.checked {
			g.Go(func() error { return file.checkLocal(ctx) })
		}
	}
	if err := g.Wait(); err != nil {
		done()
		return nil, err
	}
	return done, nil
}

// Stage is Fetch of every file, its copy to stay, for a reader that needs all
// of them.
func (f *Fetcher) Stage(ctx context.Context) error {
	if f == nil {
		return nil
	}
	t := time.Now()
	defer func() { f.StageMs = time.Since(t).Milliseconds() }()
	all := make([]int, len(f.files))
	for i := range all {
		all[i] = i
	}
	_, err := f.Fetch(ctx, all)
	return err
}

// Open opens file i where it is, to read a part of it.
func (f *Fetcher) Open(ctx context.Context, i int) (objfile.Object, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	file := &f.files[i]
	obj, err := f.bucket.Open(ctx, file.Key)
	if err != nil {
		return nil, fmt.Errorf("%s/%s: %w", f.root, file.Key, err)
	}
	if file.version != "" && obj.Identity() != file.version {
		err = objfile.ErrObjectChanged
	} else {
		err = file.Is(obj.Size())
	}
	if err != nil {
		_ = obj.Close()
		return nil, fmt.Errorf("%s/%s: %w", f.root, file.Key, err)
	}
	file.version = obj.Identity()
	return obj, nil
}

// copy copies file i, a few ranges at once.
func (f *Fetcher) copy(ctx context.Context, i int) (err error) {
	obj, err := f.Open(ctx, i)
	if err != nil {
		return err
	}
	defer obj.Close()
	file := &f.files[i]
	path := filepath.Join(f.dir, strconv.Itoa(i)) // not the key, which may be no file name
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	err = f.ranges(ctx, obj, out)
	if err == nil {
		err = file.check(ctx, io.NewSectionReader(out, 0, file.Size))
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return fmt.Errorf("copy %s/%s: %w", f.root, file.Key, errors.Join(err, os.Remove(path)))
	}
	file.Path = path
	return nil
}

// md5Of is the MD5 of what r reads, in lowercase hex, unless ctx is done
// before it is read.
func md5Of(ctx context.Context, r io.Reader) (string, error) {
	h := md5.New()
	_, err := io.Copy(h, contextReader{ctx, r})
	return hex.EncodeToString(h.Sum(nil)), err
}

// contextReader is a reader that fails once ctx is done.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c contextReader) Read(p []byte) (int, error) {
	if c.ctx.Err() != nil {
		return 0, context.Cause(c.ctx)
	}
	return c.r.Read(p)
}

func (f *Fetcher) ranges(ctx context.Context, obj objfile.Object, out *os.File) error {
	g, gctx := errgroup.WithContext(ctx)
	r := obj.WithContext(gctx)
	for off := int64(0); off < obj.Size() && gctx.Err() == nil; off += fetchChunk {
		var buf []byte
		select {
		case buf = <-f.bufs:
		case <-gctx.Done():
			continue
		}
		g.Go(func() error {
			defer func() { f.bufs <- buf }()
			if gctx.Err() != nil {
				return context.Cause(gctx)
			}
			n := int(min(fetchChunk, obj.Size()-off))
			buf = slices.Grow(buf[:0], n)
			b := buf[:n]
			if _, err := io.ReadFull(io.NewSectionReader(r, off, int64(len(b))), b); err != nil {
				return err
			}
			_, err := out.WriteAt(b, off)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return context.Cause(ctx)
}

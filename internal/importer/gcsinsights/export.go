// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/remote"
)

const (
	// cleanupTimeout bounds what is done after the import, or its
	// interruption: to stop the export, and then to delete its files.
	cleanupTimeout = 5 * time.Minute
	deletes        = 32 // files deleted at once
	// removals is how often the directory is listed and emptied: BigQuery
	// can finish writing a file after its job has ended.
	removals = 3
)

// staging is a directory of the user's bucket, this import's alone, that
// BigQuery exports the sorted rows to, as Parquet files whose names are in
// the rows' order.
type staging struct {
	at    objfile.Location
	store *remote.Destination // at it
	list  *client.Client
}

// parseStaging is the location --staging names.
func parseStaging(raw string) (objfile.Location, error) {
	l, err := inventory.ParseDestination(raw)
	if err == nil && (l.Scheme != "gs" || strings.Contains(l.Prefix, "*")) { // a * is BigQuery's wildcard
		err = fmt.Errorf("%s: want gs://BUCKET[/PREFIX], without a *", registry.RedactPlace(raw))
	}
	return l, err
}

// openStaging makes up a directory's name under opt.Staging, and lists it:
// a bucket that is not there, or not to be listed, fails before any query.
func openStaging(ctx context.Context, opt *Options) (*staging, error) {
	at, err := parseStaging(opt.Staging)
	if err != nil {
		return nil, err
	}
	at.Prefix += "swath-import-" + importer.RandomID() + "/"
	// Where BigQuery writes, which is no emulator the environment names.
	trust, err := opt.Trust.Config()
	if err != nil {
		return nil, err
	}
	store := remote.Options{CredentialsFile: opt.CredentialsFile, Endpoint: client.DefaultEndpoint, TLS: trust}
	list := client.Config{CredentialsFile: opt.CredentialsFile, Trust: opt.Trust}
	if opt.storage != "" {
		store = remote.Options{Endpoint: opt.storage, Emulator: true}
		list = client.Config{Endpoint: opt.storage + "/storage/v1/", Anonymous: true}
	}
	s := &staging{at: at}
	if s.store, err = remote.OpenDestination(ctx, at.String(), store); err != nil {
		return nil, err
	}
	if s.list, err = client.New(ctx, list); err == nil {
		_, err = s.objects(ctx, false)
	}
	if err != nil {
		_ = s.store.Close()
		return nil, fmt.Errorf("--staging: %w", err)
	}
	return s, nil
}

// objects are the directory's, by name; versions: the noncurrent
// generations too.
func (s *staging) objects(ctx context.Context, versions bool) ([]client.Object, error) {
	var out []client.Object
	for in := (&client.ListInput{Bucket: s.at.Container, Prefix: s.at.Prefix, Versions: versions}); ; {
		p, err := s.list.List(ctx, in)
		if err != nil {
			return nil, err
		}
		out = append(out, p.Items...)
		if in.PageToken = p.NextPageToken; in.PageToken == "" {
			return out, nil
		}
	}
}

// remove deletes the directory's objects until a listing has none, and fails
// if there are some after removals times.
func (s *staging) remove(ctx context.Context) error {
	for n := 0; ; n++ {
		objects, err := s.objects(ctx, true)
		if err != nil || len(objects) == 0 {
			return err
		}
		if n == removals {
			return fmt.Errorf("%d files written after %d deletions", len(objects), n)
		}
		if err := s.delete(ctx, objects); err != nil {
			return err
		}
	}
}

// delete deletes objects, which in a bucket with object versioning include
// what BigQuery overwrote.
func (s *staging) delete(ctx context.Context, objects []client.Object) error {
	var g errgroup.Group // one that fails does not stop the others
	g.SetLimit(deletes)
	for _, o := range objects {
		g.Go(func() error {
			err := s.store.Writer().DeleteIf(ctx, strings.TrimPrefix(o.Name, s.at.Prefix), strconv.FormatInt(o.Generation, 10))
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		})
	}
	return g.Wait()
}

// unstage deletes the export's files, also when ctx has ended.
func (im *job) unstage(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	defer im.staging.store.Close()
	err := im.staging.remove(ctx)
	if err != nil {
		im.rep.StagingLeft = true
		err = fmt.Errorf("delete what is under %s, which swath could not: %w", im.rep.Staging, err)
	}
	return err
}

// exported is st with its rows written to files under dir.
func exported(st statement, dir string) statement {
	st.sql = "EXPORT DATA OPTIONS (uri = @staging, format = 'PARQUET', compression = 'ZSTD') AS\n" + st.sql
	st.params = append(st.params, param("staging", "STRING", dir+"part-*.parquet"))
	st.export = true
	return st
}

// convertExport converts the files BigQuery exported into parts, as those of
// an inventory report are.
func (im *job) convertExport(ctx context.Context, enc *sorted.Encoder[Object], scratch string) ([]dataset.Part, error) {
	s, n := im.staging, &im.rep.Counts
	objects, err := s.objects(ctx, false)
	if err != nil {
		return nil, err
	}
	list := make([]importer.File, len(objects))
	for i, o := range objects {
		list[i] = importer.File{Key: strings.TrimPrefix(o.Name, s.at.Prefix), Size: o.Size}
	}
	files, err := sorted.NewFiles[Object](strings.TrimSuffix(s.at.String(), "/"), s.store, list, im.opt.Common, scratch, im.opt.DuckDB)
	if err != nil {
		return nil, err
	}
	im.rep.Files = len(list)
	promised, err := files.ReadFooters(ctx, "name")
	if err != nil {
		return nil, err
	}
	files.Bytes = importer.TotalBytes(list) // a listing may leave a size out
	im.rep.InputBytes = files.Bytes
	if err := im.unchanged(promised); err != nil {
		return nil, err
	}
	im.rep.Conversion = &sorted.Conversion{}
	rows := gcsobject.Reader{Bucket: im.opt.Bucket, Fields: selected(im.opt.AllVersions)[1:], Prefix: im.opt.Prefix, Versions: im.opt.AllVersions}
	parts, kept, noncurrent, err := rows.Convert(ctx, enc, sorted.ModeAuto, files, im.rep.Conversion)
	n.RowsRead = kept + noncurrent
	return parts, err
}

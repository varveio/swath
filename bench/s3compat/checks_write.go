// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
)

// precondition is one conditional PUT and the status S3 answers it with.
type precondition struct {
	what   string
	key    string
	header http.Header
	want   int
}

func checkConditionalPut(t *T) error {
	k, absent := t.key("c"), t.key("absent")
	first, err := t.put(t.bucket, k, []byte("1"), http.Header{"If-None-Match": {"*"}})
	if err != nil {
		return err
	}
	if first.Status == http.StatusNotImplemented {
		t.deviate(stop, "conditional writes are not supported: If-None-Match answers %d %s", first.Status, errorCode(first.Body))
		return nil
	}
	if first.Status != http.StatusOK {
		return fmt.Errorf("If-None-Match: * on a new key: %d %s", first.Status, errorCode(first.Body))
	}
	etag := first.Header.Get("ETag") // the current object's, after each write that took
	for _, p := range []precondition{
		{"If-None-Match: * on an existing key", k, http.Header{"If-None-Match": {"*"}}, http.StatusPreconditionFailed},
		{"If-Match with a wrong ETag", k, http.Header{"If-Match": {`"00000000000000000000000000000000"`}}, http.StatusPreconditionFailed},
		{"If-Match with the ETag", k, nil, http.StatusOK},
		{"If-Match on a missing key", absent, http.Header{"If-Match": {`"00000000000000000000000000000000"`}}, http.StatusNotFound},
	} {
		h := p.header
		if h == nil {
			h = http.Header{"If-Match": {etag}}
		}
		resp, err := t.put(t.bucket, p.key, []byte(p.what), h)
		if err != nil {
			return err
		}
		if resp.Status/100 == 2 && p.key == k {
			etag = resp.Header.Get("ETag")
		}
		switch {
		case resp.Status == p.want:
		case resp.Status/100 == 2:
			t.deviate(silent, "%s: written (%d), S3 answers %d", p.what, resp.Status, p.want)
		case resp.Status/100 == 5 && resp.Status != http.StatusNotImplemented:
			return fmt.Errorf("%s: %d %s", p.what, resp.Status, errorCode(resp.Body))
		default:
			t.deviate(stop, "%s: %d %s, S3 answers %d", p.what, resp.Status, errorCode(resp.Body), p.want)
		}
	}
	return nil
}

func checkOverwriteOrder(t *T) error {
	k := t.key("o")
	// The initiation is journaled before it is sent: if its answer is lost,
	// the cleanup finds the upload by listing this key's uploads.
	if err := t.j.add(entry{Store: t.bucket.name, Op: "initiate", Key: k}); err != nil {
		return err
	}
	resp, err := t.send(t.bucket, &request{Method: http.MethodPost, Key: k, Query: [][2]string{{"uploads", ""}}})
	if err != nil {
		return err
	}
	id := uploadID(resp.Body)
	if resp.Status != http.StatusOK || id == "" {
		// Only a 4xx shows no upload was made. A 5xx, or a 200 with no
		// usable UploadId, may have made one: the initiation stays
		// unresolved, and the cleanup lists the key's uploads.
		if resp.Status/100 == 4 {
			if err := t.j.add(entry{Store: t.bucket.name, Op: "no-upload", Key: k}); err != nil {
				return err
			}
		}
		return fmt.Errorf("starting a multipart upload: %d %s", resp.Status, errorCode(resp.Body))
	}
	if err := t.j.add(entry{Store: t.bucket.name, Op: "upload", Key: k, UploadID: id}); err != nil {
		return err
	}
	plain, err := t.put(t.bucket, k, []byte("plain"), nil)
	if err != nil {
		return err
	}
	if plain.Status != http.StatusOK {
		return fmt.Errorf("the plain PUT: %d %s", plain.Status, errorCode(plain.Body))
	}
	part, err := t.send(t.bucket, &request{Method: http.MethodPut, Key: k, Query: [][2]string{{"partNumber", "1"}, {"uploadId", id}}, Body: []byte("multipart")})
	if err != nil {
		return err
	}
	if part.Status != http.StatusOK {
		return fmt.Errorf("uploading a part: %d %s", part.Status, errorCode(part.Body))
	}
	body := fmt.Sprintf("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>", part.Header.Get("ETag"))
	done, err := t.write(t.bucket, "complete", &request{Method: http.MethodPost, Key: k, Query: [][2]string{{"uploadId", id}}, Body: []byte(body)})
	if err != nil {
		return err
	}
	// S3 may answer a failed completion with 200 and an <Error> body: the
	// upload is then not complete, and stays for the cleanup to abort.
	if code := errorCode(done.Body); done.Status != http.StatusOK || code != "" {
		return fmt.Errorf("completing the upload: %d %s", done.Status, code)
	}
	if err := t.j.add(entry{Store: t.bucket.name, Op: "done-upload", Key: k, UploadID: id}); err != nil {
		return err
	}
	got, err := t.get(t.bucket, k)
	if err != nil {
		return err
	}
	if got.Status != http.StatusOK {
		return fmt.Errorf("reading it back: %d %s", got.Status, errorCode(got.Body))
	}
	if string(got.Body) != "plain" {
		t.differ("a plain PUT made while a multipart upload of its key was open is not current once the upload completes: GET returns %q (AWS: the PUT, the later start)", got.Body)
	}
	return nil
}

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
	if !acked(first) {
		return fmt.Errorf("If-None-Match: * on a new key: %d %s", first.Status, errorCode(first.Body))
	}
	// Each write is judged by what the store did, read back, as well as by
	// the status it answered: a store may answer 412 and write, or 200 and
	// not store.
	cur, err := t.get(t.bucket, k)
	if err != nil {
		return err
	}
	if cur.Status != http.StatusOK || string(cur.Body) != "1" {
		return fmt.Errorf("reading back the first write: %d %q", cur.Status, cur.Body)
	}
	body, etag := "1", cur.Header.Get("ETag") // the current object's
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
		if operational(resp.Status, errorCode(resp.Body)) {
			return fmt.Errorf("%s: %d %s", p.what, resp.Status, errorCode(resp.Body))
		}
		got, err := t.get(t.bucket, p.key)
		if err == nil && got.Status != http.StatusOK && got.Status != http.StatusNotFound {
			err = fmt.Errorf("reading back after %s: %d %s", p.what, got.Status, errorCode(got.Body))
		}
		if err != nil {
			if p.key == absent {
				// What the write did is not known: the journal may record it
				// refused, so an intent with no outcome sends the cleanup to
				// recover the key.
				if jerr := t.j.add(entry{Store: t.bucket.name, Op: "put", Key: absent}); jerr != nil {
					return jerr
				}
			}
			return err
		}
		stored := got.Status == http.StatusOK && string(got.Body) == p.what
		changed := p.key == k && (got.Status != http.StatusOK || string(got.Body) != body) || p.key == absent && got.Status != http.StatusNotFound
		if changed && !acked(resp) {
			// Written while refused: the journal records the write as
			// refused, and on a versioned bucket it made a version the
			// journal has no id for. An intent with no outcome sends the
			// cleanup to recover the key.
			if err := t.j.add(entry{Store: t.bucket.name, Op: "put", Key: p.key}); err != nil {
				return err
			}
		}
		switch {
		case resp.Status == p.want && p.want/100 == 2 && !stored:
			t.deviate(silent, "%s: answered %d, but GET returns %d %q, not the write", p.what, resp.Status, got.Status, clipBody(got.Body))
		case resp.Status == p.want && p.want/100 != 2 && changed:
			t.deviate(silent, "%s: answered %d, S3's answer, but the object changed: GET returns %d %q", p.what, resp.Status, got.Status, clipBody(got.Body))
		case resp.Status == p.want:
		case acked(resp) && stored:
			t.deviate(silent, "%s: written (%d, read back), S3 answers %d", p.what, resp.Status, p.want)
		case acked(resp):
			t.deviate(silent, "%s: answered %d but not stored (GET %d %q), S3 answers %d", p.what, resp.Status, got.Status, clipBody(got.Body), p.want)
		case resp.Status/100 == 5 && resp.Status != http.StatusNotImplemented:
			return fmt.Errorf("%s: %d %s", p.what, resp.Status, errorCode(resp.Body))
		case changed:
			t.deviate(silent, "%s: %d %s, S3 answers %d, and the object changed: GET returns %d %q", p.what, resp.Status, errorCode(resp.Body), p.want, got.Status, clipBody(got.Body))
		default:
			t.deviate(stop, "%s: %d %s, S3 answers %d", p.what, resp.Status, errorCode(resp.Body), p.want)
		}
		if p.key == k && got.Status == http.StatusOK {
			body, etag = string(got.Body), got.Header.Get("ETag")
		}
	}
	return nil
}

// clipBody is a body as a finding quotes it: its first bytes.
func clipBody(b []byte) string {
	if len(b) > 40 {
		return string(b[:40]) + "…"
	}
	return string(b)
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
	if part.Status == http.StatusNotFound && errorCode(part.Body) == "NoSuchUpload" {
		// The plain PUT ended the open upload (Garage); AWS keeps it.
		t.differ("a plain PUT of a key ends the multipart upload open for it: the next part answers 404 NoSuchUpload (AWS keeps the upload)")
		return nil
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

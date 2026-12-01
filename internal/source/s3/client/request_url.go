// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader/listing"
)

// RequestURL runs the SDK's ListObjectsV2 request builder with a recorder
// in place of its HTTP client. The recorder has no transport.
func RequestURL(ctx context.Context, bucket string, cfg Config) (*url.URL, error) {
	base, err := baseEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, objhttp.Classed(err)
	}
	region := cfg.Region
	if region == "" {
		cfg.Anonymous = true
		// Auto defaults mode probes EC2 metadata even with anonymous credentials.
		auth, err := loadAuth(ctx, cfg, config.WithDefaultsMode(aws.DefaultsModeStandard))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, objhttp.Classed(err)
		}
		region = auth.region
	}
	recorder := &requestRecorder{}
	sdk := newSDK(cfg, region, base, recorder)
	_, err = sdk.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	if recorder.url != nil {
		return recorder.url, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return nil, errors.Join(listing.ErrInvalidRequest, err)
}

type requestRecorder struct {
	url *url.URL
}

func (r *requestRecorder) Do(req *http.Request) (*http.Response, error) {
	r.url = req.URL
	return nil, errors.New("recorded request destination")
}

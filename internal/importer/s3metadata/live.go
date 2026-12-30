// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/source/s3/client"
)

// openLive is bucket's inventory table at AWS. duckdb reads it with the
// credentials the lookup used, taken by a listing's rules (client.SDKConfig)
// and handed over in its environment before each session: duckdb's own
// credential chain does not
// find every profile the SDK does (one whose keys are in the config file,
// a credential process or SSO without being told). The table is in the
// bucket's own region.
func openLive(ctx context.Context, bucket string, a cli.S3Access) (*table, error) {
	cfg, err := client.SDKConfig(ctx, client.Config{Region: a.Region, Profile: a.Profile, CredentialsFile: a.CredentialsFile})
	if err != nil {
		return nil, fmt.Errorf("S3 configuration: %w", err)
	}
	t, err := resolveTable(ctx, awss3.NewFromConfig(cfg), bucket)
	if err != nil {
		return nil, importer.WrapSource(err)
	}
	t.env = func(ctx context.Context) ([]string, error) {
		c, err := cfg.Credentials.Retrieve(ctx)
		if err != nil {
			return nil, fmt.Errorf("AWS credentials: %w", err)
		}
		return []string{"AWS_ACCESS_KEY_ID=" + c.AccessKeyID, "AWS_SECRET_ACCESS_KEY=" + c.SecretAccessKey, "AWS_SESSION_TOKEN=" + c.SessionToken}, nil
	}
	return t, nil
}

// resolveTable asks S3 which table inventories bucket, and refuses unless
// it is enabled and filled.
func resolveTable(ctx context.Context, client *awss3.Client, bucket string) (*table, error) {
	out, err := client.GetBucketMetadataConfiguration(ctx, &awss3.GetBucketMetadataConfigurationInput{Bucket: aws.String(bucket)})
	if err != nil {
		return nil, configError(ctx, bucket, err)
	}
	var m *types.MetadataConfigurationResult
	if r := out.GetBucketMetadataConfigurationResult; r != nil {
		m = r.MetadataConfigurationResult
	}
	if m == nil {
		return nil, noConfiguration(bucket)
	}
	inv, dest := m.InventoryTableConfigurationResult, m.DestinationResult
	if inv == nil {
		return nil, fmt.Errorf("the S3 Metadata configuration of bucket %s has no live inventory table; enable one and wait for it to be ACTIVE", bucket)
	}
	if inv.ConfigurationState != types.InventoryConfigurationStateEnabled {
		return nil, fmt.Errorf("the live inventory table of bucket %s is %s, not ENABLED; enable it and wait for it to be ACTIVE", bucket, orUnknown(string(inv.ConfigurationState)))
	}
	if status := aws.ToString(inv.TableStatus); status != "ACTIVE" {
		err := fmt.Errorf("the live inventory table of bucket %s is %s, not ACTIVE: it does not hold the whole bucket", bucket, orUnknown(status))
		if e := inv.Error; e != nil {
			err = fmt.Errorf("%w (%s: %s)", err, aws.ToString(e.ErrorCode), aws.ToString(e.ErrorMessage))
		}
		return nil, err
	}
	t := &table{bucket: bucket, arn: aws.ToString(inv.TableArn), name: aws.ToString(inv.TableName),
		extensions: []importer.Extension{{Name: "httpfs", Install: "INSTALL httpfs"}, {Name: "aws", Install: "INSTALL aws"}, iceberg}}
	var bucketARN string
	if dest != nil {
		bucketARN, t.namespace = aws.ToString(dest.TableBucketArn), aws.ToString(dest.TableNamespace)
	}
	parsed, err := arn.Parse(bucketARN)
	if err != nil || t.namespace == "" || t.name == "" {
		return nil, fmt.Errorf("S3 did not name the inventory table of bucket %s: table bucket %q, namespace %q, table %q", bucket, bucketARN, t.namespace, t.name)
	}
	t.setup = fmt.Sprintf("CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN 'env', REGION %s);\nATTACH %s AS c (TYPE iceberg, ENDPOINT_TYPE s3_tables);\n",
		importer.Quote(parsed.Region), importer.Quote(bucketARN))
	name := "c." + importer.Ident(t.namespace) + "." + importer.Ident(t.name)
	t.at = func(id int64) string {
		if id == 0 {
			return name
		}
		return fmt.Sprintf("%s AT (VERSION => %d)", name, id)
	}
	// A string, not the identifier: duckdb warns on stdout, into the rows, when a table
	// function is given an unquoted name.
	t.catalog = importer.Quote(name)
	return t, nil
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

func noConfiguration(bucket string) error {
	return fmt.Errorf("bucket %s has no S3 Metadata configuration; create one with a live inventory table", bucket)
}

// configError says what a refused lookup of bucket's tables means.
func configError(ctx context.Context, bucket string, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		var ae smithy.APIError
		switch re.HTTPStatusCode() {
		case http.StatusNotFound:
			if !errors.As(err, &ae) || ae.ErrorCode() != "NoSuchBucket" {
				return noConfiguration(bucket)
			}
			err = fmt.Errorf("%w: %w", fs.ErrNotExist, err)
		case http.StatusForbidden:
			err = fmt.Errorf("not allowed (it needs s3:GetBucketMetadataTableConfiguration): %w", err)
		case http.StatusMovedPermanently:
			err = fmt.Errorf("the bucket is in another region (%s); name it with --s3-region: %w", orUnknown(re.Response.Header.Get("x-amz-bucket-region")), err)
		}
	}
	return fmt.Errorf("read the S3 Metadata configuration of bucket %s: %w", bucket, err)
}

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type store struct {
	Storage
	client *s3.Client
}

func newStore(s Storage) *store {
	cfg := aws.Config{Region: s.Region, Credentials: credentials.NewStaticCredentialsProvider(s.Access, s.Secret, ""),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired}
	return &store{s, s3.NewFromConfig(cfg, func(o *s3.Options) { o.BaseEndpoint = &s.Endpoint; o.UsePathStyle = true })}
}
func (s *store) list(ctx context.Context, prefix string) (map[string]int64, error) {
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: &s.Bucket, Prefix: &prefix})
	out := map[string]int64{}
	for p.HasMorePages() {
		r, e := p.NextPage(ctx)
		if e != nil {
			return nil, fmt.Errorf("list storage: %w", e)
		}
		for _, o := range r.Contents {
			k := aws.ToString(o.Key)
			if !strings.HasPrefix(k, prefix) {
				return nil, errors.New("bad key in listing")
			}
			if !strings.HasSuffix(k, "/") {
				out[k] = aws.ToInt64(o.Size)
			}
		}
	}
	return out, nil
}
func (s *store) get(ctx context.Context, k string) (io.ReadCloser, error) {
	r, e := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.Bucket, Key: &k})
	if e != nil {
		return nil, fmt.Errorf("read object: %w", e)
	}
	return r.Body, nil
}
func (s *store) bytes(ctx context.Context, k string) ([]byte, error) {
	r, e := s.get(ctx, k)
	if e != nil {
		return nil, e
	}
	defer r.Close()
	const max = 64 << 20
	b, e := io.ReadAll(io.LimitReader(r, max+1))
	if len(b) > max {
		return nil, errors.New("manifest too large")
	}
	return b, e
}
func (s *store) put(ctx context.Context, k string, body io.ReadSeeker, size int64) error {
	_, e := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.Bucket, Key: &k, Body: body, ContentLength: &size})
	if e != nil {
		return fmt.Errorf("upload object: %w", e)
	}
	return nil
}
func (s *store) upload(ctx context.Context, k string, f *os.File, n int64) error {
	const block = 64 << 20
	if n <= block {
		return s.put(ctx, k, io.NewSectionReader(f, 0, n), n)
	}
	if n > 10000*int64(block) {
		return errors.New("archive exceeds multipart capacity")
	}
	m, e := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &s.Bucket, Key: &k})
	if e != nil {
		return fmt.Errorf("start multipart: %w", e)
	}
	completed := false
	defer func() {
		if !completed {
			abort, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_, _ = s.client.AbortMultipartUpload(abort, &s3.AbortMultipartUploadInput{Bucket: &s.Bucket, Key: &k, UploadId: m.UploadId})
		}
	}()
	parts := []types.CompletedPart{}
	for pos := int64(0); pos < n; pos += block {
		size := min(int64(block), n-pos)
		num := int32(len(parts) + 1)
		r, e := s.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: &s.Bucket, Key: &k, UploadId: m.UploadId, Body: io.NewSectionReader(f, pos, size), ContentLength: &size, PartNumber: &num})
		if e != nil {
			return fmt.Errorf("upload part: %w", e)
		}
		parts = append(parts, types.CompletedPart{ETag: r.ETag, PartNumber: &num})
	}
	_, e = s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: &s.Bucket, Key: &k, UploadId: m.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	if e != nil {
		return fmt.Errorf("finish multipart: %w", e)
	}
	completed = true
	return nil
}
func (s *store) remove(ctx context.Context, k string) error {
	_, e := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.Bucket, Key: &k})
	if e != nil {
		return fmt.Errorf("remove object: %w", e)
	}
	return nil
}
func (s *store) writeChecked(ctx context.Context, k string, b []byte) error {
	if e := s.put(ctx, k, bytes.NewReader(b), int64(len(b))); e != nil {
		return e
	}
	verify, e := s.bytes(ctx, k)
	if e != nil {
		return e
	}
	if !bytes.Equal(verify, b) {
		return errors.New("manifest readback mismatch")
	}
	return nil
}

type File struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
	SHA  string `json:"sha256"`
}

func sum(path string, r io.Reader) (File, error) {
	h := sha256.New()
	n, e := io.Copy(h, r)
	return File{path, n, hex.EncodeToString(h.Sum(nil))}, e
}
func (s *store) digest(ctx context.Context, root, path string, dest io.Writer) (File, error) {
	r, e := s.get(ctx, root+path)
	if e != nil {
		return File{}, e
	}
	defer r.Close()
	if dest != nil {
		return sum(path, io.TeeReader(r, dest))
	}
	return sum(path, r)
}

package cas

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
)

// S3Backend keeps blobs in an S3 bucket (AWS, MinIO, Ceph...), under
// <prefix><ab>/<cd>/<hash>[.gz]. Requests are signed with AWS Signature
// Version 4 (payload unsigned, so uploads stream from the staged file).
// A blob's modification time is kept in its metadata (x-amz-meta-mtime).
type S3Backend struct {
	cfg    S3Config
	base   *url.URL // endpoint, with the bucket in the host or the path
	client *http.Client
}

func (s *S3Backend) setMetrics(m *backendMetrics) { s.client = meteredClient(s.client, m) }

// S3Config configures an S3Backend.
type S3Config struct {
	Endpoint  string // default https://s3.<region>.amazonaws.com
	Region    string // default us-east-1
	Bucket    string
	Prefix    string // of every key, e.g. "prod/docs/"
	PathStyle bool   // bucket in the path (MinIO, Ceph) instead of the host
	AccessKey string
	SecretKey string
	// Client defaults to one with connection and header timeouts (no limit
	// on a transfer itself).
	Client *http.Client
}

// s3MaxPut is the largest object one S3 PUT takes.
const s3MaxPut = 5 << 30

// NewS3Backend returns a Backend on the bucket of cfg.
func NewS3Backend(cfg S3Config) (*S3Backend, error) {
	if cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("cas: s3: bucket, access key and secret key required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://s3." + cfg.Region + ".amazonaws.com"
	}
	base, err := url.Parse(strings.TrimSuffix(cfg.Endpoint, "/"))
	if err != nil || base.Host == "" {
		return nil, fmt.Errorf("cas: s3: endpoint %q", cfg.Endpoint)
	}
	if cfg.PathStyle {
		base.Path += "/" + cfg.Bucket
	} else {
		base.Host = cfg.Bucket + "." + base.Host
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Transport: backendTransport(nil)}
	}
	return &S3Backend{cfg: cfg, base: base, client: cfg.Client}, nil
}

// backendIdleConns is how many idle connections a remote backend keeps:
// enough for the requests running at once (uploads, the mover, the
// replicators), so that each finds a connection instead of opening one
// (Go's default keeps 2).
const backendIdleConns = 64

// backendTransport is an HTTP transport for remote backends: timeouts on
// connecting and on waiting for an answer, none on a transfer; idle
// connections kept for the next requests.
func backendTransport(tlsCfg *tls.Config) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.ResponseHeaderTimeout = time.Minute
	t.MaxIdleConns = backendIdleConns
	t.MaxIdleConnsPerHost = backendIdleConns
	if tlsCfg != nil {
		t.TLSClientConfig = tlsCfg
	}
	return t
}

func (s *S3Backend) key(b Blob) string {
	k := s.cfg.Prefix + b.Hash[0:2] + "/" + b.Hash[2:4] + "/" + b.Hash
	if b.Gzip {
		k += gzSuffix
	}
	return k
}

// do sends a signed request for key (query: of the bucket, for a list).
func (s *S3Backend) do(method, key string, query url.Values, body io.Reader, size int64, header http.Header) (*http.Response, error) {
	u := *s.base
	u.Path += "/" + key
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(context.Background(), method, u.String(), body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	for k, v := range header {
		req.Header[k] = v
	}
	signV4(req, s.cfg.AccessKey, s.cfg.SecretKey, s.cfg.Region, time.Now())
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, unavailableError{err}
	}
	return resp, nil
}

// s3Error describes a failed answer, with S3's error code when it gave one.
func s3Error(op string, resp *http.Response) error {
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	var e struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if xml.Unmarshal(data, &e) == nil && e.Code != "" {
		return unavailableIf(resp.StatusCode, fmt.Errorf("cas: s3 %s: %s: %s %s", op, resp.Status, e.Code, e.Message))
	}
	return unavailableIf(resp.StatusCode, fmt.Errorf("cas: s3 %s: %s", op, resp.Status))
}

func (s *S3Backend) Import(p string, b Blob, mtime time.Time) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(f)
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if fi.Size() > s3MaxPut {
		return fmt.Errorf("%w: s3: %d bytes, above one PUT", ErrPermanent, fi.Size())
	}
	h := http.Header{"X-Amz-Meta-Mtime": {strconv.FormatInt(mtime.UnixNano(), 10)}}
	resp, err := s.do(http.MethodPut, s.key(b), nil, f, fi.Size(), h)
	if err != nil {
		return fmt.Errorf("cas: s3 put: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return s3Error("put", resp)
	}
	goutils.CloseQuietly(resp.Body)
	_ = f.Close()
	_ = os.Remove(p)
	return nil
}

// head answers b's info from a HEAD request.
func (s *S3Backend) head(b Blob) (BlobInfo, error) {
	resp, err := s.do(http.MethodHead, s.key(b), nil, nil, 0, nil)
	if err != nil {
		return BlobInfo{}, fmt.Errorf("cas: s3 head: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return BlobInfo{}, s3Error("head", resp)
	}
	goutils.CloseQuietly(resp.Body)
	info := BlobInfo{Size: resp.ContentLength}
	if ns, err := strconv.ParseInt(resp.Header.Get("X-Amz-Meta-Mtime"), 10, 64); err == nil {
		info.ModTime = time.Unix(0, ns)
	} else if t, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		info.ModTime = t
	}
	return info, nil
}

func (s *S3Backend) Stat(b Blob) (BlobInfo, error) { return s.head(b) }

func (s *S3Backend) Open(b Blob) (io.ReadSeekCloser, BlobInfo, error) {
	info, err := s.head(b)
	if err != nil {
		return nil, BlobInfo{}, err
	}
	key := s.key(b)
	return &rangeReader{size: info.Size, get: func(off int64) (io.ReadCloser, error) {
		resp, err := s.do(http.MethodGet, key, nil, nil, 0, http.Header{"Range": {fmt.Sprintf("bytes=%d-", off)}})
		if err != nil {
			return nil, fmt.Errorf("cas: s3 get: %w", err)
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			return nil, s3Error("get", resp)
		}
		return resp.Body, nil
	}}, info, nil
}

func (s *S3Backend) Remove(b Blob) error {
	// S3 answers a DELETE of a missing key with success.
	if _, err := s.head(b); err != nil {
		return err
	}
	resp, err := s.do(http.MethodDelete, s.key(b), nil, nil, 0, nil)
	if err != nil {
		return fmt.Errorf("cas: s3 delete: %w", err)
	}
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return s3Error("delete", resp)
	}
	goutils.CloseQuietly(resp.Body)
	return nil
}

func (s *S3Backend) Walk(ctx context.Context, fn func(b Blob, info BlobInfo) error) error {
	q := url.Values{"list-type": {"2"}, "prefix": {s.cfg.Prefix}}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		resp, err := s.do(http.MethodGet, "", q, nil, 0, nil)
		if err != nil {
			return fmt.Errorf("cas: s3 list: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			return s3Error("list", resp)
		}
		var page struct {
			Contents []struct {
				Key          string    `xml:"Key"`
				Size         int64     `xml:"Size"`
				LastModified time.Time `xml:"LastModified"`
			} `xml:"Contents"`
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
		}
		err = xml.NewDecoder(resp.Body).Decode(&page)
		goutils.CloseQuietly(resp.Body)
		if err != nil {
			return fmt.Errorf("cas: s3 list: %w", err)
		}
		for _, c := range page.Contents {
			hash, gz := strings.CutSuffix(path.Base(c.Key), gzSuffix)
			if !ValidHash(hash) || c.Key != s.key(Blob{Hash: hash, Gzip: gz}) {
				continue
			}
			if err := fn(Blob{Hash: hash, Gzip: gz}, BlobInfo{Size: c.Size, ModTime: c.LastModified}); err != nil {
				return err
			}
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			return nil
		}
		q.Set("continuation-token", page.NextContinuationToken)
	}
}

// rangeReader reads a remote blob of a known size through requests from an
// offset: a seek drops the open answer, the next read asks from the new
// offset.
type rangeReader struct {
	size int64
	get  func(off int64) (io.ReadCloser, error)
	off  int64
	body io.ReadCloser
}

func (r *rangeReader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	if r.body == nil {
		body, err := r.get(r.off)
		if err != nil {
			return 0, err
		}
		r.body = body
	}
	n, err := r.body.Read(p)
	r.off += int64(n)
	if err == io.EOF && r.off < r.size {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *rangeReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += r.off
	case io.SeekEnd:
		offset += r.size
	default:
		return 0, errors.New("cas: bad whence")
	}
	if offset < 0 {
		return 0, errors.New("cas: negative offset")
	}
	if offset != r.off && r.body != nil {
		goutils.CloseQuietly(r.body)
		r.body = nil
	}
	r.off = offset
	return offset, nil
}

func (r *rangeReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}

// signV4 signs req with AWS Signature Version 4 for S3, with an unsigned
// payload. It signs the host, range and every x-amz-* header.
func signV4(req *http.Request, accessKey, secretKey, region string, now time.Time) {
	amzDate := now.UTC().Format("20060102T150405Z")
	date := amzDate[:8]
	if req.Header.Get("X-Amz-Content-Sha256") == "" {
		req.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	}
	req.Header.Set("X-Amz-Date", amzDate)

	headers := map[string]string{"host": req.URL.Host}
	for k, v := range req.Header {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-amz-") || lk == "range" {
			headers[lk] = strings.TrimSpace(strings.Join(v, ","))
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonHeaders strings.Builder
	for _, k := range names {
		canonHeaders.WriteString(k + ":" + headers[k] + "\n")
	}
	signed := strings.Join(names, ";")

	q := req.URL.Query()
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var query []string
	for _, k := range keys {
		vs := q[k]
		sort.Strings(vs)
		for _, v := range vs {
			query = append(query, uriEncode(k, true)+"="+uriEncode(v, true))
		}
	}
	canonPath := req.URL.EscapedPath()
	if p, err := url.PathUnescape(canonPath); err == nil {
		canonPath = uriEncode(p, false)
	}
	if canonPath == "" {
		canonPath = "/"
	}
	canonical := strings.Join([]string{req.Method, canonPath, strings.Join(query, "&"),
		canonHeaders.String(), signed, req.Header.Get("X-Amz-Content-Sha256")}, "\n")

	scope := date + "/" + region + "/s3/aws4_request"
	sum := sha256.Sum256([]byte(canonical))
	toSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	key := hmacSHA256([]byte("AWS4"+secretKey), date)
	for _, part := range []string{region, "s3", "aws4_request"} {
		key = hmacSHA256(key, part)
	}
	sig := hex.EncodeToString(hmacSHA256(key, toSign))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+accessKey+"/"+scope+
		", SignedHeaders="+signed+", Signature="+sig)
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

// uriEncode percent-encodes s as SigV4 wants: every byte but A-Z a-z 0-9
// - _ . ~ (and / unless encodeSlash).
func uriEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' ||
			c == '-' || c == '_' || c == '.' || c == '~' || (c == '/' && !encodeSlash) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

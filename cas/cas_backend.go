package cas

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
)

// CASBackend keeps blobs in a namespace of another cas-storage server,
// through its API: put, read (with Range), delete, list. That server names an
// object by the hash of its bytes, so it keeps plain blobs only (it may
// compress them itself). Its API key needs READ, CREATE and DELETE, and the
// server must allow deletes (objects cannot be moved off it otherwise). The
// remote namespace must not be used by anything else: the orphan collection
// removes what has no record here.
type CASBackend struct {
	base   string
	key    string
	client *http.Client
}

func (c *CASBackend) setMetrics(m *backendMetrics) { c.client = meteredClient(c.client, m) }

// CASConfig configures a CASBackend.
type CASConfig struct {
	URL    string // of the server, e.g. https://cas2.example:8080
	APIKey string
	TLS    *tls.Config // nil: the system's
	Client *http.Client
}

// NewCASBackend returns a Backend on the namespace of cfg.APIKey at cfg.URL.
func NewCASBackend(cfg CASConfig) (*CASBackend, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("cas: remote cas: url %q", cfg.URL)
	}
	if cfg.APIKey == "" {
		return nil, errors.New("cas: remote cas: api key required")
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Transport: backendTransport(cfg.TLS)}
	}
	return &CASBackend{base: strings.TrimSuffix(cfg.URL, "/"), key: cfg.APIKey, client: cfg.Client}, nil
}

// PlainOnly: the remote names blobs by the hash of their bytes.
func (c *CASBackend) PlainOnly() bool { return true }

func (c *CASBackend) do(method, path string, body io.Reader, size int64, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(context.Background(), method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set("X-API-Key", c.key)
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, unavailableError{fmt.Errorf("cas: remote cas %s: %w", method, err)}
	}
	return resp, nil
}

// casError describes a failed answer.
func casError(op string, resp *http.Response) error {
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return unavailableIf(resp.StatusCode, fmt.Errorf("cas: remote cas %s: %s: %s", op, resp.Status, strings.TrimSpace(string(msg))))
}

func (c *CASBackend) Import(path string, b Blob, _ time.Time) error {
	if b.Gzip {
		return fmt.Errorf("%w: remote cas keeps plain blobs only", ErrPermanent)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(f)
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	resp, err := c.do(http.MethodPut, "/objects", f, fi.Size(), http.Header{"Content-Type": {"application/octet-stream"}})
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		return fmt.Errorf("%w: %v", ErrPermanent, casError("put", resp))
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return casError("put", resp)
	}
	var res PutResult
	err = json.NewDecoder(resp.Body).Decode(&res)
	goutils.CloseQuietly(resp.Body)
	if err != nil {
		return fmt.Errorf("cas: remote cas put: %w", err)
	}
	if res.Hash != b.Hash {
		return fmt.Errorf("cas: remote cas stored %s as %s", b.Hash, res.Hash)
	}
	_ = f.Close()
	_ = os.Remove(path)
	return nil
}

func (c *CASBackend) Stat(b Blob) (BlobInfo, error) {
	if b.Gzip || !ValidHash(b.Hash) {
		return BlobInfo{}, ErrNotFound
	}
	resp, err := c.do(http.MethodHead, "/objects/"+b.Hash, nil, 0, nil)
	if err != nil {
		return BlobInfo{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return BlobInfo{}, casError("head", resp)
	}
	goutils.CloseQuietly(resp.Body)
	info := BlobInfo{Size: resp.ContentLength}
	if t, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		info.ModTime = t
	}
	return info, nil
}

func (c *CASBackend) Open(b Blob) (io.ReadSeekCloser, BlobInfo, error) {
	info, err := c.Stat(b)
	if err != nil {
		return nil, BlobInfo{}, err
	}
	return &rangeReader{size: info.Size, get: func(off int64) (io.ReadCloser, error) {
		resp, err := c.do(http.MethodGet, "/objects/"+b.Hash, nil, 0, http.Header{"Range": {fmt.Sprintf("bytes=%d-", off)}})
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			return nil, casError("get", resp)
		}
		if resp.StatusCode == http.StatusOK && off > 0 {
			goutils.CloseQuietly(resp.Body)
			return nil, errors.New("cas: remote cas ignored a range request")
		}
		return resp.Body, nil
	}}, info, nil
}

func (c *CASBackend) Remove(b Blob) error {
	if b.Gzip || !ValidHash(b.Hash) {
		return ErrNotFound
	}
	// Our copy is the only user of the remote object: remove it whatever
	// its last-put time.
	before := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
	resp, err := c.do(http.MethodDelete, "/objects/"+b.Hash+"?unused_before="+url.QueryEscape(before), nil, 0, nil)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return casError("delete", resp)
	}
	var res DeleteResult
	err = json.NewDecoder(resp.Body).Decode(&res)
	goutils.CloseQuietly(resp.Body)
	if err != nil {
		return fmt.Errorf("cas: remote cas delete: %w", err)
	}
	if !res.Deleted {
		return fmt.Errorf("cas: remote cas kept %s", b.Hash)
	}
	return nil
}

func (c *CASBackend) Walk(ctx context.Context, fn func(b Blob, info BlobInfo) error) error {
	after := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		q := url.Values{"limit": {strconv.Itoa(MaxListLimit)}}
		if after != "" {
			q.Set("after", after)
		}
		resp, err := c.do(http.MethodGet, "/list?"+q.Encode(), nil, 0, nil)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			return casError("list", resp)
		}
		var page ListPage
		err = json.NewDecoder(resp.Body).Decode(&page)
		goutils.CloseQuietly(resp.Body)
		if err != nil {
			return fmt.Errorf("cas: remote cas list: %w", err)
		}
		for _, e := range page.Objects {
			if err := fn(Blob{Hash: e.Hash}, BlobInfo{Size: e.Size, ModTime: e.LastPut}); err != nil {
				return err
			}
		}
		if page.Next == "" {
			return nil
		}
		after = page.Next
	}
}

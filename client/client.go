// Package client is the HTTP client for cas-storage:
// put, fetch and delete immutable objects, manage their labels, and back up
// and restore a namespace.
package client

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/m-szalik/goutils"

	"github.com/m-szalik/cas-storage/cas"
)

// Client talks to a cas-storage instance.
type Client struct {
	base   string
	apiKey string
	tls    *tls.Config
	http   *http.Client
}

// Option configures a Client.
type Option func(*Client)

// WithAPIKey sends key as X-API-Key on every request.
func WithAPIKey(key string) Option {
	return func(c *Client) { c.apiKey = key }
}

// WithTLSConfig uses cfg for https connections (a custom CA, or skipping the
// verification for a port-forward).
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *Client) { c.tls = cfg }
}

// New returns a client for baseURL (e.g. http://cas-storage:8080). The HTTP
// client has no total timeout: it would cut off OpenObject's streamed body and
// PutStream's arbitrarily large upload (a whole archived document) after 60s. Instead only the connection phases are bounded; per-call contexts remain
// the cancellation mechanism.
func New(baseURL string, opts ...Option) *Client {
	c := &Client{base: strings.TrimRight(baseURL, "/")}
	for _, o := range opts {
		o(c)
	}
	c.http = &http.Client{
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			ResponseHeaderTimeout: 60 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			TLSClientConfig:       c.tls,
		},
	}
	return c
}

// do sends req with the API key.
func (c *Client) do(req *http.Request) (*http.Response, error) {
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
	return c.http.Do(req)
}

// PutObject stores body and returns its content hash.
func (c *Client) PutObject(ctx context.Context, body []byte) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/objects", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.do(req)
	if err != nil {
		return "", err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("storage: put object: %s", resp.Status)
	}
	var res cas.PutResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return "", fmt.Errorf("storage: decode put result: %w", err)
	}
	return res.Hash, nil
}

// GetObject fetches the object stored under hash. It returns an error when the
// object is absent or the request fails.
func (c *Client) GetObject(ctx context.Context, hash string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/objects/"+hash, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("storage: get object %s: %s", hash, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

// HeadObject reports whether the object under hash exists. A 404 returns
// (false, nil); any other non-2xx status is an error.
func (c *Client) HeadObject(ctx context.Context, hash string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.base+"/objects/"+hash, nil)
	if err != nil {
		return false, err
	}
	resp, err := c.do(req)
	if err != nil {
		return false, err
	}
	defer goutils.CloseQuietly(resp.Body)
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("storage: head object %s: %s", hash, resp.Status)
	}
}

// DeleteObject removes the object under hash unless it was put at or after
// unusedBefore. It answers the object's size and whether it was removed; an
// absent object is (0, false, nil). The storage must allow deletes
// (STORAGE_ALLOW_DELETE).
func (c *Client) DeleteObject(ctx context.Context, hash string, unusedBefore time.Time) (size int64, deleted bool, err error) {
	u := c.base + "/objects/" + hash + "?unused_before=" + url.QueryEscape(unusedBefore.UTC().Format(time.RFC3339))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return 0, false, err
	}
	resp, err := c.do(req)
	if err != nil {
		return 0, false, err
	}
	defer goutils.CloseQuietly(resp.Body)
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return 0, false, nil
	default:
		return 0, false, fmt.Errorf("storage: delete object %s: %s", hash, resp.Status)
	}
	var res cas.DeleteResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return 0, false, fmt.Errorf("storage: decode delete result: %w", err)
	}
	return res.Size, res.Deleted, nil
}

// OpenObject streams the object under hash. The caller must close the returned
// reader. It returns an error when the object is absent or the request fails.
func (c *Client) OpenObject(ctx context.Context, hash string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/objects/"+hash, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		goutils.CloseQuietly(resp.Body)
		return nil, fmt.Errorf("storage: get object %s: %s", hash, resp.Status)
	}
	return resp.Body, nil
}

// PutStream stores the bytes read from r and returns the content hash. Unlike
// PutObject it does not buffer the whole object in memory, so it can mirror a
// large document straight from another storage's GET body.
func (c *Client) PutStream(ctx context.Context, r io.Reader) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/objects", r)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.do(req)
	if err != nil {
		return "", err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("storage: put object: %s", resp.Status)
	}
	var res cas.PutResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return "", fmt.Errorf("storage: decode put result: %w", err)
	}
	return res.Hash, nil
}

// Labels returns the labels of the object under hash. It returns an error when
// the object is absent or the request fails.
func (c *Client) Labels(ctx context.Context, hash string) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/objects/"+hash+"/labels", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("storage: labels %s: %s", hash, resp.Status)
	}
	var labels map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&labels); err != nil {
		return nil, fmt.Errorf("storage: decode labels: %w", err)
	}
	return labels, nil
}

// SetLabel sets the label key to value on the object under hash.
func (c *Client) SetLabel(ctx context.Context, hash, key, value string) error {
	return c.label(ctx, http.MethodPut, hash, key, strings.NewReader(value))
}

// DeleteLabel removes the label key from the object under hash; removing a
// label it does not have is no error.
func (c *Client) DeleteLabel(ctx context.Context, hash, key string) error {
	return c.label(ctx, http.MethodDelete, hash, key, nil)
}

// errNoReplaceLabels is a server without PUT /objects/{hash}/labels.
var errNoReplaceLabels = errors.New("storage: server cannot replace labels at once")

// ReplaceLabels makes the labels of the object under hash exactly labels
// (none removes them all), in one request and one commit on the server.
func (c *Client) ReplaceLabels(ctx context.Context, hash string, labels map[string]string) error {
	if labels == nil {
		labels = map[string]string{}
	}
	body, err := json.Marshal(labels)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.base+"/objects/"+hash+"/labels", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(resp.Body)
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusMethodNotAllowed:
		return errNoReplaceLabels
	default:
		return fmt.Errorf("storage: replace labels on %s: %s", hash, resp.Status)
	}
}

// label sends a PUT or DELETE to /objects/{hash}/labels/{key}.
func (c *Client) label(ctx context.Context, method, hash, key string, body io.Reader) error {
	u := c.base + "/objects/" + hash + "/labels/" + url.PathEscape(key)
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("storage: %s label %s on %s: %s", strings.ToLower(method), key, hash, resp.Status)
	}
	return nil
}

// FindByLabels returns, sorted, the hashes of the objects that carry every
// label in sel; an empty value matches any value of that key.
func (c *Client) FindByLabels(ctx context.Context, sel map[string]string) ([]string, error) {
	q := url.Values{}
	for k, v := range sel {
		if v == "" {
			q.Add("label", k)
		} else {
			q.Add("label", k+"="+v)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/objects?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("storage: find by labels: %s", resp.Status)
	}
	var res cas.FindResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("storage: decode find result: %w", err)
	}
	return res.Hashes, nil
}

// ListObjects returns a page of the key's namespace's objects with their
// metadata, in hash order, selected by o (labels: an empty value matches any
// value). Pass the page's Next as o.After for the next one; the last page has
// none.
func (c *Client) ListObjects(ctx context.Context, o cas.ListOptions) (cas.ListPage, error) {
	var page cas.ListPage
	q := url.Values{}
	for k, v := range o.Labels {
		if v == "" {
			q.Add("label", k)
		} else {
			q.Add("label", k+"="+v)
		}
	}
	if !o.UnusedBefore.IsZero() {
		q.Set("unused_before", o.UnusedBefore.UTC().Format(time.RFC3339))
	}
	if o.After != "" {
		q.Set("after", o.After)
	}
	if o.Limit > 0 {
		q.Set("limit", strconv.Itoa(o.Limit))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/list?"+q.Encode(), nil)
	if err != nil {
		return page, err
	}
	resp, err := c.do(req)
	if err != nil {
		return page, err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return page, fmt.Errorf("storage: list objects: %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		return page, fmt.Errorf("storage: decode object list: %w", err)
	}
	return page, nil
}

// ErrBackupExpired is answered for an incremental backup from a token the
// server no longer covers: take a full backup.
var ErrBackupExpired = errors.New("storage: backup token expired, take a full backup")

// Backup streams a tar backup of the key's namespace: full when since is "",
// otherwise incremental since that token (of an earlier backup). With blobs
// false, objects stored as files on the server are left out. It answers the
// stream (the caller closes it) and the token of this backup.
func (c *Client) Backup(ctx context.Context, since string, blobs bool) (io.ReadCloser, string, error) {
	q := url.Values{}
	if since != "" {
		q.Set("since", since)
	}
	if !blobs {
		q.Set("blobs", "false")
	}
	u := c.base + "/backup"
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.do(req)
	if err != nil {
		return nil, "", err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return resp.Body, resp.Header.Get("X-Backup-Token"), nil
	case http.StatusGone:
		goutils.CloseQuietly(resp.Body)
		return nil, "", ErrBackupExpired
	default:
		goutils.CloseQuietly(resp.Body)
		return nil, "", fmt.Errorf("storage: backup: %s", resp.Status)
	}
}

// RestoreResult counts what Restore applied.
type RestoreResult struct {
	Manifest cas.BackupManifest
	Objects  int // objects put
	Labels   int // objects whose labels were set
	Deleted  int // objects deleted (absent ones not counted)
}

// Restore applies one backup (a tar stream from Backup) to the key's
// namespace through the ordinary API: it puts the objects, sets each listed
// object's labels to exactly the backed-up ones and deletes the objects the
// backup lists as deleted (which needs DELETE and a server allowing deletes).
// Apply a full backup first, then its incrementals in order: with prevToken,
// the token of the backup applied before, an incremental backup that does not
// continue it is refused before anything is applied.
func (c *Client) Restore(ctx context.Context, r io.Reader, prevToken string) (RestoreResult, error) {
	var res RestoreResult
	tr := tar.NewReader(r)
	for first := true; ; first = false {
		h, err := tr.Next()
		if err == io.EOF {
			if first {
				return res, errors.New("storage: restore: empty archive")
			}
			return res, nil
		}
		if err != nil {
			return res, fmt.Errorf("storage: restore: %w", err)
		}
		name := h.Name
		if first != (name == "manifest.json") {
			return res, fmt.Errorf("storage: restore: %s: manifest.json must come first, once", name)
		}
		switch {
		case first:
			if err := json.NewDecoder(tr).Decode(&res.Manifest); err != nil {
				return res, fmt.Errorf("storage: restore: manifest: %w", err)
			}
			m := res.Manifest
			if m.Format != cas.BackupFormat {
				return res, fmt.Errorf("storage: restore: backup format %d, want %d", m.Format, cas.BackupFormat)
			}
			if prevToken != "" && m.Kind == "incremental" && m.Since != prevToken {
				return res, fmt.Errorf("storage: restore: incremental backup since %s does not follow token %s", m.Since, prevToken)
			}
		case strings.HasPrefix(name, "objects/"):
			want := strings.TrimPrefix(name, "objects/")
			got, err := c.PutStream(ctx, tr)
			if err != nil {
				return res, fmt.Errorf("storage: restore %s: %w", want, err)
			}
			if got != want {
				return res, fmt.Errorf("storage: restore %s: content hashes to %s", want, got)
			}
			res.Objects++
		case strings.HasPrefix(name, "labels/") && strings.HasSuffix(name, ".json"):
			hash := strings.TrimSuffix(strings.TrimPrefix(name, "labels/"), ".json")
			var want map[string]string
			if err := json.NewDecoder(tr).Decode(&want); err != nil {
				return res, fmt.Errorf("storage: restore labels of %s: %w", hash, err)
			}
			if err := c.replaceLabels(ctx, hash, want); err != nil {
				return res, fmt.Errorf("storage: restore labels of %s: %w", hash, err)
			}
			res.Labels++
		case name == "deleted.txt":
			sc := bufio.NewScanner(tr)
			for sc.Scan() {
				hash := strings.TrimSpace(sc.Text())
				if hash == "" {
					continue
				}
				// A future cut-off: deleted whenever it was put.
				_, deleted, err := c.DeleteObject(ctx, hash, time.Now().Add(time.Hour))
				if err != nil {
					return res, fmt.Errorf("storage: restore: %w", err)
				}
				if deleted {
					res.Deleted++
				}
			}
			if err := sc.Err(); err != nil {
				return res, fmt.Errorf("storage: restore: deleted.txt: %w", err)
			}
		default:
			return res, fmt.Errorf("storage: restore: unknown entry %s", name)
		}
	}
}

// replaceLabels makes the object's labels exactly want: in one request, or
// label by label on a server without PUT /objects/{hash}/labels.
func (c *Client) replaceLabels(ctx context.Context, hash string, want map[string]string) error {
	err := c.ReplaceLabels(ctx, hash, want)
	if !errors.Is(err, errNoReplaceLabels) {
		return err
	}
	have, err := c.Labels(ctx, hash)
	if err != nil {
		return err
	}
	for k := range have {
		if _, ok := want[k]; !ok {
			if err := c.DeleteLabel(ctx, hash, k); err != nil {
				return err
			}
		}
	}
	for k, v := range want {
		if have[k] != v {
			if err := c.SetLabel(ctx, hash, k, v); err != nil {
				return err
			}
		}
	}
	return nil
}

// Status answers the server's version and uptime and the status of the
// key's namespace (needs STATUS).
func (c *Client) Status(ctx context.Context) (cas.Status, error) {
	var st cas.Status
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/status", nil)
	if err != nil {
		return st, err
	}
	resp, err := c.do(req)
	if err != nil {
		return st, err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("storage: status: %s", resp.Status)
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return st, fmt.Errorf("storage: decode status: %w", err)
	}
	return st, nil
}

// Metrics answers the Prometheus text of the key's namespace and the
// instance-wide metrics (needs STATUS).
func (c *Client) Metrics(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/metrics", nil)
	if err != nil {
		return "", err
	}
	resp, err := c.do(req)
	if err != nil {
		return "", err
	}
	defer goutils.CloseQuietly(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("storage: metrics: %s", resp.Status)
	}
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

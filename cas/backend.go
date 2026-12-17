package cas

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/m-szalik/goutils"
)

// ErrUnavailable is matched (errors.Is) by a backend's failure to answer at
// all: network, TLS, timeout, an overloaded or failing server (429, 5xx).
// The blob may well be there: asking again later can succeed.
var ErrUnavailable = errors.New("backend unavailable")

// unavailableError marks err as ErrUnavailable, keeping its message.
type unavailableError struct{ err error }

func (e unavailableError) Error() string        { return e.err.Error() }
func (e unavailableError) Unwrap() error        { return e.err }
func (e unavailableError) Is(target error) bool { return target == ErrUnavailable }

// unavailableIf marks err as ErrUnavailable when status says the server
// could not answer now.
func unavailableIf(status int, err error) error {
	if status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
		return unavailableError{err}
	}
	return err
}

// Blob names one stored form of an object: its plain bytes or, with Gzip,
// their gzip compression.
type Blob struct {
	Hash string
	Gzip bool
}

// BlobInfo describes a stored blob.
type BlobInfo struct {
	// Size is the number of stored bytes (compressed for a gzip blob).
	Size int64
	// ModTime is when the blob was last put; Delete's unused_before check
	// relies on it.
	ModTime time.Time
}

// Backend is where a Store keeps its blobs: a storage provider (a file
// system, S3, another cas-storage). It only stores and serves bytes under
// a Blob name; hashing, deduplication, compression, labels and locking stay
// in the Store, which also serialises the calls for one hash.
//
// Every method answers ErrNotFound for a blob that does not exist, and must
// be safe for concurrent use.
type Backend interface {
	// Import moves the local file at path in as b, with modification time
	// mtime, atomically and durably: once it returns, b is readable and
	// survives a crash. On success path is gone. An existing b is replaced
	// (the Store imports over one only to repair a crash leftover).
	Import(path string, b Blob, mtime time.Time) error
	// Open returns b's content (the caller closes it) and its info.
	Open(b Blob) (io.ReadSeekCloser, BlobInfo, error)
	// Stat answers b's info.
	Stat(b Blob) (BlobInfo, error)
	// Remove deletes b.
	Remove(b Blob) error
	// Walk calls fn for every stored blob until fn or ctx fails. Blobs added
	// or removed meanwhile may or may not be seen.
	Walk(ctx context.Context, fn func(b Blob, info BlobInfo) error) error
}

// closeBody reads what is left of a small response body before closing it, so
// the connection goes back to the idle pool (Go before 1.27 closes a
// connection whose body was not read to the end).
func closeBody(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
	goutils.CloseQuietly(body)
}

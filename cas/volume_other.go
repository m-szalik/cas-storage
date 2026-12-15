//go:build !unix

package cas

// volumeOf cannot tell the file system's size on this platform.
func volumeOf(string) (total, free int64, ok bool) { return 0, 0, false }

package cas

// An object may have mirror copies besides its primary copy (where its
// record says): copies of its stored bytes on other backends, made by the
// mirror replicators (see replicators.go). They are listed in its record
// (see record.encode), so they change in the same commit as the record. A
// copy is always a file on a backend (never inline), and never on the
// backend of the primary copy. A copy's blob not listed is an orphan.

// copyLen is the length of a copy in a record: loc, flags, stored size.
const copyLen = 1 + 1 + 8

// blobCopy is a copy of an object on a backend.
type blobCopy struct {
	loc    uint8
	gzip   bool
	stored int64
}

func (c blobCopy) blob(hash string) Blob { return Blob{Hash: hash, Gzip: c.gzip} }

// copyAt answers the copy on loc of cs, if any.
func copyAt(cs []blobCopy, loc uint8) (blobCopy, bool) {
	for _, c := range cs {
		if c.loc == loc {
			return c, true
		}
	}
	return blobCopy{}, false
}

// withoutCopy answers cs without the copy on loc (a new slice).
func withoutCopy(cs []blobCopy, loc uint8) []blobCopy {
	var out []blobCopy
	for _, c := range cs {
		if c.loc != loc {
			out = append(out, c)
		}
	}
	return out
}

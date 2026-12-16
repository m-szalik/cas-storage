//go:build !linux

package cas

import (
	"os"
	"path/filepath"

	"github.com/m-szalik/goutils"
)

// syncFS makes files (written and renamed under dir) durable: without
// syncfs(2), each file and each of their directories is synced.
func syncFS(_ string, files []string) error {
	dirs := map[string]bool{}
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			return err
		}
		err = f.Sync()
		goutils.CloseQuietly(f)
		if err != nil {
			return err
		}
		dirs[filepath.Dir(name)] = true
	}
	for d := range dirs {
		if err := syncDir(d); err != nil {
			return err
		}
	}
	return nil
}

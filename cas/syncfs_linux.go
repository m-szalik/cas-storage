package cas

import (
	"os"

	"github.com/m-szalik/goutils"
	"golang.org/x/sys/unix"
)

// syncFS flushes the file system holding dir with one syncfs(2), making the
// files written and renamed there durable; files are the ones that must be
// (only other platforms sync them one by one).
func syncFS(dir string, _ []string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(f)
	return unix.Syncfs(int(f.Fd()))
}

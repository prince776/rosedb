//dst:simulated

package rosedb

import (
	"os"
	"path/filepath"

	"github.com/gofrs/flock"
	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/realworld"
)

// worldFor returns the World the database runs in, DirPath relative to
// the root of its filesystem, and DirPath as an ordinary path when the
// World is the real one rosedb made (else ""). With no World it is the
// real World rooted at DirPath's parent (created if missing, as upstream's
// MkdirAll did), which holds the merge directory beside DirPath too.
// (Rooted higher, os.Root refuses absolute symlinks on the way, such as
// macOS's /var.)
func worldFor(o Options) (w *dst.World, dir, realDir string, err error) {
	if o.World != nil {
		return o.World, o.DirPath, "", nil
	}
	abs, err := filepath.Abs(o.DirPath)
	if err != nil {
		return nil, "", "", err
	}
	parent := filepath.Dir(abs)
	if err := os.MkdirAll(parent, os.ModePerm); err != nil { //dst:ok the real World's root
		return nil, "", "", err
	}
	return realworld.New(realworld.Options{Dir: parent}), filepath.Base(abs), abs, nil
}

// dirLock is the lock on a database directory, held while it is open.
type dirLock interface{ Unlock() error }

type noLock struct{}

func (noLock) Unlock() error { return nil }

// lockDir takes the directory's lock file. On the real World it is
// flock(2), through gofrs/flock as upstream does. In a World rosedb was
// given there is no lock yet (to come: go-dst-kit file locks).
func lockDir(w *dst.World, dir, realDir string) (dirLock, bool, error) {
	if realDir == "" {
		return noLock{}, true, nil
	}
	l := flock.New(filepath.Join(realDir, fileLockName))
	held, err := l.TryLock()
	return l, held, err
}

//dst:simulated

package rosedb

import (
	"errors"
	"os"
	"path"
	"path/filepath"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/realworld"
)

// worldFor returns the World the database runs in and DirPath relative to
// the root of its filesystem. With no World it is the real World rooted at
// DirPath's parent (created if missing, as upstream's MkdirAll did), which
// holds the merge directory beside DirPath too. (Rooted higher, os.Root
// refuses absolute symlinks on the way, such as macOS's /var.)
func worldFor(o Options) (w *dst.World, dir string, err error) {
	if o.World != nil {
		return o.World, o.DirPath, nil
	}
	abs, err := filepath.Abs(o.DirPath)
	if err != nil {
		return nil, "", err
	}
	parent := filepath.Dir(abs)
	if err := os.MkdirAll(parent, os.ModePerm); err != nil { //dst:ok the real World's root
		return nil, "", err
	}
	return realworld.New(realworld.Options{Dir: parent}), filepath.Base(abs), nil
}

// dirLock is the lock on a database directory, held while it is open.
type dirLock interface{ Unlock() error }

type unlockFunc func() error

func (u unlockFunc) Unlock() error { return u() }

// lockDir takes the directory's lock file, as upstream's gofrs/flock
// TryLock did: flock(2) in the real World, the simulated disk's lock (gone
// with a crash or a kill) in a simulated one. hold is false if another
// instance has it.
func lockDir(w *dst.World, dir string) (lock dirLock, hold bool, err error) {
	if bug("no-dir-lock") {
		return unlockFunc(func() error { return nil }), true, nil
	}
	unlock, err := dst.LockFile(w.FS(), path.Join(dir, fileLockName))
	switch {
	case errors.Is(err, dst.ErrLocked):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	}
	return unlockFunc(unlock), true, nil
}

// mark records a situation for the DST harness (Options.mark); nil
// outside it.
func (o *Options) markf(name string) {
	if o.mark != nil {
		o.mark(name)
	}
}

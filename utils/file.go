package utils

import (
	"path"

	"github.com/prince776/go-dst-kit/dst"
)

// DirSize returns the total size of the files under dirPath.
func DirSize(fsys dst.FS, dirPath string) (int64, error) {
	info, err := fsys.Stat(dirPath)
	if err != nil {
		return 0, err
	}
	if !info.IsDir() {
		return info.Size(), nil
	}
	entries, err := fsys.ReadDir(dirPath)
	if err != nil {
		return 0, err
	}
	var size int64
	for _, e := range entries {
		n, err := DirSize(fsys, path.Join(dirPath, e.Name()))
		if err != nil {
			return 0, err
		}
		size += n
	}
	return size, nil
}

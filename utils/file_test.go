package utils

import (
	"os"
	"testing"

	"github.com/prince776/go-dst-kit/realworld"

	"github.com/stretchr/testify/assert"
)

func TestDirSize(t *testing.T) {
	dir, _ := os.Getwd()
	dirSize, err := DirSize(realworld.New(realworld.Options{Dir: dir}).FS(), ".")
	assert.NoError(t, err)
	assert.Positive(t, dirSize)
}

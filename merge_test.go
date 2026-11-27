package rosedb

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB_Merge_1_Empty(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	err = db.Merge(false)
	assert.NoError(t, err)
}

func TestDB_Merge_2_All_Invalid(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 0; i < 100000; i++ {
		err := db.Delete(utils.GetTestKey(i))
		assert.NoError(t, err)
	}

	err = db.Merge(false)
	assert.NoError(t, err)

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()

	stat := db2.Stat()
	assert.Equal(t, 0, stat.KeysNum)
}

func TestDB_Merge_3_All_Valid(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}

	err = db.Merge(false)
	assert.NoError(t, err)

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()

	for i := 0; i < 100000; i++ {
		val, err := db2.Get(utils.GetTestKey(i))
		assert.NoError(t, err)
		assert.NotNil(t, val)
	}
}

func TestDB_Merge_4_Twice(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}

	err = db.Merge(false)
	assert.NoError(t, err)
	err = db.Merge(false)
	assert.NoError(t, err)

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()

	for i := 0; i < 100000; i++ {
		val, err := db2.Get(utils.GetTestKey(i))
		assert.NoError(t, err)
		assert.NotNil(t, val)
	}
}

func TestDB_Merge_5_Mixed(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 100000; i < 300000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 100000; i < 200000; i++ {
		err := db.Delete(utils.GetTestKey(i))
		assert.NoError(t, err)
	}

	err = db.Merge(false)
	assert.NoError(t, err)

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	stat := db2.Stat()
	assert.Equal(t, 200000, stat.KeysNum)
}

func TestDB_Merge_6_Appending(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 0; i < 100000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 100000; i < 300000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.NoError(t, err)
	}
	for i := 100000; i < 200000; i++ {
		err := db.Delete(utils.GetTestKey(i))
		assert.NoError(t, err)
	}

	wg := sync.WaitGroup{}
	m := sync.Map{}
	wg.Add(10)
	for i := 0; i < 10; i++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 10000; i++ {
				key := utils.GetTestKey(rand.Int())
				m.Store(string(key), struct{}{})
				e := db.Put(key, utils.RandomValue(128))
				assert.NoError(t, e)
			}
		}()
	}

	err = db.Merge(false)
	assert.NoError(t, err)

	wg.Wait()

	_ = db.Close()
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
	}()
	stat := db2.Stat()
	var count int
	m.Range(func(key, value any) bool {
		count++
		return true
	})
	assert.Equal(t, 200000+count, stat.KeysNum)
}

func TestDB_Multi_Open_Merge(t *testing.T) {
	options := DefaultOptions
	kvs := make(map[string][]byte)
	for i := 0; i < 5; i++ {
		db, err := Open(options)
		assert.NoError(t, err)

		for i := 0; i < 10000; i++ {
			key := utils.GetTestKey(rand.Int())
			value := utils.RandomValue(128)
			kvs[string(key)] = value
			err = db.Put(key, value)
			assert.NoError(t, err)
		}

		err = db.Merge(false)
		assert.NoError(t, err)
		err = db.Close()
		assert.NoError(t, err)
	}
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	for key, value := range kvs {
		v, err := db.Get([]byte(key))
		assert.NoError(t, err)
		assert.Equal(t, value, v)
	}
	assert.Equal(t, len(kvs), db.index.Size())
}

func TestDB_Merge_ReopenAfterDone(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	kvs := make(map[string][]byte)
	for i := 0; i < 200000; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(128)
		kvs[string(key)] = value
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	err = db.Merge(true)
	assert.NoError(t, err)
	_, err = os.Stat(mergeDirPath(options.DirPath))
	assert.True(t, os.IsNotExist(err))

	for key, value := range kvs {
		v, err := db.Get([]byte(key))
		assert.NoError(t, err)
		assert.Equal(t, value, v)
	}
	assert.Equal(t, len(kvs), db.index.Size())
}

func TestDB_Merge_Concurrent_Put(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	wg := sync.WaitGroup{}
	m := sync.Map{}
	wg.Add(11)
	for i := 0; i < 10; i++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 10000; i++ {
				key := utils.GetTestKey(rand.Int())
				value := utils.RandomValue(128)
				m.Store(string(key), value)
				e := db.Put(key, value)
				assert.NoError(t, e)
			}
		}()
	}
	go func() {
		defer wg.Done()
		err = db.Merge(true)
		assert.NoError(t, err)
	}()
	wg.Wait()

	_, err = os.Stat(mergeDirPath(options.DirPath))
	assert.True(t, os.IsNotExist(err))

	var count int
	m.Range(func(key, value any) bool {
		v, err := db.Get([]byte(key.(string)))
		assert.NoError(t, err)
		assert.Equal(t, value, v)
		count++
		return true
	})
	assert.Equal(t, count, db.index.Size())
}

// Close waits for a running merge; a merge that starts after Close
// checked must not lose data. Close checked for a running merge without
// db.mu, so a merge could start between the check and Close closing the
// files. That merge, reading the closed log, found nothing to merge,
// marked itself finished, and the next Open installed its empty output
// over every data file it had rotated out: every key was lost.
//
// The test hooks hold each side at that point: the merge starts after
// Close's check and before Close takes db.mu, and the merge reads the log
// only after Close has closed it (or after a second, if Close waits).
func TestDB_Merge_CloseBetweenMergeCheckAndLock(t *testing.T) {
	options := DefaultOptions
	options.DirPath = filepath.Join(t.TempDir(), "rosedb")
	db, err := Open(options)
	require.NoError(t, err)
	values := make(map[int][]byte)
	for i := 0; i < 1000; i++ {
		values[i] = utils.RandomValue(128)
		require.NoError(t, db.Put(utils.GetTestKey(i), values[i]))
	}

	mergeErr := make(chan error, 1)
	mergeUnlocked, closed := make(chan struct{}), make(chan struct{})
	// Each hook acts once: the merge's own temporary database closes too.
	var closeOnce, mergeOnce sync.Once
	testHookCloseBeforeLock = func() {
		closeOnce.Do(func() {
			go func() { mergeErr <- db.Merge(false) }()
			<-mergeUnlocked
		})
	}
	testHookMergeUnlocked = func() {
		mergeOnce.Do(func() {
			close(mergeUnlocked)
			select {
			case <-closed:
			case <-time.After(time.Second):
			}
		})
	}
	defer func() { testHookCloseBeforeLock, testHookMergeUnlocked = nil, nil }()
	require.NoError(t, db.Close())
	close(closed)
	<-mergeErr // nil, or ErrDBClosed: either way no data may be lost
	testHookCloseBeforeLock, testHookMergeUnlocked = nil, nil

	db, err = Open(options)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	lost := 0
	for i, value := range values {
		got, err := db.Get(utils.GetTestKey(i))
		if err != nil || !bytes.Equal(got, value) {
			lost++
		}
	}
	assert.Equal(t, 0, lost, "keys lost, of %d", len(values))
}

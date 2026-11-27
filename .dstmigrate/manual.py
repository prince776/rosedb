# The hand edits after dstmigrate: which World and directory the database
# uses (free functions get them passed in), batch IDs on the World's clock,
# the lock file, and upstream tests adjusted to the changed signatures.
# Each replacement must apply exactly as often as stated.
import re, sys

def edit(path, pairs):
    s = open(path).read()
    for p in pairs:
        old, new, want = (p + (1,))[:3]
        n = s.count(old)
        if n != want:
            sys.exit(f"{path}: {old!r} occurs {n} times, want {want}")
        s = s.replace(old, new)
    open(path, "w").write(s)

edit("options.go", [
    ("	AutoMergeCronExpr string\n}",
     "	AutoMergeCronExpr string\n\n"
     "	// World is the World the database runs in: its files, goroutines,\n"
     "	// locks and clock. Nil is the real World, and DirPath an ordinary\n"
     "	// path. With a World, DirPath is relative to the root of its\n"
     "	// filesystem, and AutoMergeCronExpr must be empty (cron runs on its\n"
     "	// own goroutines and the wall clock).\n"
     "	World *dst.World\n}"),
    ("var nameRand = rand.NewSource(__w.Now().UnixNano())",
     "var nameRand = rand.NewSource(time.Now().UnixNano()) //dst:ok a default directory name, not simulated"),
    ('	"strconv"\n', '	"strconv"\n	"time"\n\n	"github.com/prince776/go-dst-kit/dst"\n'),
])

edit("db.go", [
    ("	fileLock         *flock.Flock\n", "	fileLock         dirLock\n"),
    ("	cronScheduler    *cron.Cron // cron scheduler for auto merge task\n}",
     "	cronScheduler    *cron.Cron // cron scheduler for auto merge task\n"
     "	w                *dst.World // the World the database runs in\n"
     "	dir              string     // DirPath, relative to the World's filesystem\n}"),
    ("	if err := checkOptions(options); err != nil {\n		return nil, err\n	}\n",
     "	if err := checkOptions(options); err != nil {\n		return nil, err\n	}\n"
     "	w, dir, err := worldFor(options)\n	if err != nil {\n		return nil, err\n	}\n"),
    ("__w.FS().Stat(options.DirPath)", "w.FS().Stat(dir)"),
    ("__w.FS().MkdirAll(options.DirPath,", "w.FS().MkdirAll(dir,"),
    ("	fileLock := flock.New(filepath.Join(options.DirPath, fileLockName))\n	hold, err := fileLock.TryLock()\n",
     "	fileLock, hold, err := lockDir(w, dir)\n"),
    ("	if err = loadMergeFiles(options.DirPath); err != nil {", "	if err = loadMergeFiles(w.FS(), dir); err != nil {"),
    ("		encodeHeader: make([]byte, maxLogRecordHeaderSize),\n	}",
     "		encodeHeader: make([]byte, maxLogRecordHeaderSize),\n		w:            w,\n		dir:          dir,\n	}"),
    ("dst.MakeChan[*Event](__w, 100)", "dst.MakeChan[*Event](w, 100)"),
    ("db.watcher = NewWatcher(options.WatchQueueSize)", "db.watcher = newWatcher(w, options.WatchQueueSize)"),
    ("__w.Go(func() { goArg1.sendEvent(goArg2) })", "w.Go(func() { goArg1.sendEvent(goArg2) })"),
    ("		SegmentFileExt: dataFileNameSuffix,\n", "		SegmentFileExt: dataFileNameSuffix,\n		World:          db.w,\n"),
    ("		DirPath:        db.options.DirPath,\n		SegmentSize:    db.options.SegmentSize,", "		DirPath:        db.dir,\n		SegmentSize:    db.options.SegmentSize,"),
    ("	diskSize, err := utils.DirSize(db.options.DirPath)", "	diskSize, err := utils.DirSize(db.w.FS(), db.dir)"),
    ("	mergeFinSegmentId, err := getMergeFinSegmentId(db.options.DirPath)", "	mergeFinSegmentId, err := getMergeFinSegmentId(db.w.FS(), db.dir)"),
    ('	"github.com/gofrs/flock"\n', ''),
    ('	"path/filepath"\n', ''),
])

edit("merge.go", [
    ("	err := loadMergeFiles(db.options.DirPath)", "	err := loadMergeFiles(db.w.FS(), db.dir)"),
    ("	mergePath := mergeDirPath(db.options.DirPath)", "	mergePath := mergeDirPath(db.dir)"),
    ("	if err := __w.FS().RemoveAll(mergePath); err != nil {", "	if err := db.w.FS().RemoveAll(mergePath); err != nil {", 0),
    ("	options.DirPath = mergePath\n", "	options.DirPath = mergePath\n	options.World = db.w\n"),
    ("		SegmentFileExt: hintFileNameSuffix,\n		Sync:           false,\n		BytesPerSync:   0,\n	})\n	if err != nil {\n		return nil, err\n	}\n	mergeDB.hintFile",
     "		SegmentFileExt: hintFileNameSuffix,\n		Sync:           false,\n		BytesPerSync:   0,\n		World:          db.w,\n	})\n	if err != nil {\n		return nil, err\n	}\n	mergeDB.hintFile"),
    ("		DirPath:        db.options.DirPath,\n		SegmentSize:    GB,\n		SegmentFileExt: mergeFinNameSuffix,\n",
     "		DirPath:        db.dir,\n		SegmentSize:    GB,\n		SegmentFileExt: mergeFinNameSuffix,\n		World:          db.w,\n"),
    ("func loadMergeFiles(dirPath string) error {", "func loadMergeFiles(fsys dst.FS, dirPath string) error {"),
    ("__w.FS()", "fsys", 7),
    ("	mergeFinSegmentId, err := getMergeFinSegmentId(mergeDirPath)", "	mergeFinSegmentId, err := getMergeFinSegmentId(fsys, mergeDirPath)"),
    ("func getMergeFinSegmentId(mergePath string) (wal.SegmentID, error) {", "func getMergeFinSegmentId(fsys dst.FS, mergePath string) (wal.SegmentID, error) {"),
    ("		DirPath: db.options.DirPath,\n		// we don't need to rotate the hint file, just write all data to the same file.\n		SegmentSize:    math.MaxInt64,\n		SegmentFileExt: hintFileNameSuffix,\n",
     "		DirPath: db.dir,\n		// we don't need to rotate the hint file, just write all data to the same file.\n		SegmentSize:    math.MaxInt64,\n		SegmentFileExt: hintFileNameSuffix,\n		World:          db.w,\n"),
])
# dstmigrate wrote __w for the mergeDB's RemoveAll in a method of DB: it's
# db.w there (handled above if present); make sure none is left.
for f in ["db.go", "merge.go", "watch.go", "batch.go", "iterator.go", "options.go"]:
    if "__w" in open(f).read() and f != "watch.go":
        sys.exit(f"{f}: __w left")

edit("watch.go", [
    ("	done  dst.Chan[struct{}]\n}", "	done  dst.Chan[struct{}]\n	w     *dst.World\n}"),
    ("func NewWatcher(capacity uint64) *Watcher {\n	return &Watcher{",
     "func NewWatcher(capacity uint64) *Watcher {\n	return newWatcher(realworld.New(realworld.Options{}), capacity)\n}\n\n"
     "func newWatcher(w *dst.World, capacity uint64) *Watcher {\n	return &Watcher{\n		w: w,"),
    ("dst.MakeChan[struct{}](__w, 0)", "dst.MakeChan[struct{}](w, 0)"),
    ('	"github.com/prince776/go-dst-kit/dst"\n', '	"github.com/prince776/go-dst-kit/dst"\n	"github.com/prince776/go-dst-kit/realworld"\n'),
])

edit("batch.go", [
    ("	batchId          *snowflake.Node\n", "	batchId          *batchIDGen\n"),
    ("		node, err := snowflake.NewNode(1)\n		if err != nil {\n			panic(fmt.Sprintf(\"snowflake.NewNode(1) failed: %v\", err))\n		}\n		batch.batchId = node\n",
     "		batch.batchId = newBatchIDGen(1)\n"),
    ("	node, err := snowflake.NewNode(1)\n	if err != nil {\n		panic(fmt.Sprintf(\"snowflake.NewNode(1) failed: %v\", err))\n	}\n	return &Batch{\n		options: DefaultBatchOptions,\n		batchId: node,\n	}",
     "	return &Batch{\n		options: DefaultBatchOptions,\n		batchId: newBatchIDGen(1),\n	}"),
    ("	batchId := b.batchId.Generate()\n", "	batchId := b.batchId.Generate(b.db.w)\n"),
    ('	"fmt"\n', ''),
    ('	"github.com/bwmarrin/snowflake"\n', ''),
])

# utils.DirSize walks the World's FS.
open("utils/file.go", "w").write('''package utils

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
''')

# Upstream tests, on the real World.
edit("utils/file_test.go", [
    ("	dirSize, err := DirSize(dir)", "	dirSize, err := DirSize(realworld.New(realworld.Options{Dir: dir}).FS(), \".\")"),
    ('	"testing"\n', '	"testing"\n\n	"github.com/prince776/go-dst-kit/realworld"\n'),
])
edit("watch_test.go", [("	w, err := db.Watch()\n", "	wc, err := db.Watch()\n	w := wc.Raw()\n", 3)])
edit("examples/watch/main.go", [("eventCh, err := db.Watch()", "watchCh, err := db.Watch()\n	eventCh := watchCh.Raw()")])

# Re-inserted bugs for showing each check fails (DST.md section 4), behind
# dstbugs switches: bug() is always false without the dstbugs build tag.
edit("batch.go", [
    ("	if b.options.Sync || b.db.options.Sync {\n",
     "	if (b.options.Sync || b.db.options.Sync) && !bug(\"skip-commit-sync\") {\n"),
    ("			b.db.index.Put(record.Key, chunkPositions[i])\n",
     "			if !bug(\"stale-index-update\") || b.db.index.Get(record.Key) == nil {\n"
     "				b.db.index.Put(record.Key, chunkPositions[i])\n"
     "			}\n"),
])
edit("db.go", [
    ("			// put the record into the temporary indexRecords\n",
     "			if bug(\"index-without-batch-end\") {\n"
     "				// apply it now, without waiting for its batch's end record\n"
     "				if record.Type == LogRecordNormal {\n"
     "					db.index.Put(record.Key, position)\n"
     "				} else {\n"
     "					db.index.Delete(record.Key)\n"
     "				}\n"
     "				continue\n"
     "			}\n"
     "			// put the record into the temporary indexRecords\n"),
])
edit("merge.go", [
    ("			if indexPos != nil && positionEquals(indexPos, position) {",
     "			if bug(\"merge-copies-stale\") || indexPos != nil && positionEquals(indexPos, position) {"),
])
edit("iterator.go", [
    ("	iterator.skipToNext()\n	return iterator",
     "	iterator.skipToNext()\n"
     "	if bug(\"scan-skips-first\") && iterator.Valid() {\n"
     "		iterator.Next()\n"
     "	}\n"
     "	return iterator"),
])

# Candidate fixes (DST.md section 12), behind dstbugs switches: fix() is
# always false without the dstbugs build tag.
edit("merge.go", [
    ("	mergeFinFile, err := mergeDB.openMergeFinishedFile()\n	if err != nil {\n		return err\n	}\n	_, err = mergeFinFile.Write(encodeMergeFinRecord(prevActiveSegId))\n	if err != nil {\n		return err\n	}\n",
     "	if fix(\"merge-sync\") {\n"
     "		// The merge output must be durable before it is marked finished:\n"
     "		// once it is, the next Open installs it over the originals.\n"
     "		if err := mergeDB.dataFiles.Sync(); err != nil {\n			return err\n		}\n"
     "		if err := mergeDB.hintFile.Sync(); err != nil {\n			return err\n		}\n"
     "	}\n"
     "	mergeFinFile, err := mergeDB.openMergeFinishedFile()\n	if err != nil {\n		return err\n	}\n"
     "	_, err = mergeFinFile.Write(encodeMergeFinRecord(prevActiveSegId))\n	if err != nil {\n		return err\n	}\n"
     "	if fix(\"merge-sync\") {\n"
     "		if err := mergeFinFile.Sync(); err != nil {\n			return err\n		}\n"
     "		if err := dst.SyncDir(db.w.FS(), mergeDB.dir); err != nil {\n			return err\n		}\n"
     "	}\n"),
    ("	copyFile(hintFileNameSuffix, 1, true)\n\n	return nil\n}",
     "	copyFile(hintFileNameSuffix, 1, true)\n\n"
     "	if fix(\"merge-sync\") {\n"
     "		// The renames must be durable before the merge directory goes.\n"
     "		if err := dst.SyncDir(fsys, dirPath); err != nil {\n			return err\n		}\n"
     "	}\n"
     "	return nil\n}"),
])
edit("batch.go", [
    ("		b.db.index.Delete(record.Key)\n		return nil, ErrKeyNotFound\n	}\n	return record.Value, nil\n}",
     "		b.db.index.Delete(record.Key)\n		return nil, ErrKeyNotFound\n	}\n"
     "	if bug(\"get-truncates\") && len(record.Value) > 0 {\n		return record.Value[:len(record.Value)-1], nil\n	}\n"
     "	return record.Value, nil\n}"),
])
edit("db.go", [
    ("		if reader.CurrentSegmentId() <= mergeFinSegmentId {\n			reader.SkipCurrentSegment()\n			continue\n		}\n",
     "		if bug(\"reopen-skips-active-segment\") && reader.CurrentSegmentId() == db.dataFiles.ActiveSegmentID() {\n			break\n		}\n"
     "		if reader.CurrentSegmentId() <= mergeFinSegmentId {\n			reader.SkipCurrentSegment()\n			continue\n		}\n"),
])
edit("db.go", [
    ("		chunk, position, err := reader.Next()\n		if err != nil {\n			if err == io.EOF {\n				break\n			}\n			return err\n		}\n		// decode and get log record",
     "		chunk, position, err := reader.Next()\n		if err != nil {\n			if err == io.EOF {\n				break\n			}\n"
     "			if fix(\"truncate-torn-tail\") && errors.Is(err, wal.ErrInvalidCRC) && reader.CurrentSegmentId() == db.dataFiles.ActiveSegmentID() {\n"
     "				// A write torn by a crash, at the end of the log: drop it and\n"
     "				// write on from the last whole chunk. (In an older segment,\n"
     "				// synced when it rolled, a bad chunk is damage: Open fails.)\n"
     "				if terr := db.dataFiles.TruncateActiveSegment(reader.CurrentChunkPosition()); terr != nil {\n					return terr\n				}\n"
     "				break\n			}\n"
     "			return err\n		}\n		// decode and get log record"),
])
edit("iterator.go", [
    ("	indexIter := db.index.Iterator(opts.Reverse)\n",
     "	var indexIter index.IndexIterator\n"
     "	if fix(\"iterator-merge-safe\") {\n"
     "		// Merge(true) replaces the index and the files under db.mu: clone\n"
     "		// a whole index, not one being reloaded. (Only the clone: the\n"
     "		// skipToNext below takes db.mu itself, and a recursive RLock\n"
     "		// deadlocks once a writer waits.)\n"
     "		db.mu.RLock()\n		indexIter = db.index.Iterator(opts.Reverse)\n		db.mu.RUnlock()\n"
     "	} else {\n		indexIter = db.index.Iterator(opts.Reverse)\n	}\n"),
    ("		position := it.indexIter.Value()\n		if position == nil {\n			it.indexIter.Next()\n			continue\n		}\n\n		// read the record from data file\n		chunk, err := it.db.dataFiles.Read(position)\n",
     "		position := it.indexIter.Value()\n		if position == nil {\n			it.indexIter.Next()\n			continue\n		}\n\n"
     "		var chunk []byte\n		var err error\n"
     "		if fix(\"iterator-merge-safe\") {\n"
     "			// The key's position now, under db.mu: a merge may have\n"
     "			// moved it since the index was cloned.\n"
     "			it.db.mu.RLock()\n"
     "			if position = it.db.index.Get(key); position != nil {\n"
     "				chunk, err = it.db.dataFiles.Read(position)\n			}\n"
     "			it.db.mu.RUnlock()\n"
     "			if position == nil { // deleted since\n				it.indexIter.Next()\n				continue\n			}\n"
     "		} else {\n"
     "			// read the record from data file\n"
     "			chunk, err = it.db.dataFiles.Read(position)\n"
     "		}\n"),
])
edit("db.go", [
    ("	db.mu.Lock()\n	defer db.mu.Unlock()\n\n	return db.dataFiles.Sync()\n}",
     "	db.mu.Lock()\n	defer db.mu.Unlock()\n\n	if bug(\"db-sync-noop\") {\n		return nil\n	}\n	return db.dataFiles.Sync()\n}"),
])
# fix close-waits-merge (finding 5): Close checked mergeRunning without
# db.mu, so a merge could start between the check and closing the files;
# and Merge(true)'s install ran on a database closed meanwhile.
edit("db.go", [
    ("	// wait for any running merge operation to complete\n	for atomic.LoadUint32(&db.mergeRunning) == 1 {\n		db.w.Sleep(time.Millisecond * 100)\n	}\n\n	db.mu.Lock()\n	defer db.mu.Unlock()\n",
     "	// wait for any running merge operation to complete\n"
     "	if fix(\"close-waits-merge\") {\n"
     "		// doMerge sets mergeRunning under db.mu: check it under db.mu, so\n"
     "		// no merge starts between the check and closing the files.\n"
     "		db.mu.Lock()\n"
     "		for atomic.LoadUint32(&db.mergeRunning) == 1 {\n"
     "			db.mu.Unlock()\n			db.w.Sleep(time.Millisecond * 100)\n			db.mu.Lock()\n		}\n"
     "	} else {\n"
     "		for atomic.LoadUint32(&db.mergeRunning) == 1 {\n			db.w.Sleep(time.Millisecond * 100)\n		}\n"
     "		db.mu.Lock()\n"
     "	}\n"
     "	defer db.mu.Unlock()\n"),
])
edit("merge.go", [
    ("	db.mu.Lock()\n	defer db.mu.Unlock()\n\n	// close current files\n",
     "	db.mu.Lock()\n	defer db.mu.Unlock()\n\n"
     "	if fix(\"close-waits-merge\") && db.closed {\n"
     "		// Closed since doMerge: the finished merge is installed by the\n"
     "		// next Open, not here, under another instance's feet.\n"
     "		return ErrDBClosed\n	}\n\n"
     "	// close current files\n"),
])
# fix bytes-per-sync (finding 6): every write is a batch, written with
# wal.WriteAll, which never applies BytesPerSync; count in Commit.
edit("db.go", [
    ("	fileLock         dirLock\n", "	fileLock         dirLock\n	bytesSinceSync   uint32 // fix bytes-per-sync: WAL bytes since a sync\n"),
])
edit("batch.go", [
    ("	// flush wal if necessary\n	if (b.options.Sync || b.db.options.Sync) && !bug(\"skip-commit-sync\") {\n		if err := b.db.dataFiles.Sync(); err != nil {\n			return err\n		}\n	}\n",
     "	// flush wal if necessary\n"
     "	needSync := b.options.Sync || b.db.options.Sync\n"
     "	if fix(\"bytes-per-sync\") && !needSync && b.db.options.BytesPerSync > 0 {\n"
     "		// WriteAll doesn't apply BytesPerSync (the WAL does only in\n"
     "		// Write), and every write is a batch: count here.\n"
     "		for _, p := range chunkPositions {\n			b.db.bytesSinceSync += p.ChunkSize\n		}\n"
     "		needSync = b.db.bytesSinceSync >= b.db.options.BytesPerSync\n"
     "	}\n"
     "	if needSync && !bug(\"skip-commit-sync\") {\n"
     "		if err := b.db.dataFiles.Sync(); err != nil {\n			return err\n		}\n"
     "		b.db.bytesSinceSync = 0\n"
     "	}\n"),
])
# fix merge-unfinished-discarded (finding 7): with no MERGEFIN the merge
# didn't finish; upstream still renamed its HINT over the live one.
edit("merge.go", [
    ("	mergeFinSegmentId, err := getMergeFinSegmentId(fsys, mergeDirPath)\n	if err != nil {\n		return err\n	}\n",
     "	mergeFinSegmentId, err := getMergeFinSegmentId(fsys, mergeDirPath)\n	if err != nil {\n		return err\n	}\n"
     "	if fix(\"merge-unfinished-discarded\") && mergeFinSegmentId == 0 {\n"
     "		// The merge didn't finish: discard it (the deferred RemoveAll),\n"
     "		// installing nothing, its hint file least of all.\n"
     "		return nil\n	}\n"),
])
edit("merge.go", [
    ("	mergeFinBuf := make([]byte, 4)\n	if _, err := mergeFinFile.ReadAt(mergeFinBuf, 7); err != nil {\n		return 0, err\n	}\n",
     "	mergeFinBuf := make([]byte, 4)\n	if _, err := mergeFinFile.ReadAt(mergeFinBuf, 7); err != nil {\n"
     "		if fix(\"merge-unfinished-discarded\") && errors.Is(err, io.EOF) {\n"
     "			// Created but never written: the merge didn't finish.\n"
     "			return 0, nil\n		}\n"
     "		return 0, err\n	}\n"),
])
edit("merge.go", [("import (\n	\"encoding/binary\"\n", "import (\n	\"encoding/binary\"\n	\"errors\"\n")])
# fix merge-dir-remove-safe (finding 8): a finished merge left uninstalled
# is removed by the next merge with RemoveAll, file by file, unsynced; a
# crash can keep its MERGEFIN without its HINT or data. Unfinish it first.
edit("merge.go", [
    ("	mergePath := mergeDirPath(db.dir)\n	// delete the merge directory if it exists\n	if err := db.w.FS().RemoveAll(mergePath); err != nil {\n		return nil, err\n	}\n",
     "	mergePath := mergeDirPath(db.dir)\n"
     "	if fix(\"merge-dir-remove-safe\") {\n"
     "		// A merge left here finished may be removed only after its\n"
     "		// MERGEFIN is durably gone: else a crash during the removal can\n"
     "		// leave a finished merge missing files, which Open installs.\n"
     "		mergeFin := wal.SegmentFileName(mergePath, mergeFinNameSuffix, 1)\n"
     "		if err := db.w.FS().Remove(mergeFin); err == nil {\n"
     "			if err := dst.SyncDir(db.w.FS(), mergePath); err != nil {\n				return nil, err\n			}\n"
     "		} else if !os.IsNotExist(err) {\n			return nil, err\n		}\n"
     "	}\n"
     "	// delete the merge directory if it exists\n	if err := db.w.FS().RemoveAll(mergePath); err != nil {\n		return nil, err\n	}\n"),
])
# merge-unfinished-discarded, part 2: install the hint file before the
# merge finished file, so that a merge directory without MERGEFIN never
# holds a hint file an interrupted install still needs.
edit("merge.go", [
    ("	copyFile(mergeFinNameSuffix, 1, true)\n	copyFile(hintFileNameSuffix, 1, true)\n",
     "	if fix(\"merge-unfinished-discarded\") {\n"
     "		// The hint file first: once MERGEFIN leaves the merge directory\n"
     "		// nothing there is installed again.\n"
     "		copyFile(hintFileNameSuffix, 1, true)\n		copyFile(mergeFinNameSuffix, 1, true)\n"
     "	} else {\n"
     "		copyFile(mergeFinNameSuffix, 1, true)\n		copyFile(hintFileNameSuffix, 1, true)\n"
     "	}\n"),
])
# fix merge-install-idempotent (finding 11): re-running an interrupted
# install removed segments it had already installed.
edit("merge.go", [
    ("		// remove the original data file\n		if _, err = fsys.Stat(destFile); err == nil {\n",
     "		if fix(\"merge-install-idempotent\") {\n"
     "			// Installed already (an interrupted install, run again): the\n"
     "			// file here is the merged one; keep it.\n"
     "			if _, err := fsys.Stat(wal.SegmentFileName(mergeDirPath, dataFileNameSuffix, fileId)); os.IsNotExist(err) {\n"
     "				continue\n			}\n		}\n"
     "		// remove the original data file\n		if _, err = fsys.Stat(destFile); err == nil {\n"),
])

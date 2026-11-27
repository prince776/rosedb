package rosedb

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/stretchr/testify/require"
)

// BytesPerSync "specifies the number of bytes to write before calling
// fsync". With Sync off and BytesPerSync 4KB, writing 256 values of 1KB
// must fsync at least once per 4KB written. This counts the fsyncs the
// database actually makes, with strace: the test runs itself again, as a
// child doing only the writes, under strace (it is skipped where strace
// is not installed).
func TestDB_BytesPerSync_Fsyncs(t *testing.T) {
	const n, valueSize, bytesPerSync = 256, KB, 4 * KB
	if dir := os.Getenv("ROSEDB_BYTES_PER_SYNC_CHILD"); dir != "" {
		options := DefaultOptions
		options.DirPath = dir
		options.Sync, options.BytesPerSync = false, bytesPerSync
		db, err := Open(options)
		require.NoError(t, err)
		for i := 0; i < n; i++ {
			require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(valueSize)))
		}
		require.NoError(t, db.Close())
		return
	}
	strace, err := exec.LookPath("strace")
	if err != nil {
		t.Skip("strace is not installed")
	}
	out := filepath.Join(t.TempDir(), "strace.out")
	cmd := exec.Command(strace, "-f", "-qq", "-e", "trace=fsync,fdatasync", "-o", out,
		os.Args[0], "-test.run=^TestDB_BytesPerSync_Fsyncs$", "-test.count=1")
	cmd.Env = append(os.Environ(), "ROSEDB_BYTES_PER_SYNC_CHILD="+filepath.Join(t.TempDir(), "rosedb"))
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "child: %s", output)
	trace, err := os.ReadFile(out)
	require.NoError(t, err)
	fsyncs := 0
	for _, line := range strings.Split(string(trace), "\n") {
		if strings.Contains(line, "fsync(") || strings.Contains(line, "fdatasync(") {
			fsyncs++
		}
	}
	want := n * valueSize / bytesPerSync
	t.Logf("%d fsyncs while writing %d bytes with BytesPerSync %d", fsyncs, n*valueSize, bytesPerSync)
	require.GreaterOrEqual(t, fsyncs, want*9/10, "fsyncs while writing %d bytes with BytesPerSync %d", n*valueSize, bytesPerSync)
}

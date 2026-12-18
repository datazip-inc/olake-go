package iceberg

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datazip-inc/olake/destination/internal/filewriter"
)

func newTestUpload(f *fakeJava) *uploadOutput {
	return &uploadOutput{ctx: context.Background(), java: &serverInstance{clients: f}, session: javaSession{id: "w"},
		path: "s3://b/t/data/f.parquet", kind: filewriter.Data}
}

// testFooter is the footer of a Parquet file with no rows.
func testFooter(t *testing.T) *metadata.FileMetaData {
	t.Helper()
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{schema.NewInt32Node("n", parquet.Repetitions.Optional, 1)}, -1)
	require.NoError(t, err)
	w := file.NewParquetWriter(&bytes.Buffer{}, root)
	require.NoError(t, w.Close())
	footer, err := w.FileMetadata()
	require.NoError(t, err)
	return footer
}

// A file reaches Java in order, in parts of maxPartBytes at most; the last one carries its size and footer.
func TestUploadOutputSendsParts(t *testing.T) {
	footer := testFooter(t)
	raw, err := footer.Serialize(context.Background())
	require.NoError(t, err)
	for _, size := range []int{100, minPartBytes - 1, minPartBytes, maxPartBytes, 3*maxPartBytes + 1234} {
		for _, piece := range []int{7_919, 300_007, size} { // the last: one write for the whole file
			t.Run(fmt.Sprintf("%d by %d", size, piece), func(t *testing.T) {
				f := newFakeJava()
				o := newTestUpload(f)
				file := make([]byte, size)
				_, _ = rand.Read(file)
				for p := range slices.Chunk(file, piece) {
					n, err := o.Write(p)
					require.NoError(t, err)
					require.Equal(t, len(p), n)
					require.Less(t, len(o.held), minPartBytes)
				}
				assert.Empty(t, f.stored(), "the file is stored with its last part")
				require.NoError(t, o.Close(context.Background(), footer))

				uploads := f.uploads()
				for i, u := range uploads {
					up := u.GetMetadata().GetFileUpload()
					assert.Equal(t, "w", u.GetMetadata().GetThreadId())
					assert.Equal(t, "s3://b/t/data/f.parquet", up.GetFilePath())
					assert.LessOrEqual(t, len(up.GetFileData()), maxPartBytes)
					if i < len(uploads)-1 {
						assert.Zero(t, up.GetFileSize())
						assert.Empty(t, up.GetFooter())
					} else {
						assert.Equal(t, int64(size), up.GetFileSize())
						assert.Equal(t, raw, up.GetFooter())
					}
				}
				assert.Equal(t, file, f.stored()["s3://b/t/data/f.parquet"])

				_, err := o.Write([]byte("x"))
				assert.ErrorIs(t, err, errUploadClosed)
				assert.ErrorIs(t, o.Close(context.Background(), footer), errUploadClosed)
			})
		}
	}
}

func TestUploadOutputFailures(t *testing.T) {
	ctx := context.Background()
	footer := testFooter(t)
	full := make([]byte, minPartBytes)
	t.Run("nothing follows a failed part", func(t *testing.T) {
		f := newFakeJava()
		f.fail[failUpload] = javaFailure(t, "AlreadyExistsException", "")
		o := newTestUpload(f)
		_, err := o.Write(full)
		require.ErrorContains(t, err, "failed to upload data file s3://b/t/data/f.parquet")
		delete(f.fail, failUpload)
		_, again := o.Write(full) // a Parquet writer writes its other columns after a failed one
		assert.Equal(t, err, again)
		assert.Equal(t, err, o.Close(ctx, footer))
		assert.Len(t, f.uploads(), 1)
		assert.Empty(t, f.stored())
	})
	t.Run("Java unreachable at close", func(t *testing.T) {
		f := newFakeJava()
		f.fail[failUpload] = status.Error(codes.Unavailable, "gone")
		o := newTestUpload(f)
		_, err := o.Write([]byte("PAR1"))
		require.NoError(t, err)
		require.Error(t, o.Close(ctx, footer))
	})
	t.Run("abort sends nothing", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		_, err := o.Write([]byte("PAR1"))
		require.NoError(t, err)
		o.Abort(ctx)
		o.Abort(ctx) // twice is fine
		assert.Empty(t, f.uploads())
		_, err = o.Write([]byte("x"))
		assert.ErrorIs(t, err, errUploadClosed)
		assert.ErrorIs(t, o.Close(ctx, footer), errUploadClosed)
	})
	t.Run("a canceled unit sends nothing more", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		var cancel context.CancelFunc
		o.ctx, cancel = context.WithCancel(ctx)
		_, err := o.Write(full)
		require.NoError(t, err)
		cancel()
		_, err = o.Write(full)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Error(t, o.Close(ctx, footer))
		assert.Empty(t, f.stored())
	})
	t.Run("a canceled close stores nothing", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		_, err := o.Write([]byte("PAR1"))
		require.NoError(t, err)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.Error(t, o.Close(canceled, footer))
		assert.Empty(t, f.stored())
	})
}

func TestJavaCommand(t *testing.T) {
	t.Setenv("OLAKE_DEBUG_MODE", "")
	cmd := javaCommand("/x/writer.jar", []byte(`{"port":"50051"}`))
	assert.Equal(t, []string{"java", "-XX:+UseG1GC", "-XX:MaxRAMPercentage=30.0", "-XX:+ExitOnOutOfMemoryError",
		"-jar", "/x/writer.jar", `{"port":"50051"}`}, cmd.Args)
}

func TestLimitGoMemory(t *testing.T) {
	before, file := debug.SetMemoryLimit(-1), cgroupMemoryFile // -1 only reads it
	t.Cleanup(func() {
		debug.SetMemoryLimit(before)
		cgroupMemoryFile = file
	})
	cgroupMemoryFile = filepath.Join(t.TempDir(), "memory.max")
	limitWith := func(content string) int64 {
		debug.SetMemoryLimit(before)
		require.NoError(t, os.WriteFile(cgroupMemoryFile, []byte(content), 0o600))
		limitGoMemory()
		return debug.SetMemoryLimit(-1)
	}
	t.Setenv("GOMEMLIMIT", "")
	assert.Equal(t, int64(3<<30)/100*goMemoryPercent, limitWith("3221225472\n"))
	assert.Equal(t, before, limitWith("max\n"), "the container has no limit")
	t.Setenv("GOMEMLIMIT", "1GiB")
	assert.Equal(t, before, limitWith("3221225472\n"), "the user's own limit stays")
}

func TestNewFilePath(t *testing.T) {
	f := newFakeJava()
	java := &serverInstance{clients: f}
	ctx := context.Background()
	p, err := java.NewFilePath(ctx, javaSession{id: "w"})
	require.NoError(t, err)
	assert.Equal(t, "s3://warehouse/db/t/data/00001.parquet", p)
	f.fail[filePath] = status.Error(codes.Unavailable, "down")
	_, err = java.NewFilePath(ctx, javaSession{id: "w"})
	require.Error(t, err)
}

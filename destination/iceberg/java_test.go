package iceberg

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// parquetLike is bytes that end as a Parquet file does: a footer of footer bytes, its length, PAR1.
func parquetLike(body int, footer uint32) []byte {
	b := bytes.Repeat([]byte{'x'}, body+int(footer))
	copy(b, "PAR1")
	b = binary.LittleEndian.AppendUint32(b, footer)
	return append(b, "PAR1"...)
}

func newTestUpload(f *fakeJava) *uploadOutput {
	return &uploadOutput{java: &serverInstance{clients: f}, session: javaSession{id: "w"},
		path: "s3://b/t/data/f.parquet", fileType: "data"}
}

func TestUploadOutputSendsWholeFile(t *testing.T) {
	for _, size := range []int{100, 4 << 20, 9<<20 + 1234} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := newFakeJava()
			o := newTestUpload(f)
			file := parquetLike(size-8-64, 64)
			require.Len(t, file, size)
			for piece := range slices.Chunk(file, 999_983) { // writes of any size
				n, err := o.Write(piece)
				require.NoError(t, err)
				require.Equal(t, len(piece), n)
			}
			assert.Empty(t, f.uploads(), "nothing is sent before Close")
			require.NoError(t, o.Close(context.Background()))

			uploads := f.uploads()
			require.Len(t, uploads, 1, "one UPLOAD_FILE per file")
			assert.Equal(t, "w", uploads[0].GetMetadata().GetThreadId())
			assert.Equal(t, "s3://b/t/data/f.parquet", uploads[0].GetMetadata().GetFileUpload().GetFilePath())
			assert.Equal(t, file, f.stored()["s3://b/t/data/f.parquet"])
			assert.Zero(t, o.buffer.Cap(), "the file's bytes are freed once sent")

			_, err := o.Write([]byte("x"))
			assert.ErrorIs(t, err, errUploadClosed)
			assert.ErrorIs(t, o.Close(context.Background()), errUploadClosed)
		})
	}
}

func TestUploadOutputFailures(t *testing.T) {
	ctx := context.Background()
	t.Run("Java refuses the file", func(t *testing.T) {
		f := newFakeJava()
		f.fail[failUpload] = javaFailure(t, "AlreadyExistsException", "")
		o := newTestUpload(f)
		_, err := o.Write(parquetLike(100, 10))
		require.NoError(t, err)
		err = o.Close(ctx)
		require.ErrorContains(t, err, "failed to upload data file s3://b/t/data/f.parquet")
		require.Error(t, err)
		assert.Empty(t, f.stored())
		assert.ErrorIs(t, o.Close(ctx), errUploadClosed)
	})
	t.Run("Java unreachable", func(t *testing.T) {
		f := newFakeJava()
		f.fail[failUpload] = status.Error(codes.Unavailable, "gone")
		o := newTestUpload(f)
		_, err := o.Write(parquetLike(100, 10))
		require.NoError(t, err)
		err = o.Close(ctx)
		require.Error(t, err)
	})
	t.Run("abort sends nothing", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		_, err := o.Write(parquetLike(100, 10))
		require.NoError(t, err)
		o.Abort(ctx)
		o.Abort(ctx) // twice is fine
		assert.Empty(t, f.uploads())
		assert.Zero(t, o.buffer.Cap(), "the bytes are dropped")
		_, err = o.Write([]byte("x"))
		assert.ErrorIs(t, err, errUploadClosed)
		assert.ErrorIs(t, o.Close(ctx), errUploadClosed)
	})
	t.Run("abort after close", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		_, err := o.Write(parquetLike(100, 10))
		require.NoError(t, err)
		require.NoError(t, o.Close(ctx))
		o.Abort(ctx)
		assert.Len(t, f.stored(), 1, "an uploaded file stays: the commit may still reference it")
	})
	t.Run("a canceled close stores nothing", func(t *testing.T) {
		f := newFakeJava()
		o := newTestUpload(f)
		_, err := o.Write(parquetLike(100, 10))
		require.NoError(t, err)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.Error(t, o.Close(canceled))
		assert.Empty(t, f.stored())
	})
}

func TestJavaCommand(t *testing.T) {
	t.Setenv("OLAKE_DEBUG_MODE", "")
	cmd := javaCommand("/x/writer.jar", []byte(`{"port":"50051"}`))
	assert.Equal(t, []string{"java", "-XX:+UseG1GC", "-XX:MaxRAMPercentage=75.0", "-XX:+ExitOnOutOfMemoryError",
		"-jar", "/x/writer.jar", `{"port":"50051"}`}, cmd.Args)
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

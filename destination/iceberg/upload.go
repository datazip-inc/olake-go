package iceberg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/destination/internal/filewriter"
)

// errUploadClosed is returned by a call after the upload ended.
var errUploadClosed = errors.New("upload is already closed")

// newOutput is the Spec.NewOutput of the session's files: Java names the file (FILEPATH, a
// partition directory inserted before the file name), and the bytes go to Java when it closes.
func newOutput(java *serverInstance, session javaSession,
) func(ctx context.Context, p filewriter.Partition, k filewriter.Kind) (string, filewriter.Output, error) {
	return func(ctx context.Context, p filewriter.Partition, k filewriter.Kind) (string, filewriter.Output, error) {
		fileType, err := wireFileType(k)
		if err != nil {
			return "", nil, err
		}
		base, err := java.NewFilePath(ctx, session)
		if err != nil {
			return "", nil, err
		}
		path := partitionFilePath(base, p.Path)
		return path, &uploadOutput{java: java, session: session, path: path, fileType: fileType}, nil
	}
}

// partitionFilePath inserts the partition directory before the file name: dir/file.parquet
// becomes dir/<partition>/file.parquet.
func partitionFilePath(base, partition string) string {
	if partition == "" {
		return base
	}
	idx := strings.LastIndex(base, "/")
	return base[:idx] + "/" + partition + "/" + base[idx+1:]
}

// uploadOutput holds one file in memory while it is written and sends it whole to Java when it
// closes (UPLOAD_FILE): Java writes it to the table's FileIO, and the commit reads its footer
// back. Abort drops the bytes; nothing was sent.
type uploadOutput struct {
	java     *serverInstance
	session  javaSession
	path     string
	fileType string

	buf  bytes.Buffer
	done bool // closed or aborted
}

// Write appends the next bytes of the file.
func (o *uploadOutput) Write(p []byte) (int, error) {
	if o.done {
		return 0, errUploadClosed
	}
	return o.buf.Write(p)
}

// Close sends the whole file to Java and frees it.
func (o *uploadOutput) Close(ctx context.Context) error {
	if o.done {
		return errUploadClosed
	}
	o.done = true
	data := o.buf.Bytes()
	defer func() { o.buf = bytes.Buffer{} }()
	if err := o.java.UploadFile(ctx, o.session, o.path, data); err != nil {
		return fmt.Errorf("failed to upload %s file %s: %w", o.fileType, o.path, err)
	}
	return nil
}

// Abort drops the file's bytes. Safe after Close, and after a failed Close.
func (o *uploadOutput) Abort(context.Context) {
	o.done = true
	o.buf = bytes.Buffer{}
}

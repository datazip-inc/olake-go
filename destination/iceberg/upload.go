package iceberg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
)

// errUploadClosed is returned by a call after the upload ended.
var errUploadClosed = errors.New("upload is already closed")

// newOutput is the Spec.NewOutput of the session's files: Java names the file (FILEPATH, a
// partition directory inserted before the file name), and the bytes go to Java as they are written.
func newOutput(java *serverInstance, session javaSession,
) func(ctx context.Context, p filewriter.Partition, k filewriter.Kind) (string, filewriter.Output, error) {
	return func(ctx context.Context, p filewriter.Partition, k filewriter.Kind) (string, filewriter.Output, error) {
		base, err := java.NewFilePath(ctx, session)
		if err != nil {
			return "", nil, err
		}
		path := partitionFilePath(base, p.Path)
		return path, &uploadOutput{ctx: ctx, java: java, session: session, path: path, kind: k}, nil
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

// An UPLOAD_FILE call carries up to maxPartBytes of a file. Smaller writes are collected until they
// are minPartBytes, so an open file holds less than that.
const (
	minPartBytes = 256_000
	maxPartBytes = 1_000_000
)

// uploadOutput sends one file to Java while it is written, a part per UPLOAD_FILE call. Java answers
// once the part is on disk or in the table's FileIO, so Go and Java hold at most one part of each
// open file in memory. Java drops a file that never got its last part when the session closes.
type uploadOutput struct {
	ctx     context.Context // the unit's: Write takes none
	java    *serverInstance
	session javaSession
	path    string
	kind    filewriter.Kind

	held []byte // small writes not sent yet
	size int64  // bytes written
	err  error  // the first failure, or closed: nothing is sent after it
}

// Write sends the next bytes of the file, or holds them while they are few.
func (o *uploadOutput) Write(p []byte) (int, error) {
	if o.err != nil {
		return 0, o.err
	}
	o.size += int64(len(p))
	big := p // sent from where it is: a column chunk can have 100 MB
	if len(p) < minPartBytes {
		o.held, big = append(o.held, p...), nil
		if len(o.held) < minPartBytes {
			return len(p), nil
		}
	}
	for _, data := range [][]byte{o.held, big} {
		for part := range slices.Chunk(data, maxPartBytes) {
			if err := o.send(o.ctx, part, 0, nil); err != nil {
				return 0, err
			}
		}
	}
	o.held = nil // freed, not reused: a unit can have thousands of files open
	return len(p), nil
}

// Close sends the last part with the file's size and footer: Java checks the size, stores the file
// and keeps its metrics for the commit.
func (o *uploadOutput) Close(ctx context.Context, footer *metadata.FileMetaData) error {
	if o.err != nil {
		return o.err
	}
	raw, err := footer.Serialize(ctx)
	if err != nil {
		return fmt.Errorf("failed to serialize the footer of %s: %w", o.path, err)
	}
	if err := o.send(ctx, o.held, o.size, raw); err != nil {
		return err
	}
	o.Abort(ctx)
	return nil
}

// Abort ends the upload and drops the bytes not sent. Safe after Close.
func (o *uploadOutput) Abort(context.Context) {
	o.held, o.err = nil, errUploadClosed
}

// send uploads one part. fileSize and footer come with the last one.
func (o *uploadOutput) send(ctx context.Context, part []byte, fileSize int64, footer []byte) error {
	err := o.java.UploadPart(ctx, o.session, &proto.ArrowPayload_FileUploadRequest{
		FilePath: o.path, FileData: part, FileSize: fileSize, Footer: footer,
	})
	if err != nil {
		o.err = fmt.Errorf("failed to upload %s file %s: %w", o.kind, o.path, err)
	}
	return o.err
}

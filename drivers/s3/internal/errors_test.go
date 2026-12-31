package driver

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/s3/internal/pkg/parser"
	"github.com/datazip-inc/olake/pkg/objstorage"
	"github.com/datazip-inc/olake/utils/errs"
)

// s3Answer is the error the S3 SDK returns for a response with a status, and the API code its body named, if any.
func s3Answer(status int, code string) error {
	return &smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      &smithy.GenericAPIError{Code: code, Message: "answer"},
	}}
}

func TestClassify(t *testing.T) {
	config, _ := sourceFolder(t, FormatCSV, nil)
	wrongSecret, noBucket := *config, *config
	wrongSecret.SecretAccessKey = "wrong"
	noBucket.BucketName = "olake-ut-bucket-that-does-not-exist"
	_, csvErr := csv.NewReader(strings.NewReader("a,b\n1\n")).ReadAll()
	var object map[string]any
	jsonSyntaxErr := json.Unmarshal([]byte("{"), &object)
	var number int
	jsonTypeErr := json.Unmarshal([]byte(`"x"`), &number)
	_, gzipErr := gzip.NewReader(strings.NewReader("this is not a gzip stream"))
	_, emptyGzipErr := getDecompressedReader(io.NopCloser(strings.NewReader("")), "users/a.csv.gz")
	_, cutGzipErr := getDecompressedReader(io.NopCloser(strings.NewReader("\x1f\x8b")), "users/a.csv.gz")
	closedErr := &smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: io.EOF}
	resetErr := &net.OpError{Op: "read", Err: syscall.ECONNRESET}
	_, resetGzipErr := getDecompressedReader(io.NopCloser(iotest.ErrReader(resetErr)), "users/a.csv.gz")
	unknown := errors.New("something S3 never says")
	vendor := func(category errs.Category, code string) errs.Failure {
		return errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByVendor, Code: code, Component: "s3"}
	}
	testCases := []struct {
		name string
		err  error
		want errs.Failure
	}{
		{
			name: "a secret key the bucket does not accept is denied permission",
			err:  (&S3{config: &wrongSecret}).Setup(t.Context()),
			want: vendor(errs.PermissionDenied, "Forbidden"),
		},
		{
			name: "a bucket that does not exist is not found",
			err:  (&S3{config: &noBucket}).Setup(t.Context()),
			want: vendor(errs.ObjectNotFound, "NotFound"),
		},
		{
			name: "a code S3 names outranks the status",
			err:  s3Answer(http.StatusServiceUnavailable, "SlowDown"),
			want: vendor(errs.ResourceExhausted, "SlowDown"),
		},
		{
			name: "an unknown code takes the status's category and keeps its name",
			err:  s3Answer(http.StatusTooManyRequests, "NewThrottle"),
			want: vendor(errs.ResourceExhausted, "NewThrottle"),
		},
		{
			name: "a bodiless 401 is an auth failure",
			err:  s3Answer(http.StatusUnauthorized, ""),
			want: vendor(errs.AuthFailed, "http_401"),
		},
		{
			name: "a bodiless 403 is denied permission",
			err:  s3Answer(http.StatusForbidden, ""),
			want: vendor(errs.PermissionDenied, "http_403"),
		},
		{
			name: "a bodiless 404 is not found",
			err:  s3Answer(http.StatusNotFound, ""),
			want: vendor(errs.ObjectNotFound, "http_404"),
		},
		{
			name: "a bodiless 408 is a timeout",
			err:  s3Answer(http.StatusRequestTimeout, ""),
			want: vendor(errs.Timeout, "http_408"),
		},
		{
			name: "a bodiless 429 is throttling",
			err:  s3Answer(http.StatusTooManyRequests, ""),
			want: vendor(errs.ResourceExhausted, "http_429"),
		},
		{
			name: "a bodiless server error is an unreachable service",
			err:  s3Answer(http.StatusBadGateway, ""),
			want: vendor(errs.NetworkUnreachable, "http_502"),
		},
		{
			name: "an unknown code with a status that says nothing stays unclassified, naming the code",
			err:  s3Answer(http.StatusBadRequest, "NewCode"),
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "NewCode",
				Component:    "s3",
			},
		},
		{
			name: "a CSV row that does not parse is a read error",
			err:  fmt.Errorf("failed to process file: %w", csvErr),
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "JSON that does not parse is a read error",
			err:  jsonSyntaxErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a JSON value of the wrong type is a read error",
			err:  jsonTypeErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a gzip file without a gzip header is a read error",
			err:  gzipErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a corrupted Parquet page is a read error",
			err:  fmt.Errorf("failed to read page: %w", pq.ErrCorrupted),
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a Parquet value that does not fit its column's type is an unsupported schema",
			err: &pq.ConvertError{
				Path: []string{"id"},
				From: pq.String(),
				To:   pq.Int(32),
			},
			want: vendor(errs.SchemaUnsupported, ""),
		},
		{
			name: "a failure decoding a file the decoder did not type is a read error",
			err:  parser.DecodeFailure(io.ErrUnexpectedEOF),
			want: errs.Failure{
				Category:     errs.SourceReadError,
				ClassifiedBy: errs.ClassifiedByPrecondition,
				Component:    "s3",
			},
		},
		{
			name: "an empty gzip file is a read error, not a dropped connection",
			err:  emptyGzipErr,
			want: errs.Failure{
				Category:     errs.SourceReadError,
				ClassifiedBy: errs.ClassifiedByPrecondition,
				Component:    "s3",
			},
		},
		{
			name: "a gzip file cut short is a read error",
			err:  cutGzipErr,
			want: errs.Failure{
				Category:     errs.SourceReadError,
				ClassifiedBy: errs.ClassifiedByPrecondition,
				Component:    "s3",
			},
		},
		// what stopped the read from outside is not the file's fault, inside a parser or before one
		{
			name: "a connection reset while parsing is left to the shared rules",
			err:  parser.DecodeFailure(resetErr),
			want: errs.Standard(resetErr),
		},
		{
			name: "a connection reset while opening a gzip file is left to the shared rules",
			err:  resetGzipErr,
			want: errs.Standard(resetErr),
		},
		{
			name: "a connection closed before S3 answered is left to the shared rules",
			err:  closedErr,
			want: errs.Standard(io.EOF),
		},
		{
			name: "a connection closed before S3 answered a range read is left to the shared rules",
			err:  parser.DecodeFailure(closedErr),
			want: errs.Standard(io.EOF),
		},
		{
			name: "a connection another store's client lost is left to the shared rules",
			err:  &url.Error{Op: "Put", URL: "https://account.blob.core.windows.net/container/key", Err: io.EOF},
			want: errs.Standard(io.EOF),
		},
		{
			name: "a timeout while parsing is left to the shared rules",
			err:  parser.DecodeFailure(context.DeadlineExceeded),
			want: errs.Standard(context.DeadlineExceeded),
		},
		{
			name: "a stop while parsing is left to the shared rules",
			err:  parser.DecodeFailure(context.Canceled),
			want: errs.Standard(context.Canceled),
		},
		{
			name: "an object the store reports missing without an API code is not found",
			err:  fmt.Errorf("%w: %w", objstorage.ErrNotFound, errors.New("key is gone")),
			want: vendor(errs.ObjectNotFound, "object_not_found"),
		},
		{
			name: "an error S3 does not raise is left to the shared rules",
			err:  unknown,
			want: errs.Standard(unknown),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, errs.From(errs.Classify(tc.err)))
		})
	}
}

package iceberg

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// javaError builds the error the Iceberg writer returns over gRPC, wrapped the way callers wrap it.
func javaError(t *testing.T, reason string, metadata map[string]string) error {
	t.Helper()
	st, err := status.New(codes.Internal, "m").WithDetails(&errdetails.ErrorInfo{
		Domain:   javaErrorDomain,
		Reason:   reason,
		Metadata: metadata,
	})
	require.NoError(t, err)
	return fmt.Errorf("failed to create or get table: %w", st.Err())
}

// transportError builds the error a call returns when gRPC fails it before the writer handles it.
func transportError(t *testing.T, code codes.Code, details ...protoadapt.MessageV1) error {
	t.Helper()
	st, err := status.New(code, "m").WithDetails(details...)
	require.NoError(t, err)
	return fmt.Errorf("failed to send records: %w", st.Err())
}

// startupError builds the error startServer returns when the JVM exits before it is ready.
func startupError(line string) error {
	return fmt.Errorf("%w: %w", errJVMStart, errors.New("failed to start iceberg writer: exited before ready: "+line))
}

const (
	sdkClientException = "software.amazon.awssdk.core.exception.SdkClientException"
	restStartupLine    = "Iceberg writer failed to start [org.apache.iceberg.exceptions.RESTException]: Unable to process: "
)

// startupWithReport builds a failure to start whose writer left report in its report file.
func startupWithReport(t *testing.T, report *errdetails.ErrorInfo) error {
	t.Helper()
	data, err := proto.Marshal(report)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "report.pb")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return withStartupReport(startupError(restStartupLine), path)
}

// setupError is the error the shared writer JVM itself raises for a users table that edit made impossible.
func setupError(t *testing.T, edit func(metadata *types.StreamMetadata)) error {
	t.Helper()
	thread := destinationtest.NewIcebergTable(t, nil).Namespace
	stream := usersStream(thread, true, usersColumns)
	edit(&stream.StreamMetadata)
	_, _, err := newIceberg(t, false).Setup(t.Context(), stream, nil, &destination.Options{ThreadID: thread})
	require.Error(t, err)
	return err
}

func TestClassifyJavaFailure(t *testing.T) {
	inUse.Store(true)
	t.Cleanup(func() { inUse.Store(false) })
	testCases := []struct {
		name     string
		err      error
		expected errs.Failure
		// message is the part of the failure's message that does not name this run.
		message string
	}{
		// raised by the writer itself, so Java and Go agree on the name of each fact it sends
		{
			name: "a partition the column's type cannot have",
			err:  setupError(t, func(metadata *types.StreamMetadata) { metadata.PartitionRegex = "/{id,year}" }),
			expected: errs.Failure{
				Category: errs.SchemaUnsupported, ClassifiedBy: errs.ClassifiedByVendor, Code: "ValidationException",
				Origin: "PartitionSpec.checkCompatibility", Operation: "GET_OR_CREATE_TABLE",
			},
			message: "Invalid source type long for transform: year",
		},
		{
			name: "a table name longer than storage allows",
			err:  setupError(t, func(metadata *types.StreamMetadata) { metadata.DestinationTable = strings.Repeat("x", 300) }),
			expected: errs.Failure{
				Category: errs.Unclassified, ClassifiedBy: errs.ClassifiedByDefault, Code: "XMinioInvalidObjectName",
				ErrorType: "software.amazon.awssdk.services.s3.model.S3Exception",
				Origin:    "S3OutputStream.completeUploads", Operation: "GET_OR_CREATE_TABLE", HTTPStatus: 400,
			},
			message: "Object name contains unsupported characters",
		},
		// one class from several throw sites: same category, origin says which
		{
			name: "no aws credentials",
			err: javaError(t, sdkClientException, map[string]string{
				javaMetadataOrigin:    "software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain.resolveCredentials",
				javaMetadataOperation: "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "SdkClientException",
				Origin: "AwsCredentialsProviderChain.resolveCredentials", Operation: "GET_OR_CREATE_TABLE",
			},
		},
		{
			name: "no aws region",
			err: javaError(t, sdkClientException, map[string]string{
				javaMetadataOrigin:    "software.amazon.awssdk.regions.providers.AwsRegionProviderChain.getRegion",
				javaMetadataOperation: "RECORDS",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "SdkClientException",
				Origin: "AwsRegionProviderChain.getRegion", Operation: "RECORDS",
			},
		},
		{
			name: "no valid glue endpoint",
			err: javaError(t, sdkClientException, map[string]string{
				javaMetadataOrigin: "software.amazon.awssdk.services.glue.endpoints.internal.DefaultGlueEndpointProvider.resolveEndpoint",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "SdkClientException",
				Origin: "DefaultGlueEndpointProvider.resolveEndpoint",
			},
		},
		// the origin only names the throw site; the class decides the category
		{
			name: "origin does not change the category",
			err: javaError(t, "java.lang.IllegalStateException", map[string]string{
				javaMetadataOrigin: "software.amazon.awssdk.regions.providers.AwsRegionProviderChain.getRegion",
			}),
			expected: errs.Failure{
				Category: errs.InternalError, ClassifiedBy: errs.ClassifiedByVendor, Code: "IllegalStateException",
				Origin: "AwsRegionProviderChain.getRegion",
			},
		},
		{
			name: "class decides when no throw site is mapped",
			err: javaError(t, "org.apache.iceberg.exceptions.ForbiddenException", map[string]string{
				javaMetadataOrigin:    "org.apache.iceberg.rest.ErrorHandlers$DefaultErrorHandler.accept",
				javaMetadataOperation: "DROP_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "ForbiddenException",
				Origin: "ErrorHandlers$DefaultErrorHandler.accept", Operation: "DROP_TABLE",
			},
		},
		// a status Iceberg has no class for: only the status says what the user got wrong
		{
			name: "rest status decides the category",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataOrigin:     "org.apache.iceberg.rest.ErrorHandlers$DefaultErrorHandler.accept",
				javaMetadataHTTPStatus: "429",
			}),
			expected: errs.Failure{
				Category: errs.ResourceExhausted, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				Origin: "ErrorHandlers$DefaultErrorHandler.accept", HTTPStatus: 429,
			},
		},
		// the server named a known exception: its type outranks the status
		{
			name: "rest server type names a known exception",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus:  "404",
				javaMetadataServerError: "NoSuchNamespaceException",
			}),
			expected: errs.Failure{
				Category: errs.ObjectNotFound, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				HTTPStatus: 404, ServerErrorType: "NoSuchNamespaceException",
			},
		},
		// a wrong warehouse is one category whichever name the server gives it
		{
			name: "rest warehouse the catalog does not have",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus:  "404",
				javaMetadataServerError: "NoSuchWarehouseException",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				HTTPStatus: 404, ServerErrorType: "NoSuchWarehouseException",
			},
		},
		// a type only that server uses falls back to the status
		{
			name: "rest server type the table does not know",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus:  "404",
				javaMetadataServerError: "WarehouseNotFound",
				javaMetadataMessage:     "Unable to process: A warehouse 'w' does not exist",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				HTTPStatus: 404, ServerErrorType: "WarehouseNotFound",
				Message: "Unable to process: A warehouse 'w' does not exist",
			},
		},
		// a status no rule names stays the catch-all's category
		{
			name: "unmapped rest status",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus: "409",
			}),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException", HTTPStatus: 409,
			},
		},
		// the status map is for the catch-all only: a class Iceberg chose outranks it
		{
			name: "rest status does not override a mapped class",
			err: javaError(t, "org.apache.iceberg.exceptions.NoSuchTableException", map[string]string{
				javaMetadataHTTPStatus: "404",
			}),
			expected: errs.Failure{
				Category: errs.ObjectNotFound, ClassifiedBy: errs.ClassifiedByVendor, Code: "NoSuchTableException", HTTPStatus: 404,
			},
		},
		// a redirect means the address has the wrong scheme or host
		{
			name: "rest redirect",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus: "308",
				javaMetadataOperation:  "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				Operation: "GET_OR_CREATE_TABLE", HTTPStatus: 308,
			},
		},
		// while starting only the address and warehouse are read: a 404 is a wrong one whatever the type
		{
			name: "rest warehouse missing at startup, named not found",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus:  "404",
				javaMetadataServerError: "NotFoundException",
				javaMetadataOperation:   "STARTUP",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				Operation: "STARTUP", HTTPStatus: 404, ServerErrorType: "NotFoundException",
			},
		},
		{
			name: "rest warehouse missing at startup, raised as not found",
			err: javaError(t, "org.apache.iceberg.exceptions.NotFoundException", map[string]string{
				javaMetadataHTTPStatus:  "404",
				javaMetadataServerError: "NotFoundException",
				javaMetadataOperation:   "STARTUP",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "NotFoundException",
				Operation: "STARTUP", HTTPStatus: 404, ServerErrorType: "NotFoundException",
			},
		},
		// a 500 whose type names what the catalog could not find is that, not a catalog fault
		{
			name: "rest server error naming a missing location",
			err: javaError(t, "org.apache.iceberg.exceptions.ServiceFailureException", map[string]string{
				javaMetadataHTTPStatus:  "500",
				javaMetadataServerError: "NotFoundException",
				javaMetadataOperation:   "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.ObjectNotFound, ClassifiedBy: errs.ClassifiedByVendor, Code: "ServiceFailureException",
				Operation: "GET_OR_CREATE_TABLE", HTTPStatus: 500, ServerErrorType: "NotFoundException",
			},
		},
		{
			name: "rest bad request naming a missing location",
			err: javaError(t, "org.apache.iceberg.exceptions.BadRequestException", map[string]string{
				javaMetadataHTTPStatus:  "400",
				javaMetadataServerError: "NotFoundException",
			}),
			expected: errs.Failure{
				Category: errs.ObjectNotFound, ClassifiedBy: errs.ClassifiedByVendor, Code: "BadRequestException",
				HTTPStatus: 400, ServerErrorType: "NotFoundException",
			},
		},
		// a defect inside the catalog server is the catalog's, not this writer's
		{
			name: "rest server error from a fault inside the catalog",
			err: javaError(t, "org.apache.iceberg.exceptions.ServiceFailureException", map[string]string{
				javaMetadataHTTPStatus:  "500",
				javaMetadataServerError: "IllegalStateException",
				javaMetadataOperation:   "STARTUP",
			}),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "ServiceFailureException",
				Operation: "STARTUP", HTTPStatus: 500, ServerErrorType: "IllegalStateException",
			},
		},
		// a catalog relays an object storage error without its code: S3's message names it
		{
			name: "catalog relays an unknown s3 access key",
			err: javaError(t, "org.apache.iceberg.exceptions.ForbiddenException", map[string]string{
				javaMetadataHTTPStatus:  "403",
				javaMetadataServerError: "S3Exception",
				javaMetadataOperation:   "GET_OR_CREATE_TABLE",
				javaMetadataMessage:     "Forbidden: The Access Key Id you provided does not exist in our records.",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "InvalidAccessKeyId",
				Operation: "GET_OR_CREATE_TABLE", HTTPStatus: 403, ServerErrorType: "S3Exception",
			},
			message: "Access Key Id you provided does not exist",
		},
		{
			name: "catalog relays an s3 checksum trailer the storage lacks",
			err: javaError(t, "org.apache.iceberg.exceptions.BadRequestException", map[string]string{
				javaMetadataHTTPStatus:  "400",
				javaMetadataServerError: "S3Exception",
				javaMetadataMessage:     "Malformed request: Aws MultiChunkedEncoding STREAMING-UNSIGNED-PAYLOAD-TRAILER is not supported.",
			}),
			expected: errs.Failure{
				Category: errs.UnsupportedFeature, ClassifiedBy: errs.ClassifiedByVendor, Code: "NotImplemented",
				HTTPStatus: 400, ServerErrorType: "S3Exception",
			},
			message: "STREAMING-UNSIGNED-PAYLOAD-TRAILER is not supported",
		},
		{
			name: "catalog relays a wrong s3 secret key under its own class",
			err: javaError(t, "org.apache.iceberg.exceptions.ForbiddenException", map[string]string{
				javaMetadataHTTPStatus:  "403",
				javaMetadataServerError: "ForbiddenException",
				javaMetadataMessage:     "Forbidden: The request signature we calculated does not match the signature you provided.",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "SignatureDoesNotMatch",
				HTTPStatus: 403, ServerErrorType: "ForbiddenException",
			},
			message: "request signature we calculated does not match",
		},
		// a relayed message no entry names keeps the class's category
		{
			name: "catalog relays an s3 error no entry names",
			err: javaError(t, "org.apache.iceberg.exceptions.ForbiddenException", map[string]string{
				javaMetadataHTTPStatus:  "403",
				javaMetadataServerError: "S3Exception",
				javaMetadataMessage:     "Forbidden: Access Denied.",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "ForbiddenException",
				HTTPStatus: 403, ServerErrorType: "S3Exception",
			},
			message: "Access Denied",
		},
		// object storage answers that carry only a status
		{
			name: "s3 head request denied",
			err: javaError(t, "software.amazon.awssdk.services.s3.model.S3Exception", map[string]string{
				javaMetadataOrigin:     "org.apache.iceberg.aws.s3.BaseS3File.getObjectMetadata",
				javaMetadataHTTPStatus: "403",
				javaMetadataOperation:  "COMMIT",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "S3Exception",
				Origin: "BaseS3File.getObjectMetadata", Operation: "COMMIT", HTTPStatus: 403,
			},
		},
		{
			name: "gcs denied",
			err: javaError(t, "com.google.api.client.http.HttpResponseException", map[string]string{
				javaMetadataOrigin:     "com.google.api.client.http.HttpRequest.execute",
				javaMetadataHTTPStatus: "403",
				javaMetadataOperation:  "COMMIT",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "HttpResponseException",
				Origin: "HttpRequest.execute", Operation: "COMMIT", HTTPStatus: 403,
			},
		},
		// the JSON client's subclass reads the same way, and a server error means what it does elsewhere
		{
			name: "gcs json api backend error",
			err: javaError(t, "com.google.api.client.googleapis.json.GoogleJsonResponseException", map[string]string{
				javaMetadataHTTPStatus: "503",
				javaMetadataOperation:  "COMMIT",
			}),
			expected: errs.Failure{
				Category: errs.NetworkUnreachable, ClassifiedBy: errs.ClassifiedByVendor, Code: "GoogleJsonResponseException",
				Operation: "COMMIT", HTTPStatus: 503,
			},
		},
		// an old writer sends no status for the Google client: nothing to classify on
		{
			name: "gcs without a status",
			err: javaError(t, "com.google.api.client.http.HttpResponseException", map[string]string{
				javaMetadataOperation: "COMMIT",
			}),
			expected: errs.Failure{
				Category: errs.Unclassified, ClassifiedBy: errs.ClassifiedByDefault, Code: "HttpResponseException",
				ErrorType: "com.google.api.client.http.HttpResponseException", Operation: "COMMIT",
			},
		},
		{
			name: "oss path-style access refused",
			err: javaError(t, "software.amazon.awssdk.services.s3.model.S3Exception", map[string]string{
				javaMetadataCode:       "SecondLevelDomainForbidden",
				javaMetadataHTTPStatus: "403",
			}),
			expected: errs.Failure{
				Category: errs.UnsupportedFeature, ClassifiedBy: errs.ClassifiedByVendor, Code: "SecondLevelDomainForbidden", HTTPStatus: 403,
			},
		},
		{
			name: "storage redirect to another region",
			err: javaError(t, "software.amazon.awssdk.services.s3.model.S3Exception", map[string]string{
				javaMetadataHTTPStatus: "301",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "S3Exception", HTTPStatus: 301,
			},
		},
		{
			name: "table metadata file gone",
			err: javaError(t, "java.io.FileNotFoundException", map[string]string{
				javaMetadataOrigin:    "org.apache.hadoop.fs.RawLocalFileSystem.deprecatedGetFileStatus",
				javaMetadataOperation: "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.ObjectNotFound, ClassifiedBy: errs.ClassifiedByVendor, Code: "FileNotFoundException",
				Origin: "RawLocalFileSystem.deprecatedGetFileStatus", Operation: "GET_OR_CREATE_TABLE",
			},
		},
		{
			name: "storage scheme without a file system",
			err: javaError(t, "org.apache.hadoop.fs.UnsupportedFileSystemException", map[string]string{
				javaMetadataOrigin:    "org.apache.hadoop.fs.FileSystem.getFileSystemClass",
				javaMetadataOperation: "RECORDS",
			}),
			expected: errs.Failure{
				Category: errs.UnsupportedFeature, ClassifiedBy: errs.ClassifiedByVendor, Code: "UnsupportedFileSystemException",
				Origin: "FileSystem.getFileSystemClass", Operation: "RECORDS",
			},
		},
		{
			name: "aws sdk given no value for a setting",
			err: javaError(t, "java.lang.NullPointerException", map[string]string{
				javaMetadataOrigin:    "software.amazon.awssdk.utils.Validate.paramNotNull",
				javaMetadataOperation: "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "NullPointerException",
				Origin: "Validate.paramNotNull", Operation: "GET_OR_CREATE_TABLE",
			},
		},
		// a schema update Iceberg refuses is the table's schema, not a defect in the writer
		{
			name: "schema update iceberg refuses",
			err: javaError(t, "java.lang.IllegalArgumentException", map[string]string{
				javaMetadataOrigin:    "org.apache.iceberg.relocated.com.google.common.base.Preconditions.checkArgument",
				javaMetadataOperation: "EVOLVE_SCHEMA",
			}),
			expected: errs.Failure{
				Category: errs.SchemaUnsupported, ClassifiedBy: errs.ClassifiedByVendor, Code: "IllegalArgumentException",
				Origin: "Preconditions.checkArgument", Operation: "EVOLVE_SCHEMA",
			},
		},
		{
			name: "same class elsewhere stays a writer defect",
			err: javaError(t, "java.lang.IllegalArgumentException", map[string]string{
				javaMetadataOrigin:    "org.apache.iceberg.relocated.com.google.common.base.Preconditions.checkArgument",
				javaMetadataOperation: "GET_OR_CREATE_TABLE",
			}),
			expected: errs.Failure{
				Category: errs.InternalError, ClassifiedBy: errs.ClassifiedByVendor, Code: "IllegalArgumentException",
				Origin: "Preconditions.checkArgument", Operation: "GET_OR_CREATE_TABLE",
			},
		},
		// the startup path: no gRPC call, so the writer leaves the same facts in a file
		{
			name: "startup report",
			err: startupWithReport(t, &errdetails.ErrorInfo{
				Domain: javaErrorDomain,
				Reason: "org.apache.iceberg.exceptions.RESTException",
				Metadata: map[string]string{
					javaMetadataOperation:   "STARTUP",
					javaMetadataOrigin:      "org.apache.iceberg.rest.ErrorHandlers$DefaultErrorHandler.accept",
					javaMetadataHTTPStatus:  "404",
					javaMetadataServerError: "WarehouseNotFound",
				},
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
				Origin: "ErrorHandlers$DefaultErrorHandler.accept", Operation: "STARTUP", HTTPStatus: 404,
				ServerErrorType: "WarehouseNotFound",
			},
		},
		// someone else's ErrorInfo in the file is ignored; the stderr line still names the class
		{
			name: "startup report from another domain",
			err: startupWithReport(t, &errdetails.ErrorInfo{
				Domain: "other", Reason: "x.Y", Metadata: map[string]string{javaMetadataHTTPStatus: "404"},
			}),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
			},
		},
		// an older writer, or one killed before it wrote: the stderr line is all there is
		{
			name: "startup without a report",
			err:  withStartupReport(startupError(restStartupLine), filepath.Join(t.TempDir(), "absent.pb")),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
			},
		},
		{
			name: "unparsable status is dropped",
			err: javaError(t, "org.apache.iceberg.exceptions.RESTException", map[string]string{
				javaMetadataHTTPStatus: "four-oh-four",
			}),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "RESTException",
			},
		},
		// the writer reports the innermost cause, so a failed handshake arrives as the cert check
		{
			name: "certificate not trusted",
			err:  javaError(t, "sun.security.provider.certpath.SunCertPathBuilderException", nil),
			expected: errs.Failure{
				Category: errs.TLSFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "SunCertPathBuilderException",
			},
		},
		{
			name: "glue signing code",
			err: javaError(t, "software.amazon.awssdk.services.glue.model.GlueException", map[string]string{
				javaMetadataCode: "InvalidSignatureException",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "InvalidSignatureException",
			},
		},
		{
			name: "a code the writer sent outranks the message",
			err: javaError(t, "software.amazon.awssdk.services.glue.model.GlueException", map[string]string{
				javaMetadataCode:    "UnrecognizedClientException",
				javaMetadataMessage: "The security token included in the request is invalid. (Service: Glue, Status Code: 400)",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "UnrecognizedClientException",
			},
			message: "The security token included in the request is invalid",
		},
		{
			name: "sqlstate",
			err: javaError(t, "org.postgresql.util.PSQLException", map[string]string{
				javaMetadataCode: "28P01",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "28P01",
			},
		},
		{
			name: "jdbc catalog still starting up",
			err: javaError(t, "org.postgresql.util.PSQLException", map[string]string{
				javaMetadataCode: "57P03",
			}),
			expected: errs.Failure{
				Category: errs.NetworkUnreachable, ClassifiedBy: errs.ClassifiedByVendor, Code: "57P03",
			},
		},
		// a class or code shared with unrelated failures: the throw site or the full code decides
		{
			name: "only one s3 key set",
			err: javaError(t, "org.apache.iceberg.exceptions.ValidationException", map[string]string{
				javaMetadataOrigin: "org.apache.iceberg.aws.s3.S3FileIOProperties.<init>",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "ValidationException",
				Origin: "S3FileIOProperties.<init>",
			},
		},
		{
			name: "validation of records",
			err: javaError(t, "org.apache.iceberg.exceptions.ValidationException", map[string]string{
				javaMetadataOrigin: "org.apache.iceberg.SchemaUpdate.updateColumn",
			}),
			expected: errs.Failure{
				Category: errs.SchemaUnsupported, ClassifiedBy: errs.ClassifiedByVendor, Code: "ValidationException",
				Origin: "SchemaUpdate.updateColumn",
			},
		},
		{
			name: "no driver for the jdbc url",
			err: javaError(t, "java.sql.SQLException", map[string]string{
				javaMetadataCode:   "08001",
				javaMetadataOrigin: "java.sql.DriverManager.getConnection",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "08001",
				Origin: "DriverManager.getConnection",
			},
		},
		{
			name: "jdbc connection refused",
			err: javaError(t, "org.postgresql.util.PSQLException", map[string]string{
				javaMetadataCode:   "08001",
				javaMetadataOrigin: "sun.nio.ch.Net.pollConnect",
			}),
			expected: errs.Failure{
				Category: errs.NetworkUnreachable, ClassifiedBy: errs.ClassifiedByVendor, Code: "08001",
				Origin: "Net.pollConnect",
			},
		},
		{
			name: "jdbc server rejected the connection",
			err: javaError(t, "org.postgresql.util.PSQLException", map[string]string{
				javaMetadataCode: "08004",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "08004",
			},
		},
		{
			name: "jdbc insufficient privilege",
			err: javaError(t, "org.postgresql.util.PSQLException", map[string]string{
				javaMetadataCode: "42501",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "42501",
			},
		},
		// a token endpoint's answers, which Iceberg raises as one class
		{
			name: "oauth credential invalid or expired",
			err: javaError(t, "org.apache.iceberg.exceptions.BadRequestException", map[string]string{
				javaMetadataOrigin:      "org.apache.iceberg.rest.ErrorHandlers$OAuthErrorHandler.accept",
				javaMetadataHTTPStatus:  "400",
				javaMetadataServerError: "invalid_grant",
			}),
			expected: errs.Failure{
				Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "BadRequestException",
				Origin: "ErrorHandlers$OAuthErrorHandler.accept", HTTPStatus: 400, ServerErrorType: "invalid_grant",
			},
		},
		{
			name: "oauth client not allowed this grant",
			err: javaError(t, "org.apache.iceberg.exceptions.BadRequestException", map[string]string{
				javaMetadataHTTPStatus:  "400",
				javaMetadataServerError: "unauthorized_client",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "BadRequestException",
				HTTPStatus: 400, ServerErrorType: "unauthorized_client",
			},
		},
		{
			name: "oauth scope wrong stays a config mistake",
			err: javaError(t, "org.apache.iceberg.exceptions.BadRequestException", map[string]string{
				javaMetadataHTTPStatus:  "400",
				javaMetadataServerError: "invalid_scope",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "BadRequestException",
				HTTPStatus: 400, ServerErrorType: "invalid_scope",
			},
		},
		// one class, different meanings by throw site
		{
			name: "storage the writer has no file system for",
			err: javaError(t, "java.lang.ClassNotFoundException", map[string]string{
				javaMetadataOrigin: "org.apache.hadoop.conf.Configuration.getClassByName",
			}),
			expected: errs.Failure{
				Category: errs.UnsupportedFeature, ClassifiedBy: errs.ClassifiedByVendor, Code: "ClassNotFoundException",
				Origin: "Configuration.getClassByName",
			},
		},
		{
			name: "class missing from the writer itself",
			err: javaError(t, "java.lang.ClassNotFoundException", map[string]string{
				javaMetadataOrigin: "java.net.URLClassLoader.findClass",
			}),
			expected: errs.Failure{
				Category: errs.InternalError, ClassifiedBy: errs.ClassifiedByVendor, Code: "ClassNotFoundException",
				Origin: "URLClassLoader.findClass",
			},
		},
		{
			name: "hive metastore unreachable",
			err: javaError(t, "org.apache.hadoop.hive.metastore.api.MetaException", map[string]string{
				javaMetadataOrigin: "org.apache.hadoop.hive.metastore.HiveMetaStoreClient.open",
			}),
			expected: errs.Failure{
				Category: errs.NetworkUnreachable, ClassifiedBy: errs.ClassifiedByVendor, Code: "MetaException",
				Origin: "HiveMetaStoreClient.open",
			},
		},
		{
			name: "hive uri that does not parse",
			err: javaError(t, "org.apache.hadoop.hive.metastore.api.MetaException", map[string]string{
				javaMetadataOrigin: "org.apache.hadoop.hive.metastore.utils.MetaStoreUtils.logAndThrowMetaException",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "MetaException",
				Origin: "MetaStoreUtils.logAndThrowMetaException",
			},
		},
		{
			name: "hive metastore refused the request",
			err: javaError(t, "org.apache.hadoop.hive.metastore.api.MetaException", map[string]string{
				javaMetadataOrigin: "org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore$create_database_result$create_database_resultStandardScheme.read",
			}),
			expected: errs.Failure{
				Category: errs.CatalogError, ClassifiedBy: errs.ClassifiedByVendor, Code: "MetaException",
				Origin: "ThriftHiveMetastore$create_database_result$create_database_resultStandardScheme.read",
			},
		},
		{
			name: "catalog url without a scheme",
			err: javaError(t, "org.apache.hc.core5.http.ProtocolException", map[string]string{
				javaMetadataOrigin: "org.apache.hc.client5.http.impl.routing.DefaultRoutePlanner.determineRoute",
			}),
			expected: errs.Failure{
				Category: errs.ConfigInvalid, ClassifiedBy: errs.ClassifiedByVendor, Code: "ProtocolException",
				Origin: "DefaultRoutePlanner.determineRoute",
			},
		},
		// a malformed origin is dropped, not half-reported
		{
			name: "origin without a method",
			err: javaError(t, "org.apache.iceberg.exceptions.ForbiddenException", map[string]string{
				javaMetadataOrigin: "main",
			}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByVendor, Code: "ForbiddenException",
			},
		},
		{
			name: "startup, port held by another writer",
			err:  startupError("Iceberg writer failed to start [java.net.BindException]: Address already in use"),
			expected: errs.Failure{
				Category: errs.ConcurrencyConflict, ClassifiedBy: errs.ClassifiedByVendor, Code: "BindException",
			},
		},
		{
			name: "startup without the line",
			err:  fmt.Errorf("%w: %w", errJVMStart, &exec.ExitError{}),
			expected: errs.Failure{
				Category: errs.Unclassified, ClassifiedBy: errs.ClassifiedByDefault, Code: codeJVMStartFailed, ErrorType: "*exec.ExitError",
			},
		},
		{
			name: "startup stopped by this machine",
			err:  fmt.Errorf("%w: %w", errJVMStart, &os.PathError{Op: "fork/exec", Path: "/usr/bin/java", Err: syscall.EACCES}),
			expected: errs.Failure{
				Category: errs.PermissionDenied, ClassifiedBy: errs.ClassifiedByStdlib, Code: "permission_denied",
			},
		},
		// the transport's own answers, for calls the writer never handled
		{
			name: "writer not listening",
			err:  transportError(t, codes.Unavailable),
			expected: errs.Failure{
				Category: errs.NetworkUnreachable, ClassifiedBy: errs.ClassifiedByVendor, Code: "grpc.Unavailable",
			},
		},
		{
			name: "a detail that is not the writer's is skipped",
			err:  transportError(t, codes.DeadlineExceeded, &errdetails.RetryInfo{}),
			expected: errs.Failure{
				Category: errs.Timeout, ClassifiedBy: errs.ClassifiedByVendor, Code: "grpc.DeadlineExceeded",
			},
		},
		{
			name: "internal without the writer's detail",
			err:  transportError(t, codes.Internal),
			expected: errs.Failure{
				Category: errs.Unclassified, ClassifiedBy: errs.ClassifiedByDefault, Code: "grpc.Internal",
			},
		},
		// no rule covers the class, and a code of the wrong length is no SQLSTATE
		{
			name: "unknown exception keeps its class",
			err: javaError(t, "com.example.CatalogHiccupException", map[string]string{
				javaMetadataCode: "123",
			}),
			expected: errs.Failure{
				Category: errs.Unclassified, ClassifiedBy: errs.ClassifiedByDefault, Code: "123",
				ErrorType: "com.example.CatalogHiccupException",
			},
		},
		{
			name: "a write the writer raised without a cause",
			err:  destination.WriteFailure(errors.New("failed to flush data file")),
			expected: errs.Failure{
				Category: errs.DestinationWriteError, ClassifiedBy: errs.ClassifiedByPrecondition,
			},
		},
	}

	// Every binary links both writers: a write failure in a Parquet run is not Iceberg's.
	t.Run("a write failure in a run without an iceberg writer", func(t *testing.T) {
		inUse.Store(false)
		defer inUse.Store(true)
		assert.Nil(t, classify(destination.WriteFailure(errors.New("failed to write in parquet file"))))
	})

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The path ReportFailure takes, so a failure classified where it was read counts too.
			got := errs.From(errs.Classify(tc.err))
			assert.Equal(t, component, got.Component)
			got.Component = ""
			if tc.message != "" {
				assert.Contains(t, got.Message, tc.message)
				got.Message = ""
			}
			assert.Equal(t, tc.expected, got)
		})
	}
}

package parquet

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/objstorage"
	"github.com/datazip-inc/olake/utils/errs"
)

// Codes for conditions this writer detects itself, where no vendor error exists to read.
const codeNoDestinationConfigured = "parquet.no_destination_configured"

// Registered so ReportFailure can classify without knowing which connector ran. Only S3, Azure
// and filesystem evidence lives here; DNS, TLS and socket failures belong to utils/errs.
func init() { errs.Register("parquet", classify) }

// inUse is set when this run builds a Parquet writer. Every binary links both writers, and S3,
// disk and write-marker errors do not say which one raised them: without it, a full disk under
// the Iceberg writer's index would be reported as Parquet's.
var inUse atomic.Bool

// classify reads S3 (aws-sdk-go v1) and the local filesystem, then the writer marker. Order is
// the substance: a write can fail on a full disk, refused credentials or an unencodable value,
// and only the last is a write error, so the specific causes are checked first.
func classify(err error) *errs.Failure {
	if !inUse.Load() {
		return nil
	}
	if f := fromAWSError(err, 0); f != nil {
		return f
	}
	if f := fromAzureError(err); f != nil {
		return f
	}
	if f := errs.Filesystem(err); f != nil {
		return f
	}
	// Nothing more specific explained it, and the writer raised it.
	if destination.IsWriteFailure(err) {
		return &errs.Failure{
			Category:     errs.DestinationWriteError,
			ClassifiedBy: errs.ClassifiedByPrecondition,
		}
	}
	return nil
}

// maxOrigErrDepth bounds the OrigErr walk so a self-referencing error cannot recurse without end.
const maxOrigErrDepth = 8

// fromAWSError classifies an aws-sdk-go v1 error. v1 predates error wrapping: the cause sits
// behind OrigErr() with no Unwrap, so errors.As cannot reach the DNS, TLS and socket failures
// underneath. An unmapped code has its cause pulled out by hand and sent to the shared rules.
func fromAWSError(err error, depth int) *errs.Failure {
	var awsErr awserr.Error
	if !errors.As(err, &awsErr) {
		return nil
	}

	if category, ok := objstorage.ServiceCodeCategories[awsErr.Code()]; ok {
		return &errs.Failure{
			Category:     category,
			ClassifiedBy: errs.ClassifiedByVendor,
			Code:         awsErr.Code(),
		}
	}

	// Coarser than a code but never absent on a response error, and what lets S3-compatible
	// endpoints classify at all.
	var requestFailure awserr.RequestFailure
	if errors.As(err, &requestFailure) {
		if category := objstorage.StatusCategory(requestFailure.StatusCode()); category != "" {
			code := awsErr.Code()
			if code == "" {
				// Prefixed so a bare status cannot be read as a service code; both share
				// one telemetry field.
				code = fmt.Sprintf("http_%d", requestFailure.StatusCode())
			}
			return &errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByVendor, Code: code}
		}
	}

	// Neither a known code nor a usable status: open the error and classify what is under it.
	if cause := awsErr.OrigErr(); cause != nil && depth < maxOrigErrDepth {
		if f := fromAWSError(cause, depth+1); f != nil {
			return f
		}
		if underlying := errs.Standard(cause); underlying.Category != errs.Unclassified {
			return &underlying
		}
	}

	// A service code with nothing else to say about it.
	return &errs.Failure{
		Category:     errs.Unclassified,
		ClassifiedBy: errs.ClassifiedByDefault,
		Code:         awsErr.Code(),
	}
}

// azureCodeCategories maps the error code Azure Blob Storage returns (x-ms-error-code) to a
// category. Read before the status: Azure answers 403 for a rejected signature as well as for a
// missing role, and only the code tells them apart.
var azureCodeCategories = map[bloberror.Code]errs.Category{
	bloberror.AuthenticationFailed:        errs.AuthFailed,
	bloberror.InvalidAuthenticationInfo:   errs.AuthFailed,
	bloberror.NoAuthenticationInformation: errs.AuthFailed,

	bloberror.AuthorizationFailure:              errs.PermissionDenied,
	bloberror.AuthorizationPermissionMismatch:   errs.PermissionDenied,
	bloberror.AuthorizationSourceIPMismatch:     errs.PermissionDenied,
	bloberror.AuthorizationResourceTypeMismatch: errs.PermissionDenied,
	bloberror.InsufficientAccountPermissions:    errs.PermissionDenied,
	bloberror.AccountIsDisabled:                 errs.PermissionDenied,

	bloberror.ContainerNotFound: errs.ObjectNotFound,
	bloberror.BlobNotFound:      errs.ObjectNotFound,

	bloberror.InvalidResourceName: errs.ConfigInvalid,
	bloberror.InvalidURI:          errs.ConfigInvalid,

	bloberror.ServerBusy:        errs.ResourceExhausted,
	bloberror.OperationTimedOut: errs.Timeout,
	bloberror.InternalError:     errs.NetworkUnreachable,
}

// fromAzureError classifies an Azure Blob Storage response by its error code, then its status,
// and a credential Azure AD refused before any request was sent.
func fromAzureError(err error) *errs.Failure {
	var authErr *azidentity.AuthenticationFailedError
	if errors.As(err, &authErr) {
		return &errs.Failure{Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "AuthenticationFailedError"}
	}
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return nil
	}
	f := &errs.Failure{ClassifiedBy: errs.ClassifiedByVendor, Code: respErr.ErrorCode}
	if category, ok := azureCodeCategories[bloberror.Code(respErr.ErrorCode)]; ok {
		f.Category = category
		return f
	}
	if category := objstorage.StatusCategory(respErr.StatusCode); category != "" {
		if f.Code == "" {
			f.Code = fmt.Sprintf("http_%d", respErr.StatusCode)
		}
		f.Category = category
		return f
	}
	f.Category, f.ClassifiedBy = errs.Unclassified, errs.ClassifiedByDefault
	return f
}

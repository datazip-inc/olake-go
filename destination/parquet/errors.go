package parquet

import (
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/objstorage"
	"github.com/datazip-inc/olake/utils/errs"
)

// Codes for conditions this writer detects itself, where no vendor error exists to read.
const (
	codeNoDestinationConfigured = "parquet.no_destination_configured"
	codeConfigValidationFailed  = "parquet.config_validation_failed"
)

// Registered so ReportFailure can classify without knowing which connector ran. Only S3 and Azure
// evidence lives here; disk, DNS, TLS and socket failures belong to utils/errs.
func init() { errs.Register("parquet", classify) }

// inUse is set when this run builds a Parquet writer. Every binary links both writers, and S3,
// disk and write-marker errors do not say which one raised them: without it, a full disk under
// the Iceberg writer's index would be reported as Parquet's.
var inUse atomic.Bool

// classify reads S3 (aws-sdk-go-v2), Azure and the local filesystem, then the writer marker. Order
// is the substance: a write can fail on a full disk, refused credentials or an unencodable value,
// and only the last is a write error, so the specific causes are checked first.
func classify(err error) *errs.Failure {
	if !inUse.Load() {
		return nil
	}
	if f := fromS3Error(err); f != nil {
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

// maxS3CauseDepth bounds the cause walk so a self-referencing error cannot recurse without end.
const maxS3CauseDepth = 8

// fromS3Error classifies an aws-sdk-go-v2 error. Service codes and HTTP statuses come from the
// smithy chain. A generated API error is a leaf: it does not implement Unwrap, so unlike v1's
// OrigErr there is no cause beneath one. DNS, TLS and socket failures never carry an API error
// (they sit on the request-send error) and reach the shared rules when this returns nil, or
// through errs.Standard on the whole chain. The cause walk below only runs for an API error
// that itself unwraps.
func fromS3Error(err error) *errs.Failure {
	return classifyS3(err, 0)
}

func classifyS3(err error, depth int) *errs.Failure {
	var apiErr smithy.APIError
	hasAPI := errors.As(err, &apiErr)
	if hasAPI {
		if category, ok := objstorage.ServiceCodeCategories[apiErr.ErrorCode()]; ok {
			return &errs.Failure{
				Category:     category,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         apiErr.ErrorCode(),
			}
		}
	}

	// Coarser than a code but present on a response, and what lets S3-compatible
	// endpoints classify at all.
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		if category := objstorage.StatusCategory(respErr.HTTPStatusCode()); category != "" {
			code := ""
			if hasAPI {
				code = apiErr.ErrorCode()
			}
			if code == "" {
				// Prefixed so a bare status cannot be read as a service code; both share
				// one telemetry field.
				code = fmt.Sprintf("http_%d", respErr.HTTPStatusCode())
			}
			return &errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByVendor, Code: code}
		}
	}

	if hasAPI && depth < maxS3CauseDepth {
		if cause := errors.Unwrap(apiErr); cause != nil {
			if nested := classifyS3(cause, depth+1); nested != nil {
				return nested
			}
			if underlying := errs.Standard(cause); underlying.Category != errs.Unclassified {
				return &underlying
			}
		}
	}

	if !hasAPI {
		return nil
	}

	// A service code the map does not name. errs.Standard walks the whole chain, so a
	// canceled or unreachable cause beside the API error keeps the more specific category.
	if underlying := errs.Standard(err); underlying.Category != errs.Unclassified {
		return &underlying
	}

	return &errs.Failure{
		Category:     errs.Unclassified,
		ClassifiedBy: errs.ClassifiedByDefault,
		Code:         apiErr.ErrorCode(),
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

// noIdentityType is the type of the error a login gives when it finds no identity to use. azidentity
// exports only its constructor.
var noIdentityType = reflect.TypeOf(azidentity.NewCredentialUnavailableError(""))

// fromAzureError classifies an Azure Blob Storage response by its error code, then its status,
// and a login that Azure AD refused or that had no identity to use, before any storage request was sent.
// The error of a login Azure AD never answered carries no response and is left to the shared rules.
func fromAzureError(err error) *errs.Failure {
	var authErr *azidentity.AuthenticationFailedError
	if errors.As(err, &authErr) && authErr.RawResponse != nil {
		return &errs.Failure{Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "AuthenticationFailedError"}
	}
	if errors.As(err, reflect.New(noIdentityType).Interface()) {
		return &errs.Failure{Category: errs.AuthFailed, ClassifiedBy: errs.ClassifiedByVendor, Code: "CredentialUnavailableError"}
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

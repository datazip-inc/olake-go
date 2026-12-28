// The object store interface the 2PC code runs on, its S3 and Azure implementations (separate
// packages) and the helpers that read their errors.

package parquet

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/datazip-inc/olake/destination/parquet/azure"
	"github.com/datazip-inc/olake/destination/parquet/s3"
)

// errObjectNotFound is the missing-object error returned by an in-memory store.
// S3 and Azure keep their own classifiers on the store.
var errObjectNotFound = errors.New("object not found")

// objectStore is S3 or Azure Blob. 2PC uses Get/List/Copy/Delete.
// The store name is the Kind string on the S3 or Azure store.
// ObjectKey is used to construct the key for the object.
// Put is used to upload data to the object.
// UploadFile is used to upload a file to the object.
// Get reads a whole small object into memory, such as finish or metadata JSON. It is not for Parquet files.
// List is used to list objects with a prefix.
// Copy is used to copy an object to another object.
// Delete is used to delete an object
// DeletePrefix is used to delete objects with a prefix.
type objectStore interface {
	ObjectKey(relativePath string) string
	Put(ctx context.Context, key string, data []byte) error
	UploadFile(ctx context.Context, key string, file *os.File) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Copy(ctx context.Context, srcKey, dstKey string) error
	Delete(ctx context.Context, key string) error
	DeletePrefix(ctx context.Context, prefix string) error
}

// storeKind reads the Kind string from the concrete store.
func storeKind(store objectStore) string {
	switch s := store.(type) {
	case *s3.Store:
		return s.Kind
	case *azure.Store:
		return s.Kind
	default:
		return ""
	}
}

// objectNotFound reports a missing object. S3 and Azure classify their SDK errors;
// any other store uses errObjectNotFound.
func objectNotFound(store objectStore, err error) bool {
	switch s := store.(type) {
	case *s3.Store:
		return s.IsNotFound(err)
	case *azure.Store:
		return s.IsNotFound(err)
	default:
		return errors.Is(err, errObjectNotFound)
	}
}

// objectRateLimited reports a throttle response from the concrete store.
func objectRateLimited(store objectStore, err error) bool {
	switch s := store.(type) {
	case *s3.Store:
		return s.IsRateLimitError(err)
	case *azure.Store:
		return s.IsRateLimitError(err)
	default:
		return false
	}
}

func newObjectStore(config *Config) (objectStore, error) {
	switch {
	case config.usingAzure():
		return azure.New(azure.Config{
			AuthType:         config.AzureAuthType,
			AccountName:      config.AzureStorageAccountName,
			AccountKey:       config.AzureStorageAccountKey,
			Container:        config.AzureContainerName,
			Prefix:           config.AzurePath,
			Endpoint:         config.AzureEndpoint,
			SASToken:         config.AzureSASToken,
			ConnectionString: config.AzureConnectionString,
			ClientID:         config.AzureClientID,
		})
	case config.usingS3():
		return s3.New(s3.Config{
			Bucket:     config.Bucket,
			Region:     config.Region,
			AccessKey:  config.AccessKey,
			SecretKey:  config.SecretKey,
			Prefix:     config.Prefix,
			S3Endpoint: config.S3Endpoint,
		})
	default:
		return nil, fmt.Errorf("no object store configured")
	}
}

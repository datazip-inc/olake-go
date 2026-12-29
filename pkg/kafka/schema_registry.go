package kafka

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/linkedin/goavro/v2"
)

// Init initializes the HTTP client for the SchemaRegistryClient
func (c *SchemaRegistryClient) Init() {
	if c.httpClient == nil {
		c.httpClient = &http.Client{
			Timeout: 30 * time.Second,
		}
	}
}

// schemaRegistryGetRequest makes an authenticated HTTP GET request to the schema registry
func (c *SchemaRegistryClient) schemaRegistryGetRequest(path string) (*http.Response, error) {
	url := fmt.Sprintf("%s%s", c.Endpoint, path)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Set authentication headers (bearer token takes priority over basic auth)
	if c.BearerToken != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.BearerToken))
	} else if c.Username != "" && c.Password != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")

	return c.httpClient.Do(req)
}

// FetchSchema looks up a schema by the ID carried in a Kafka message.
func (c *SchemaRegistryClient) FetchSchema(schemaID uint32) (*types.RegisteredSchema, error) {
	if schema, ok := c.schemaMap.Load(schemaID); ok {
		return schema.(*types.RegisteredSchema), nil
	}

	schema, err := c.fetchSchema(fmt.Sprintf("/schemas/ids/%d", schemaID), fmt.Sprintf("schema ID %d", schemaID))
	if err != nil {
		return nil, err
	}
	c.schemaMap.Store(schemaID, schema)
	return schema, nil
}

// FetchLatestSchema returns the latest schema registered under subject.
// It queries the registry on every call so it can see newly registered versions.
func (c *SchemaRegistryClient) FetchLatestSchema(subject string) (*types.RegisteredSchema, error) {
	return c.fetchSubjectVersion(subject, "latest")
}

// FetchSchemaBySubject returns a specific version of the schema registered under subject.
func (c *SchemaRegistryClient) FetchSchemaBySubject(subject string, version int) (*types.RegisteredSchema, error) {
	if version < 1 || version > math.MaxInt32 {
		return nil, fmt.Errorf("schema version must be between 1 and %d, got %d", math.MaxInt32, version)
	}
	return c.fetchSubjectVersion(subject, strconv.Itoa(version))
}

func (c *SchemaRegistryClient) fetchSubjectVersion(subject, version string) (*types.RegisteredSchema, error) {
	if subject == "" {
		return nil, fmt.Errorf("schema subject is required")
	}
	escapedSubject := url.PathEscape(subject)
	switch subject {
	case ".":
		escapedSubject = "%2E"
	case "..":
		escapedSubject = "%2E%2E"
	}
	path := fmt.Sprintf("/subjects/%s/versions/%s", escapedSubject, version)
	return c.fetchSchema(path, fmt.Sprintf("subject %q version %s", subject, version))
}

func (c *SchemaRegistryClient) fetchSchema(path, description string) (*types.RegisteredSchema, error) {
	resp, err := c.schemaRegistryGetRequest(path)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch schema: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, registryStatusFailure(resp.StatusCode,
			fmt.Errorf("schema registry returned status %d for %s", resp.StatusCode, description))
	}

	var schemaResp struct {
		Schema     string `json:"schema"`
		SchemaType string `json:"schemaType"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&schemaResp); err != nil {
		return nil, fmt.Errorf("failed to decode schema response: %w", err)
	}

	schemaType := types.SchemaType(schemaResp.SchemaType)
	if schemaType == "" {
		schemaType = types.SchemaTypeAvro
	}

	registered := &types.RegisteredSchema{
		SchemaType: schemaType,
	}

	if schemaType == types.SchemaTypeAvro {
		normalizedSchema, err := typeutils.NormalizeAvroSchema(schemaResp.Schema)
		if err != nil {
			return nil, fmt.Errorf("failed to normalize %s: %w", description, err)
		}
		codec, err := goavro.NewCodec(normalizedSchema)
		if err != nil {
			return nil, fmt.Errorf("failed to create Avro codec for %s: %w", description, err)
		}
		registered.Codec = codec
	}

	return registered, nil
}

// Validate validates the schema registry connection using lightweight /subject request
func (c *SchemaRegistryClient) Validate() error {
	resp, err := c.schemaRegistryGetRequest("/subjects")
	if err != nil {
		return fmt.Errorf("failed to connect to schema registry: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return registryStatusFailure(resp.StatusCode,
			fmt.Errorf("schema registry authentication failed: invalid credentials"))
	}
	if resp.StatusCode == http.StatusForbidden {
		return registryStatusFailure(resp.StatusCode,
			fmt.Errorf("schema registry authentication failed: access forbidden"))
	}
	if resp.StatusCode != http.StatusOK {
		return registryStatusFailure(resp.StatusCode,
			fmt.Errorf("schema registry returned unexpected status: %d", resp.StatusCode))
	}

	return nil
}

// registryStatusFailure classifies a schema-registry response by its HTTP status. The registry
// is plain HTTP with no typed errors, and the status is gone by the time the error reaches the
// command, so it is classified here rather than in the driver. Unmapped statuses pass through.
func registryStatusFailure(status int, err error) error {
	var category errs.Category
	switch {
	case status == http.StatusUnauthorized:
		category = errs.AuthFailed
	case status == http.StatusForbidden:
		category = errs.PermissionDenied
	case status == http.StatusNotFound:
		category = errs.ObjectNotFound
	case status == http.StatusRequestTimeout:
		category = errs.Timeout
	case status == http.StatusTooManyRequests:
		category = errs.ResourceExhausted
	case status >= 500:
		category = errs.NetworkUnreachable
	default:
		return err
	}
	return errs.Attach(err, errs.Failure{
		Category:     category,
		ClassifiedBy: errs.ClassifiedByVendor,
		// Prefixed so it cannot be read as a Kafka protocol code, which is a bare number in
		// the same telemetry field.
		Code: fmt.Sprintf("schema_registry.http_%d", status),
	})
}

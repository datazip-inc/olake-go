package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
)

// The Java sidecar: process start, gRPC clients and Shutdown, and one method per call the engine
// makes, each with its per-call limit and its failure class.

const (
	// defaultServerPort is the port the single shared JVM listens on.
	defaultServerPort = 50051
	// Java class implementing Iceberg's S3FileIOAwsClientFactory
	olakeS3ClientFactoryClass = "io.olake.iceberg.OlakeS3ClientFactory"
	// Go and Java share the container's memory: 60% for Go, 30% for Java's heap. Java gets what it must
	// have: it keeps the snapshot list of every open table in memory, and the sync fails when that does
	// not fit. Go gets the rest, because with less memory it normally only gets slower. 10% stays free
	// for Java's memory outside its heap, the kernel, and Go going over its soft limit.
	javaMaxRAMPercentage = "30.0"
	goMemoryPercent      = 60
	// closeSessionTimeout is the CLOSE_SESSION limit.
	closeSessionTimeout = 10 * time.Second
	// dropSessionID is the thread ID for DROP_TABLE.
	dropSessionID = "iceberg_destination_drop"
)

// javaClients is the sidecar's three gRPC services. One connection serves all of them; tests
// replace them with fakes.
type javaClients interface {
	proto.RecordIngestServiceClient
	proto.ArrowIngestServiceClient
	proto.TableIndexServiceClient
}

// grpcClients is javaClients over one gRPC connection.
type grpcClients struct {
	proto.RecordIngestServiceClient
	proto.ArrowIngestServiceClient
	proto.TableIndexServiceClient
}

type serverInstance struct {
	port               int
	cmd                *exec.Cmd
	conn               *grpc.ClientConn
	clients            javaClients
	gcpCredentialsTemp string // temp file holding gcp_service_account_json content, if used; cleaned up on Shutdown
	shutdown           sync.Once
}

// getServerConfigJSON builds the catalog/storage-level config the JVM consumes
// at startup. Per-stream concepts (namespace, upsert, identifier-fields,
// partition spec) are deliberately *not* included here — they ride on every
// per-request payload instead.
func getServerConfigJSON(config *Config, port int, arrowWriterEnabled bool, gcpCredsTemp, failureReport string) ([]byte, error) {
	serverConfig := map[string]interface{}{
		"port":                 fmt.Sprintf("%d", port),
		"warehouse":            config.IcebergS3Path,
		"catalog-name":         config.CatalogName,
		"table-prefix":         "",
		"write.format.default": "parquet",
		"arrow-writer-enabled": strconv.FormatBool(arrowWriterEnabled),
	}

	addMapKeyIfNotEmpty := func(key, value string) {
		if value != "" {
			serverConfig[key] = value
		}
	}
	switch config.CatalogType {
	case GlueCatalog:
		serverConfig["catalog-impl"] = "org.apache.iceberg.aws.glue.GlueCatalog"
		// if custom glue endpoint creds are passed
		if config.UseGlueAdditionalConfig {
			addMapKeyIfNotEmpty("client.factory", "io.olake.iceberg.OlakeAwsClientFactory")
			addMapKeyIfNotEmpty("glue.access-key-id", config.GlueAccessKey)
			addMapKeyIfNotEmpty("glue.secret-access-key", config.GlueSecretKey)
			addMapKeyIfNotEmpty("glue.endpoint", config.GlueEndpoint)
			addMapKeyIfNotEmpty("glue.id", config.GlueCatalogID)
			addMapKeyIfNotEmpty("glue.region", config.GlueRegion)
		}
	case JDBCCatalog:
		serverConfig["catalog-impl"] = "org.apache.iceberg.jdbc.JdbcCatalog"
		serverConfig["uri"] = config.JDBCUrl
		addMapKeyIfNotEmpty("jdbc.user", config.JDBCUsername)
		addMapKeyIfNotEmpty("jdbc.password", config.JDBCPassword)
	case HiveCatalog:
		serverConfig["catalog-impl"] = "org.apache.iceberg.hive.HiveCatalog"
		serverConfig["uri"] = config.HiveURI
		serverConfig["clients"] = strconv.Itoa(config.HiveClients)
		serverConfig["hive.metastore.sasl.enabled"] = strconv.FormatBool(config.HiveSaslEnabled)
		serverConfig["engine.hive.enabled"] = "true"
	case RestCatalog:
		// Iceberg's RESTCatalog, recording the HTTP response of each failed call.
		serverConfig["catalog-impl"] = "io.olake.iceberg.OlakeRESTCatalog"
		serverConfig["uri"] = config.RestCatalogURL
		serverConfig["rest.sigv4-enabled"] = strconv.FormatBool(config.RestSigningV4)
		addMapKeyIfNotEmpty("rest.signing-name", config.RestSigningName)
		addMapKeyIfNotEmpty("rest.signing-region", config.RestSigningRegion)
		addMapKeyIfNotEmpty("token", config.RestToken)
		addMapKeyIfNotEmpty("oauth2-server-uri", config.RestOAuthURI)
		addMapKeyIfNotEmpty("rest.auth.type", config.RestAuthType)
		addMapKeyIfNotEmpty("credential", config.RestCredential)
		addMapKeyIfNotEmpty("scope", config.RestScope)
		addMapKeyIfNotEmpty("gcp.auth.credentials-path", gcpCredsTemp)
		addMapKeyIfNotEmpty("gcp.auth.scopes", config.GCPAuthScopes)
		// BigLake requires this header for request routing/billing.
		addMapKeyIfNotEmpty("header.x-goog-user-project", config.GCPProjectID)
		// Horizon and BigLake
		addMapKeyIfNotEmpty("header.X-Iceberg-Access-Delegation", config.RESTAccessDelegation)
	default:
		return nil, errs.Precondition(errs.ConfigInvalid, codeUnsupportedCatalogType,
			fmt.Errorf("unsupported catalog type: %s", config.CatalogType))
	}
	// Only set access keys if explicitly provided, otherwise they'll be picked up from
	// environment variables or AWS credential files
	serverConfig["s3.path-style-access"] = utils.Ternary(config.S3PathStyle, "true", "false").(string)
	addMapKeyIfNotEmpty("s3.access-key-id", config.AccessKey)
	addMapKeyIfNotEmpty("s3.secret-access-key", config.SecretKey)
	addMapKeyIfNotEmpty("aws.profile", config.ProfileName)
	addMapKeyIfNotEmpty("aws.session-token", config.SessionToken)
	if config.Region != "" {
		serverConfig["s3.region"] = config.Region
		// Horizon - same value as Snowflake client.region
		if config.RESTAccessDelegation != "" {
			serverConfig["client.region"] = config.Region
		}
	} else if config.S3Endpoint == "" && config.CatalogType == GlueCatalog {
		logger.Warnf("No region explicitly provided for Glue catalog, the Java process will attempt to use region from AWS environment")
	}

	if config.S3Endpoint != "" {
		serverConfig["s3.endpoint"] = config.S3Endpoint
	}
	// Some s3-compatible stores (GCS's S3-interop) return 404 when deleting a
	// missing key where AWS returns 204, and Iceberg expects the AWS behavior.
	// The wrapper is a no-op on stores with AWS semantics.
	serverConfig["s3.client-factory-impl"] = olakeS3ClientFactoryClass
	serverConfig["io-impl"] = "org.apache.iceberg.io.ResolvingFileIO"
	serverConfig["s3.ssl-enabled"] = utils.Ternary(config.S3UseSSL, "true", "false").(string)
	// Read by the writer itself, never passed on to the catalog.
	addMapKeyIfNotEmpty("failure-report-path", failureReport)
	return json.Marshal(serverConfig)
}

// writeGCPCredsTempFile materializes inline gcp_service_account_json content to a
// temp file, since GoogleAuthManager only reads credentials from a file path.
// Returns "" if credsJSON is empty.
func writeGCPCredsTempFile(credsJSON string) (string, error) {
	if credsJSON == "" {
		return "", nil
	}
	f, err := os.CreateTemp("", "olake-gcp-creds-*.json")
	if err != nil {
		return "", fmt.Errorf("failed to create temp file for gcp_service_account_json: %w", err)
	}
	if _, err := f.WriteString(credsJSON); err != nil {
		f.Close()
		os.Remove(f.Name())
		return "", fmt.Errorf("failed to write gcp_service_account_json to temp file: %w", err)
	}
	f.Close()
	return f.Name(), nil
}

// javaCommand is the JVM's command line, with the heap capped at javaMaxRAMPercentage and a
// debugger port when OLAKE_DEBUG_MODE is set.
func javaCommand(jarPath string, configJSON []byte) *exec.Cmd {
	args := []string{
		"-XX:+UseG1GC",
		"-XX:MaxRAMPercentage=" + javaMaxRAMPercentage,
		"-XX:+ExitOnOutOfMemoryError",
	}
	if os.Getenv("OLAKE_DEBUG_MODE") != "" {
		args = append(args, "-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5005")
	}
	args = append(args, "-jar", jarPath, string(configJSON))
	return exec.Command("java", args...)
}

// cgroupMemoryFile has the container's memory limit in bytes, or "max" (cgroup v2).
var cgroupMemoryFile = "/sys/fs/cgroup/memory.max"

// limitGoMemory sets the Go runtime's soft memory limit to goMemoryPercent of the container's, because
// Go does not know the container's limit. It does nothing without a container limit, or when the user
// set GOMEMLIMIT.
func limitGoMemory() {
	raw, _ := os.ReadFile(cgroupMemoryFile)
	limit, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	debug.SetMemoryLimit(limit / 100 * goMemoryPercent)
	logger.Infof("Go's soft memory limit is %d%% of the container's %d MiB", goMemoryPercent, limit>>20)
}

// startServer launches the JVM and returns the running instance. Invoked once from
// newDestination before any sync/check/clear work begins.
func startServer(config *Config) (*serverInstance, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("failed to validate config: %w", err)
	}

	limitGoMemory()

	port := defaultServerPort

	// Forcefully kill any existing process on this port before starting
	reclaimPort(port)

	// GoogleAuthManager only reads credentials from a file path (gcp.auth.credentials-path);
	// materialize inline JSON content to a temp file so the property has something to point at.
	gcpCredsTemp, err := writeGCPCredsTempFile(config.GCPServiceAccountJSON)
	if err != nil {
		return nil, err
	}

	// The writer records why it failed to start here: no gRPC call exists yet to carry it.
	failureReport := startupReportPath()
	defer os.Remove(failureReport)

	// The Arrow ingest service is always on: every file is written in Go.
	configJSON, err := getServerConfigJSON(config, port, true, gcpCredsTemp, failureReport)
	if err != nil {
		if gcpCredsTemp != "" {
			os.Remove(gcpCredsTemp)
		}
		return nil, fmt.Errorf("failed to create server config: %w", err)
	}

	serverCmd := javaCommand(config.JarPath, configJSON)
	serverCmd.Env = os.Environ()
	appendEnv := func(key, value string) {
		if value == "" {
			return
		}
		prefix := key + "="
		for i := range serverCmd.Env {
			if strings.HasPrefix(serverCmd.Env[i], prefix) {
				serverCmd.Env[i] = prefix + value
				return
			}
		}
		serverCmd.Env = append(serverCmd.Env, prefix+value)
	}
	appendEnv("AWS_ACCESS_KEY_ID", config.AccessKey)
	appendEnv("AWS_SECRET_ACCESS_KEY", config.SecretKey)
	appendEnv("AWS_REGION", config.Region)
	appendEnv("AWS_SESSION_TOKEN", config.SessionToken)
	appendEnv("AWS_PROFILE", config.ProfileName)
	// GCSFileIO auths separately from GoogleAuthManager; only via ADC env var. No-op if empty.
	appendEnv("GOOGLE_APPLICATION_CREDENTIALS", gcpCredsTemp)

	if err := logger.SetupAndStartProcess(fmt.Sprintf("Iceberg[%d]", port), serverCmd); err != nil {
		if gcpCredsTemp != "" {
			os.Remove(gcpCredsTemp)
		}
		return nil, withStartupReport(fmt.Errorf("%w: %w", errJVMStart, err), failureReport)
	}

	// Without WaitForReady: when Java dies, a call fails at once instead of waiting an hour for it.
	conn, err := grpc.NewClient(fmt.Sprintf("%s:%s", config.ServerHost, strconv.Itoa(port)),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		if serverCmd.Process != nil {
			_ = serverCmd.Process.Kill()
		}
		if gcpCredsTemp != "" {
			os.Remove(gcpCredsTemp)
		}
		return nil, fmt.Errorf("failed to create new grpc client: %w", err)
	}

	logger.Infof("Started shared Iceberg JVM on port %d", port)
	return &serverInstance{
		port: port,
		cmd:  serverCmd,
		conn: conn,
		clients: grpcClients{
			RecordIngestServiceClient: proto.NewRecordIngestServiceClient(conn),
			ArrowIngestServiceClient:  proto.NewArrowIngestServiceClient(conn),
			TableIndexServiceClient:   proto.NewTableIndexServiceClient(conn),
		},
		gcpCredentialsTemp: gcpCredsTemp,
	}, nil
}

// Shutdown kills the JVM and releases its port. Safe to call more than once and from defer.
// Signal-driven teardown flows through here too: the root context cancels on signal, the command
// returns, and its deferred Close runs this.
func (s *serverInstance) Shutdown(ctx context.Context) {
	if s == nil {
		return
	}
	s.shutdown.Do(func() { s.stop(ctx) })
}

func (s *serverInstance) stop(ctx context.Context) {
	logger.Infof("Shutting down shared Iceberg JVM on port %d", s.port)
	if s.conn != nil {
		_ = s.conn.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		// Ask politely first; the JVM's own shutdown hook releases the gRPC port
		// in an orderly way. Hard-kill only if it doesn't exit in a few seconds.
		_ = s.cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{}, 1)
		go func() {
			_, _ = s.cmd.Process.Wait()
			done <- struct{}{}
		}()
		select {
		case <-done:
		case <-ctx.Done():
			logger.Warnf("Context canceled, killing Iceberg JVM")
			_ = s.cmd.Process.Kill()
		case <-time.After(10 * time.Second):
			logger.Warnf("Iceberg JVM did not exit within 10s after SIGTERM, killing")
			_ = s.cmd.Process.Kill()
		}
	}
	if s.gcpCredentialsTemp != "" {
		os.Remove(s.gcpCredentialsTemp)
	}
}

// reclaimPort frees the given port by killing whatever process is currently
// bound to it.
func reclaimPort(port int) {
	pid := findProcessUsingPort(port)
	if pid == "" {
		return
	}
	if err := exec.Command("kill", "-9", pid).Run(); err != nil {
		logger.Warnf("Iceberg JVM: failed to kill process %s using port %d: %s", pid, port, err)
		return
	}
	logger.Infof("Iceberg JVM: killed process %s that was using port %d", pid, port)
	// Give the OS a moment to release the socket before we bind to it.
	time.Sleep(2 * time.Second)
}

// findProcessUsingPort finds the PID of a process using the specified port
// Tries ss first (preferred for Alpine), falls back to lsof
func findProcessUsingPort(port int) string {
	// Prefer ss if available. If ss exists, do NOT fall back to lsof.
	if _, lookErr := exec.LookPath("ss"); lookErr == nil {
		// Use a valid filter expression: sport = :<port>
		cmd := exec.Command("ss", "-H", "-ltnp", fmt.Sprintf("sport = :%d", port))
		output, err := cmd.Output()
		if err == nil {
			// Parse ss output to extract PID
			lines := strings.Split(strings.TrimSpace(string(output)), "\n")
			for _, line := range lines {
				// ss output format: State Recv-Q Send-Q Local Address:Port Peer Address:Port Process
				// Look for the process part at the end (e.g., "users:((\"java\",pid=123,fd=123))")
				if strings.Contains(line, "users:") {
					// Extract PID from the process info
					parts := strings.Split(line, "pid=")
					if len(parts) > 1 {
						pidPart := strings.Split(parts[1], ",")[0]
						if pid := strings.TrimSpace(pidPart); pid != "" {
							logger.Infof("Iceberg JVM: found process %s using port %d via ss", pid, port)
							return pid
						}
					}
				}
			}
			// No users: match found; return empty without falling back
			return ""
		}
		// ss failed to run (syntax/permissions/etc.). Log and return empty.
		logger.Warnf("Iceberg JVM: failed to find process using port %d via ss: %s", port, err)
		return ""
	}

	// ss not available: fall back to lsof if present
	if _, lookErr := exec.LookPath("lsof"); lookErr == nil {
		cmd := exec.Command("lsof", "-nP", fmt.Sprintf("-iTCP:%d", port), "-sTCP:LISTEN", "-t")
		output, err := cmd.Output()
		if err == nil {
			pid := strings.TrimSpace(string(output))
			if pid != "" {
				logger.Infof("Iceberg JVM: found process %s using port %d via lsof", pid, port)
				return pid
			}
		}
	}

	return ""
}

// javaSession names one Java session. Java keeps sessions in one map keyed by this ID and keeps
// in each the table, its delete mode and identifier field; GET_OR_CREATE_TABLE opens one (and
// replaces any with the same ID), and every later call names only the ID.
type javaSession struct{ id string }

// tableRequest is what GET_OR_CREATE_TABLE tells Java about a table: the table to create when it
// is missing (starting columns, partition fields, identifier field) and what the session keeps.
// Built once per Table.
type tableRequest struct {
	namespace         string
	name              string
	schema            []*proto.IcebergPayload_SchemaField
	partition         []*proto.IcebergPayload_PartitionField
	deleteMode        proto.IcebergPayload_DeleteMode
	declareIdentifier bool // _olake_id is declared the identifier field unless no_identifier_fields
}

// tableMeta is Java's answer to GET_OR_CREATE_TABLE.
type tableMeta struct {
	state              *types.MetadataState    // olake_2pc; empty, never nil, when the table has none
	snapshotID         int64                   // the table's current snapshot; 0 when it has none
	hasEqualityDeletes bool                    // asked only in position and deletion-vector modes
	schema             *proto.IcebergSchema    // columns with field IDs
	description        *proto.TableDescription // format version, spec, properties
}

// commitRequest is one REGISTER_AND_COMMIT of a unit.
type commitRequest struct {
	files []filewriter.FileInfo
	state *types.MetadataState // nil: no payload, as a backfill chunk commits
	base  *int64               // the row index's checkpoint in index modes; nil otherwise
}

// requestContext applies the limit for one Java call (constants.GRPCRequestTimeout).
func requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, constants.GRPCRequestTimeout)
}

// OpenSession opens the session id on table with GET_OR_CREATE_TABLE: Java loads the table, or
// creates it from the request, applies the format-version rules and answers with olake_2pc, the
// current snapshot, the schema and what files written for it must follow. A session left behind
// by a failed call is closed.
func (s *serverInstance) OpenSession(ctx context.Context, id string, table tableRequest, upsert bool,
) (javaSession, *tableMeta, error) {
	session := javaSession{id: id}
	identifierField := constants.OlakeID // sent even where the catalog forbids declaring it
	request := &proto.IcebergPayload{
		Type: proto.IcebergPayload_GET_OR_CREATE_TABLE,
		Metadata: &proto.IcebergPayload_Metadata{
			Schema:          table.schema,
			DestTableName:   table.name,
			ThreadId:        id,
			IdentifierField: &identifierField,
			// Unity Catalog rejects identifier columns; only equality deletes need them declared.
			DeclareIdentifierFields: table.declareIdentifier,
			Namespace:               table.namespace,
			Upsert:                  upsert,
			DeleteMode:              table.deleteMode,
			PartitionFields:         table.partition,
			DescribeTable:           true,
		},
	}
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	resp, err := s.clients.SendRecords(callCtx, request)
	if err != nil {
		s.closeQuietly(ctx, session)
		return javaSession{}, nil, fmt.Errorf("failed to load or create table %s.%s: %w",
			table.namespace, table.name, err)
	}
	meta := &tableMeta{
		state:              &types.MetadataState{},
		snapshotID:         resp.GetSnapshotId(),
		hasEqualityDeletes: resp.GetHasEqualityDeletes(),
		schema:             resp.GetTableSchema(),
		description:        resp.GetTableDescription(),
	}
	if raw := resp.GetOlake_2PcState(); raw != "" {
		if err := json.Unmarshal([]byte(raw), meta.state); err != nil {
			s.closeQuietly(ctx, session)
			return javaSession{}, nil, fmt.Errorf("failed to unmarshal 2pc metadata state of table %s.%s: %w",
				table.namespace, table.name, err)
		}
	}
	if meta.schema == nil || meta.description == nil {
		s.closeQuietly(ctx, session)
		return javaSession{}, nil, fmt.Errorf("the Iceberg writer did not describe table %s.%s: "+
			"the jar is older than this release", table.namespace, table.name)
	}
	return session, meta, nil
}

// CloseSession ends a session (CLOSE_SESSION) under its own 10-second limit, regardless of ctx's
// cancel, so it also runs after a stop.
func (s *serverInstance) CloseSession(ctx context.Context, session javaSession) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeSessionTimeout)
	defer cancel()
	_, err := s.clients.SendRecords(ctx, &proto.IcebergPayload{
		Type:     proto.IcebergPayload_CLOSE_SESSION,
		Metadata: &proto.IcebergPayload_Metadata{ThreadId: session.id},
	})
	if err != nil {
		return fmt.Errorf("failed to close Java session %s: %w", session.id, err)
	}
	return nil
}

// closeQuietly closes a session whose error the caller can't act on: it is logged.
func (s *serverInstance) closeQuietly(ctx context.Context, session javaSession) {
	if err := s.CloseSession(ctx, session); err != nil {
		logger.Warnf("Thread[%s]: %s", session.id, err)
	}
}

// EvolveSchema adds and widens columns on the session's table: EVOLVE_SCHEMA with schema_only,
// the new or wider columns only (sending the table's key would make Java reset its identifier
// fields). Java retries a lost commit up to 5 times and answers with the table's schema.
func (s *serverInstance) EvolveSchema(ctx context.Context, session javaSession, fields []arrow.Field,
) (*proto.IcebergSchema, error) {
	columns := make([]*proto.IcebergPayload_SchemaField, 0, len(fields))
	for _, f := range fields {
		iceType, err := icebergTypeOf(f.Type)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", f.Name, err)
		}
		columns = append(columns, &proto.IcebergPayload_SchemaField{Key: f.Name, IceType: iceType})
	}
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	resp, err := s.clients.SendRecords(callCtx, &proto.IcebergPayload{
		Type:     proto.IcebergPayload_EVOLVE_SCHEMA,
		Metadata: &proto.IcebergPayload_Metadata{ThreadId: session.id, Schema: columns, SchemaOnly: true},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to evolve the table schema: %w", err)
	}
	if resp.GetTableSchema() == nil {
		return nil, errors.New("the Iceberg writer answered a schema change without the table schema")
	}
	return resp.GetTableSchema(), nil
}

// NewFilePath asks Java to name a new file of the session's table (FILEPATH).
func (s *serverInstance) NewFilePath(ctx context.Context, session javaSession) (string, error) {
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	resp, err := s.clients.IcebergAPI(callCtx, &proto.ArrowPayload{
		Type:     proto.ArrowPayload_FILEPATH,
		Metadata: &proto.ArrowPayload_Metadata{ThreadId: session.id},
	})
	if err != nil {
		return "", fmt.Errorf("failed to allocate a file path: %w", err)
	}
	if resp.GetResult() == "" {
		return "", errors.New("the Iceberg writer allocated an empty file path")
	}
	return resp.GetResult(), nil
}

// UploadPart sends the next part of a file Go writes to the path FILEPATH named for it
// (UPLOAD_FILE). Java appends it. The part that carries the file's size is the last one: Java
// checks the size and stores the file in the table's FileIO.
func (s *serverInstance) UploadPart(ctx context.Context, session javaSession,
	part *proto.ArrowPayload_FileUploadRequest) error {
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	_, err := s.clients.IcebergAPI(callCtx, &proto.ArrowPayload{
		Type:     proto.ArrowPayload_UPLOAD_FILE,
		Metadata: &proto.ArrowPayload_Metadata{ThreadId: session.id, FileUpload: part},
	})
	return err
}

// SendDeletionVectors hands Java a batch of deletion-vector positions (DELETION_VECTORS). Java
// folds them into the vectors it publishes in the unit's commit.
func (s *serverInstance) SendDeletionVectors(ctx context.Context, session javaSession,
	entries []*proto.ArrowPayload_DeletionVectorBatch_Entry) error {
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	_, err := s.clients.IcebergAPI(callCtx, &proto.ArrowPayload{
		Type: proto.ArrowPayload_DELETION_VECTORS,
		Metadata: &proto.ArrowPayload_Metadata{
			ThreadId:        session.id,
			DeletionVectors: &proto.ArrowPayload_DeletionVectorBatch{Entries: entries},
		},
	})
	if err != nil {
		return fmt.Errorf("failed to send deletion vector rows: %w", err)
	}
	return nil
}

// RegisterAndCommit commits a unit's files and state in one snapshot (REGISTER_AND_COMMIT). It
// returns the new snapshot, or 0 when nothing was committed or the snapshot's parent is not
// req.base.
func (s *serverInstance) RegisterAndCommit(ctx context.Context, session javaSession, req commitRequest,
) (int64, error) {
	files, err := fileMetadata(req.files)
	if err != nil {
		return 0, err
	}
	meta := &proto.ArrowPayload_Metadata{
		ThreadId:       session.id,
		FileMetadata:   files,
		BaseSnapshotId: req.base,
	}
	if req.state != nil {
		payload, err := json.Marshal(req.state)
		if err != nil {
			return 0, fmt.Errorf("failed to marshal the commit state: %w", err)
		}
		meta.Payload = string(payload)
	}
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	resp, err := s.clients.IcebergAPI(callCtx, &proto.ArrowPayload{Type: proto.ArrowPayload_REGISTER_AND_COMMIT, Metadata: meta})
	if err != nil {
		return 0, fmt.Errorf("failed to commit: %w", err)
	}
	return resp.GetSnapshotId(), nil
}

// fileMetadata describes the unit's files for the commit: Java registers each with the size and the
// metrics it kept from the file's upload.
func fileMetadata(files []filewriter.FileInfo) ([]*proto.ArrowPayload_FileMetadata, error) {
	out := make([]*proto.ArrowPayload_FileMetadata, 0, len(files))
	for _, f := range files {
		values, err := toProtoPartitionValues(f.Partition.Values)
		if err != nil {
			return nil, fmt.Errorf("failed to convert partition values of %s: %w", f.Path, err)
		}
		fileType, err := wireFileType(f.Kind)
		if err != nil {
			return nil, err
		}
		m := &proto.ArrowPayload_FileMetadata{
			FileType:        fileType,
			FilePath:        f.Path,
			RecordCount:     f.Rows,
			PartitionValues: values,
			NanValueCounts:  f.NaNs,
		}
		out = append(out, m)
	}
	return out, nil
}

// wireFileType is a file kind's name in FileMetadata.
func wireFileType(k filewriter.Kind) (string, error) {
	switch k {
	case filewriter.Data:
		return "data", nil
	case filewriter.EqualityDelete:
		return "equalityDelete", nil
	case filewriter.PositionDelete:
		return "positionalDelete", nil
	}
	return "", fmt.Errorf("file kind %s has no Iceberg file type", k)
}

// DropTable drops a table by its "<database>.<table>" identifier (DROP_TABLE). A missing table is
// not an error: Java answers that it does not exist.
func (s *serverInstance) DropTable(ctx context.Context, ident string) error {
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	_, err := s.clients.SendRecords(callCtx, &proto.IcebergPayload{
		Type: proto.IcebergPayload_DROP_TABLE,
		// Namespace is encoded inside DestTableName (db.table) and parsed Java-side.
		Metadata: &proto.IcebergPayload_Metadata{DestTableName: ident, ThreadId: dropSessionID},
	})
	if err != nil {
		return fmt.Errorf("failed to drop table %s: %w", ident, err)
	}
	return nil
}

// MigrateEqualityDeletes rewrites the table's equality deletes as deletes of mode, in one commit.
func (s *serverInstance) MigrateEqualityDeletes(ctx context.Context, session javaSession,
	mode proto.IcebergPayload_DeleteMode) (*proto.MigrateEqualityDeletesResponse, error) {
	callCtx, cancel := requestContext(ctx)
	defer cancel()
	resp, err := s.clients.MigrateEqualityDeletes(callCtx, &proto.MigrateEqualityDeletesRequest{
		ThreadId: session.id, TargetMode: mode,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to migrate equality deletes: %w", err)
	}
	return resp, nil
}

// protoDeleteMode maps the config-facing delete mode onto the wire enum. An unknown mode reaches
// the server as UNSPECIFIED, which it rejects; Check refuses it first.
func protoDeleteMode(mode types.UpdateType) proto.IcebergPayload_DeleteMode {
	switch mode {
	case types.UpdateTypeEquality:
		return proto.IcebergPayload_DELETE_MODE_EQUALITY
	case types.UpdateTypePosition:
		return proto.IcebergPayload_DELETE_MODE_POSITION
	case types.UpdateTypeDeletionVector:
		return proto.IcebergPayload_DELETE_MODE_DELETION_VECTOR
	default:
		return proto.IcebergPayload_DELETE_MODE_UNSPECIFIED
	}
}

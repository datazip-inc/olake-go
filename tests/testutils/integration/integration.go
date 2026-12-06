package integration

import (
	"context"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const (
	icebergDestinationFile      = "iceberg_s3_destination.json"
	icebergArrowDestinationFile = "iceberg_s3_destination_arrow.json"
	parquetS3DestinationFile    = "parquet_s3_destination.json"
	parquetAzureDestinationFile = "parquet_azure_destination.json"
)

type TestHandler struct {
	*testutils.TestConfig

	// icebergDestination is the destination config the next iceberg sync runs against, which is how
	// IcebergWriter selects between the legacy and the arrow writer.
	icebergDestination string
	// Tables are the tables the suite drives, keyed by table key, named after the driver for
	// a single-table suite. They run in key order. Build the handler with NewHandler.
	Tables                  map[string]*TableSpec
	DefaultCDCColumnsSchema map[string]string
	TypeMapping             map[string]string
	ParquetTypeMapping      map[string]string
	DedupKeys               []string
	UpsertAddOp             string
	UpsertUpdateOp          string
	SkipTombstone           bool
	MultiTableSource        *MultiTableSource // the driver's source access for TestMultiTableCDC; nil for drivers that do not run it
}

// TableSpec is one table of a suite: the data a verify expects of it. A single-table suite has one
// entry, keyed by its driver's name.
type TableSpec struct {
	// Key is the table's part of its name (see TestConfig.TableName): lowercase letters,
	// digits and underscores. NewHandler fills it from the key of the Tables map; do not set it.
	Key string
	// ExpectedData, ExpectedUpdatedData and ExpectedCDCUpdatedData are the rows a verify expects, as ExpectedRows: a
	// table whose seeded rows are all the same sets Row(expected); a table whose rows differ sets one entry per
	// value of RowKey, a unique column of the source rows that is already in the table (a row number, an id), and
	// may add a DefaultRowKey entry for the rows it does not name. Row 1 is then checked against entry 1. Pick a
	// RowKey column the update does not rewrite.
	// ExpectedCDCUpdatedData is the expected rows after the CDC update when CDC leaves columns out; nil means use
	// ExpectedUpdatedData.
	ExpectedData                     ExpectedRows
	ExpectedUpdatedData              ExpectedRows
	ExpectedCDCUpdatedData           ExpectedRows
	RowKey                           string
	DestinationDataTypeSchema        map[string]string
	UpdatedDestinationDataTypeSchema map[string]string
	// Operations replaces, for this table only, the source operations a scenario runs. The key is the
	// operation the scenario would run ("add", "insert", "update", "delete", "evolve-schema", ...); the
	// value is the operations to run instead, in order, as the driver's ExecuteQuery names them. An empty
	// list runs none. A table with no entry runs the scenario's operation. When a replacement changes
	// what the table holds, set that table's Expected* rows to match.
	Operations map[string][]string
	// Settings is this table's partition regex, filter and excluded column. Nil inherits the
	// TestConfig's; non-nil replaces all three, so an empty field means "none" for this table.
	Settings *TableSettings
	// ExpectedRowCount is, per source operation, how many rows a verify finds in the destination with the
	// operation's _op_type: "" is the full refresh, then "insert", "update" and "delete". Zero is valid, and means the
	// table or its rows are absent (a filter that drops every row of that sync). An operation without an entry is not
	// counted.
	ExpectedRowCount map[string]int
	// partition is the partition case a table built by PartitionTables with Rows seeds.
	partition *PartitionCase
}

// TableSettings are the per-table stream settings: what the catalog selects the table with and what
// the verify expects of it.
type TableSettings struct {
	// IcebergPartitionRegex and ParquetPartitionRegex are the table's partition regex, one per destination: the
	// two writers read different formats (see TestConfig.IcebergPartitionRegex). Empty leaves the table
	// unpartitioned on that destination.
	IcebergPartitionRegex string
	ParquetPartitionRegex string
	// IcebergPartitions and ParquetPartitionFolders are how many partitions the table's Iceberg data files, and how
	// many partition folders its Parquet data files, are spread over after each sync of a scenario. The key is
	// which sync of the scenario it is, from 1, and the value the count after that sync:
	//
	//	key   database drivers       Kafka
	//	1     full load              insert
	//	2     insert                 update
	//	3     update
	//	4     delete (CDC only)
	//
	// A sync with no entry is not checked; every verify logs the count it found. The Iceberg count is of the whole
	// table, which keeps the data files of every sync; the Parquet count is of the files the sync wrote, the
	// earlier ones being cleared. The two differ: Iceberg buckets and truncates values and counts months, days and
	// hours from 1970, where Parquet has a folder per value and per month of the year, day of the month and hour
	// of the day.
	IcebergPartitions       map[int]int
	ParquetPartitionFolders map[int]int
	FilterConfig            string
	ColumnToExclude         string
}

// settings is the effective settings of spec's table.
func (th *TestHandler) settings(spec TableSpec) TableSettings {
	if spec.Settings != nil {
		return *spec.Settings
	}
	return TableSettings{
		IcebergPartitionRegex: th.TestConfig.IcebergPartitionRegex,
		ParquetPartitionRegex: th.TestConfig.ParquetPartitionRegex,
		FilterConfig:          th.TestConfig.FilterConfig,
		ColumnToExclude:       th.TestConfig.ColumnToExclude,
	}
}

// partitionRegex is the partition regex of spec's table for a destination type, the same choice
// destinationFile makes for the destination config: ParquetPartitionRegex for "parquet",
// IcebergPartitionRegex for "iceberg". It is what the catalog is written with (see selectTables) and
// what the verify checks the destination against.
func (th *TestHandler) partitionRegex(destinationType string, spec TableSpec) string {
	settings := th.settings(spec)
	return testutils.Ternary(destinationType == "parquet", settings.ParquetPartitionRegex, settings.IcebergPartitionRegex).(string)
}

// sourceOperations is what to run on this table's source for the scenario's operation.
func (spec TableSpec) sourceOperations(operation string) []string {
	if replacement, ok := spec.Operations[operation]; ok {
		return replacement
	}
	return []string{operation}
}

// runSourceOperation runs the scenario's operation on spec's source table, or the operations the
// spec replaces it with.
func (th *TestHandler) runSourceOperation(ctx context.Context, t *testing.T, spec TableSpec, operation string) {
	t.Helper()
	for _, op := range spec.sourceOperations(operation) {
		if op != "" {
			th.TestConfig.ExecuteQuery(ctx, t, th.TestConfig, spec.Key, op)
		}
	}
}

// ExpectedData is every table's ExpectedData.
func (th *TestHandler) ExpectedData() map[string]ExpectedRows {
	return th.rows(func(spec TableSpec) ExpectedRows { return spec.ExpectedData })
}

// ExpectedUpdatedData is every table's ExpectedUpdatedData.
func (th *TestHandler) ExpectedUpdatedData() map[string]ExpectedRows {
	return th.rows(func(spec TableSpec) ExpectedRows { return spec.ExpectedUpdatedData })
}

// ExpectedCDCUpdatedData is every table's ExpectedCDCUpdatedData, else its ExpectedUpdatedData.
func (th *TestHandler) ExpectedCDCUpdatedData() map[string]ExpectedRows {
	return th.rows(func(spec TableSpec) ExpectedRows {
		return testutils.Ternary(spec.ExpectedCDCUpdatedData != nil, spec.ExpectedCDCUpdatedData, spec.ExpectedUpdatedData).(ExpectedRows)
	})
}

// rows picks one expected row per table, keyed by TableSpec.Key. A table without an entry expects
// no row, which verify accepts as zero rows (a delete).
func (th *TestHandler) rows(pick func(TableSpec) ExpectedRows) map[string]ExpectedRows {
	rows := map[string]ExpectedRows{}
	for _, spec := range th.tables() {
		rows[spec.Key] = pick(spec)
	}
	return rows
}

var tableKeyPattern = regexp.MustCompile(`^[a-z0-9_]*$`)

// NewHandler builds a driver's handler from its config and the tables it drives, keyed by table
// key, and fails the test when the tables are unusable: none, a key spelled outside [a-z0-9_], a
// table without expected data, or a keyed table the rendered catalog has no stream for.
func NewHandler(t *testing.T, cfg *testutils.TestConfig, tables map[string]*TableSpec) *TestHandler {
	t.Helper()
	// The handler keeps its own copy: suites assign into cfg.Tables[key] after construction.
	own := make(map[string]*TableSpec, len(tables))
	for key, spec := range tables {
		if spec != nil {
			copied := *spec
			own[key] = &copied
		} else {
			own[key] = nil
		}
	}
	th := &TestHandler{TestConfig: cfg, Tables: own}
	if err := th.validateTables(); err != nil {
		t.Fatalf("invalid tables for the %s suite: %s", cfg.Driver, err)
	}
	return th
}

func (th *TestHandler) validateTables() error {
	if len(th.Tables) == 0 {
		return fmt.Errorf("a handler needs at least one table")
	}
	base := th.Tables[th.Driver]
	for _, key := range slices.Sorted(maps.Keys(th.Tables)) {
		spec := th.Tables[key]
		if !tableKeyPattern.MatchString(key) {
			return fmt.Errorf("table key %q must hold only lowercase letters, digits and underscores", key)
		}
		// A table inherits unset expected rows from the first table, so only the first one must set them.
		inherits := key != th.Driver && base != nil && base.ExpectedData != nil
		if spec == nil || (spec.ExpectedData == nil && !inherits) {
			return fmt.Errorf("table %q has no ExpectedData", key)
		}
		keyed := len(spec.ExpectedData.keyNames()) > 0 || len(spec.ExpectedUpdatedData.keyNames()) > 0 || len(spec.ExpectedCDCUpdatedData.keyNames()) > 0
		if keyed && spec.RowKey == "" && (key == th.Driver || base == nil || base.RowKey == "") {
			return fmt.Errorf("table %q has keyed expected rows but no RowKey", key)
		}
	}
	// The driver's table is the first table: its stream is in the committed templates, and every
	// other table is a clone of it (see RenderCatalog), so the source tables must share its schema.
	if _, ok := th.Tables[th.Driver]; !ok {
		return fmt.Errorf("the first table must be keyed by the driver name %q", th.Driver)
	}
	doc, err := th.Catalog().Read()
	if err != nil {
		return fmt.Errorf("failed to read the catalog %s: %w", th.Catalog(), err)
	}
	name := testutils.NormalizeStreamName(th.Driver, th.TestConfig.TableName(th.Driver))
	if testutils.AvailableStreamEntry(doc, th.Namespace, name) == nil {
		return fmt.Errorf("the first table needs a stream named %q in namespace %q of %s", name, th.Namespace, th.Catalog())
	}
	return nil
}

// firstTable is the spec of the first table, the one keyed by the driver name. Suites that seed and
// verify a single table select only it.
func (th *TestHandler) firstTable() TableSpec {
	for _, spec := range th.tables() {
		if spec.Key == th.Driver {
			return spec
		}
	}
	panic("integration.TestHandler has no table keyed by the driver name " + th.Driver)
}

// tables returns the handler's tables in key order, so the order is stable
// and every run drives them in the same order. A handler must have at least one: a bare
// TestHandler literal with no Tables is a mistake, so it fails loudly here instead of quietly
// driving an empty table. Build handlers with NewHandler.
func (th *TestHandler) tables() []TableSpec {
	if len(th.Tables) == 0 {
		panic("integration.TestHandler has no Tables: build it with integration.NewHandler(t, cfg, map[string]*TableSpec{...}), or list its Tables")
	}
	specs := make([]TableSpec, 0, len(th.Tables))
	base := th.Tables[th.Driver]
	for _, key := range slices.Sorted(maps.Keys(th.Tables)) {
		entry := th.Tables[key]
		if entry == nil {
			panic(fmt.Sprintf("integration.TestHandler has a nil table %q: build it with integration.NewHandler(t, cfg, map[string]*TableSpec{...}), which rejects nil entries", key))
		}
		spec := *entry
		spec.Key = key
		if base != nil && key != th.Driver {
			spec.inheritFrom(base)
		}
		specs = append(specs, spec)
	}
	return specs
}

// inheritFrom fills the expected rows and datatype schemas the spec leaves unset from the first table's, so
// a table that differs only in its settings follows whatever a suite sets on the first table.
func (spec *TableSpec) inheritFrom(base *TableSpec) {
	if spec.ExpectedData == nil {
		spec.ExpectedData = base.ExpectedData
	}
	if spec.RowKey == "" {
		spec.RowKey = base.RowKey
	}
	if spec.ExpectedUpdatedData == nil {
		spec.ExpectedUpdatedData = base.ExpectedUpdatedData
	}
	if spec.ExpectedCDCUpdatedData == nil {
		spec.ExpectedCDCUpdatedData = base.ExpectedCDCUpdatedData
	}
	if spec.DestinationDataTypeSchema == nil {
		spec.DestinationDataTypeSchema = base.DestinationDataTypeSchema
	}
	if spec.UpdatedDestinationDataTypeSchema == nil {
		spec.UpdatedDestinationDataTypeSchema = base.UpdatedDestinationDataTypeSchema
	}
}

// dropIcebergTables drops the Iceberg table of every table the handler drives.
func (th *TestHandler) dropIcebergTables(t *testing.T) {
	t.Helper()
	for _, spec := range th.tables() {
		testutils.DropIcebergTable(t, th.TestConfig.TableName(spec.Key), th.TestConfig.DestinationDB)
	}
}

// RenderCatalog renders the catalog templates, which hold the first table's stream (keyed by the
// driver name), then adds a clone of that stream for every other table. Source tables share one
// schema, so adding a table needs no template change.
func (th *TestHandler) RenderCatalog(prefix string) (testutils.CatalogFiles, error) {
	catalog, err := th.TestConfig.RenderCatalog(prefix)
	if err != nil {
		return catalog, err
	}
	// CloneStream keeps the letter case of each name field it renames (Oracle and DB2 spell the stream
	// name in upper case and the destination table in lower case), so it gets the plain table names.
	base := th.TestConfig.TableName(th.Driver)
	return catalog, catalog.Edit(func(doc map[string]interface{}) error {
		for _, spec := range th.tables() {
			name := th.TestConfig.TableName(spec.Key)
			if spec.Key == th.Driver || testutils.AvailableStreamEntry(doc, th.Namespace, testutils.NormalizeStreamName(th.Driver, name)) != nil {
				continue
			}
			if err := testutils.CloneStream(doc, th.Namespace, base, name); err != nil {
				return err
			}
		}
		return nil
	})
}

// resetTable drops, creates and seeds every table, then resets the catalog and drops the tables' Iceberg tables so the
// scenario starts fresh. destinationType is the destination the scenario syncs to, "iceberg" or "parquet": the
// catalog is written with the partition regex of that destination.
func (th *TestHandler) resetTable(ctx context.Context, t *testing.T, destinationType string) {
	testutils.BatchSourceOperations(ctx, t, func(ctx context.Context) {
		for _, spec := range th.tables() {
			th.TestConfig.ExecuteQuery(ctx, t, th.TestConfig, spec.Key, "drop")
			th.TestConfig.ExecuteQuery(ctx, t, th.TestConfig, spec.Key, "create")
			th.runSourceOperation(ctx, t, spec, testutils.Ternary(len(th.DedupKeys) > 0, testutils.Ternary(th.UpsertAddOp != "", th.UpsertAddOp, "upsert_add"), "add").(string))
		}
	})
	th.resetCatalog(t, destinationType)
	// a run that failed part way never reached its closing drop, and the next run would append to that table: with
	// the old partition spec, and the old data files in the new table's scans
	th.dropIcebergTables(t)
}

// resetCatalog renders the catalog from its templates with the suite's settings and empties the table
// index, so a scenario never inherits another scenario's catalog edits or index entries. Only the
// handler's tables stay selected: that is how a suite that drives one table of a larger template
// leaves the others out.
func (th *TestHandler) resetCatalog(t *testing.T, destinationType string) {
	t.Helper()
	_, err := th.RenderCatalog("")
	require.NoError(t, err, "failed to render the catalog")
	require.NoError(t, th.IsolateDestinationDB(), "failed to isolate the destination database in the catalog")
	for _, spec := range th.tables() {
		name := th.TestConfig.TableName(spec.Key)
		if th.TestConfig.PrimaryKey != "" {
			require.NoError(t, updateStreamPrimaryKey(th.TestConfig, th.Namespace, name, th.TestConfig.PrimaryKey), "failed to key the stream on %s in the catalog", th.TestConfig.PrimaryKey)
		}
		if len(th.DedupKeys) > 0 {
			require.NoError(t, setStreamUpsert(th.TestConfig, th.Namespace, name, th.DedupKeys), "failed to set stream upsert")
		}
	}
	require.NoError(t, th.selectTables(destinationType, th.tables()...), "failed to enable normalization and partition regex in the catalog")
	require.NoError(t, os.RemoveAll(th.tableIndexHostDir()), "failed to clear table index")
}

// scenarioState tracks one scenario's tables across its cases. One sync covers every table, so a
// failed sync ends the scenario, but a table whose verify failed only drops out of the later
// cases: the others still hold state that sync wrote.
type scenarioState struct {
	th *TestHandler
	// destination is the destination type the scenario syncs to, "iceberg" or "parquet". The scenario names it
	// once, when it starts (see newScenario); its table reset, its syncs and its verifies all follow it.
	destination string
	syncFailed  bool
	failed      map[string]bool // table keys whose verify failed
	// syncs is how many syncs the scenario has run, which is the number of the latest one: a table's partition
	// counts are keyed by it (see TableSettings.IcebergPartitions)
	syncs int
}

// newScenario is the state of a scenario that syncs to destinationType, "iceberg" or "parquet".
func (th *TestHandler) newScenario(destinationType string) *scenarioState {
	return &scenarioState{th: th, destination: destinationType, failed: map[string]bool{}}
}

// active are the tables still being driven.
func (s *scenarioState) active() []TableSpec {
	var specs []TableSpec
	for _, spec := range s.th.tables() {
		if !s.failed[spec.Key] {
			specs = append(specs, spec)
		}
	}
	return specs
}

// runCase runs one case as a subtest and reports whether the scenario must stop: the sync failed,
// no table is left, or the case failed for a reason other than a table's verify (a later case
// would build on state the failed one never wrote).
func (s *scenarioState) runCase(t *testing.T, name string, fn func(t *testing.T)) (stop bool) {
	before := len(s.failed)
	if t.Run(name, fn) {
		return false
	}
	if s.syncFailed || len(s.active()) == 0 || len(s.failed) == before {
		t.Logf("stopping this scenario after %q failed; the remaining cases depend on the state it did not write", name)
		return true
	}
	t.Logf("%q failed for some tables; the other tables continue", name)
	return false
}

// runSyncAndVerifyTables runs one sync for every active table, then verifies each against its own
// expected row of the given kind. A failed sync is returned; a failed verify is recorded on the
// scenario and leaves the other tables to be verified.
func (th *TestHandler) runSyncAndVerifyTables(
	ctx context.Context,
	t *testing.T,
	scenario *scenarioState,
	useState bool,
	operation string,
	opSymbol string,
	expected map[string]ExpectedRows,
	isCDC bool,
) error {
	destinationType := scenario.destination
	active := scenario.active()
	if useState && operation != "" {
		// one settle for the whole scenario step, not one per table
		testutils.BatchSourceOperations(ctx, t, func(ctx context.Context) {
			for _, spec := range active {
				th.runSourceOperation(ctx, t, spec, operation)
			}
		})
	}
	scenario.syncs++
	if err := testutils.RunSync(ctx, t, th.TestConfig, th.destinationFile(destinationType), useState); err != nil {
		scenario.syncFailed = true
		return err
	}
	t.Logf("Sync successful for %s driver", th.TestConfig.Driver)

	single := len(th.tables()) == 1
	for _, spec := range active {
		verify := func(t *testing.T) {
			th.verifyTable(t, spec, th.TestConfig.TableName(spec.Key), destinationType, operation, opSymbol, expected[spec.Key], isCDC, scenario.syncs)
		}
		if single {
			// Inline, so the subtest names of a single-table suite stay as they were. A failed
			// verify ends this goroutine before the mark below is cleared.
			scenario.failed[spec.Key] = true
			verify(t)
			delete(scenario.failed, spec.Key)
			continue
		}
		if !t.Run(testutils.Combine("table", spec.Key), verify) {
			scenario.failed[spec.Key] = true
		}
	}
	return nil
}

// runSyncAndVerify runs one sync and verifies spec's table against an explicit expected row. It is
// the single-table form the suites that drive a single table use.
func (th *TestHandler) runSyncAndVerify(
	ctx context.Context,
	t *testing.T,
	spec TableSpec,
	useState bool,
	destinationType string,
	operation string,
	opSymbol string,
	schema ExpectedRows,
	isCDC bool,
) error {
	// Execute operation before sync if needed
	if useState && operation != "" {
		th.runSourceOperation(ctx, t, spec, operation)
	}

	// Run sync against the driver image
	if err := testutils.RunSync(ctx, t, th.TestConfig, th.destinationFile(destinationType), useState); err != nil {
		return err
	}

	t.Logf("Sync successful for %s driver", th.TestConfig.Driver)
	// a single sync outside a scenario has no number, so its partition counts are not checked
	th.verifyTable(t, spec, th.TestConfig.TableName(spec.Key), destinationType, operation, opSymbol, schema, isCDC, 0)
	return nil
}

// verifyTable verifies one synced table in the destination against the expected row, with the
// schemas and settings of its spec.
func (th *TestHandler) verifyTable(
	t *testing.T,
	spec TableSpec,
	testTable string,
	destinationType string,
	operation string,
	opSymbol string,
	schema ExpectedRows,
	isCDC bool,
	syncNumber int,
) {
	t.Helper()
	// Use evolved schema only for CDC "update" operation (where schema evolution is expected)
	// Incremental "insert" uses opSymbol "u" but doesn't have schema evolution
	evolvedSchema := operation == "update" || operation == "upsert_update" || operation == "upsert_column_update" || operation == "upsert_update_repartition" || operation == "upsert_update_partition_1"
	datatypeSchema := testutils.Ternary(evolvedSchema, spec.UpdatedDestinationDataTypeSchema, spec.DestinationDataTypeSchema).(map[string]string)

	// Verification reads the destination back through Spark Connect (with retries), a real slice of
	// sync wall-clock; time it as its own phase.
	defer testutils.TrackPhaseTiming(t, th.TestConfig.Driver, destinationType+" verify")()
	settings := th.settings(spec)
	rows := RowExpectation{KeyColumn: spec.RowKey, Expected: schema}
	if count, ok := spec.ExpectedRowCount[operation]; ok {
		rows.Count = &count
	}

	switch destinationType {
	case "iceberg":
		partitions := settings.IcebergPartitions[syncNumber]
		VerifyIcebergSync(t, testTable, th.TestConfig.DestinationDB, datatypeSchema, th.TypeMapping, th.DefaultCDCColumnsSchema, rows, opSymbol, settings.IcebergPartitionRegex, partitions, th.TestConfig.Driver, isCDC, settings.ColumnToExclude)
	case "parquet":
		typeMapping := th.TypeMapping
		if th.ParquetTypeMapping != nil {
			typeMapping = th.ParquetTypeMapping
		}
		partitionFolders := settings.ParquetPartitionFolders[syncNumber]
		VerifyParquetSync(t, testTable, th.TestConfig.DestinationDB, datatypeSchema, typeMapping, th.DefaultCDCColumnsSchema, rows, opSymbol, settings.ParquetPartitionRegex, partitionFolders, th.TestConfig.Driver, isCDC, settings.ColumnToExclude)
	}
}

// destinationFile names the destination config a sync of this kind runs against. The iceberg one
// is whichever writer variant IcebergWriter selected, defaulting to the committed base config.
func (th *TestHandler) destinationFile(destinationType string) string {
	if destinationType == "parquet" {
		return parquetS3DestinationFile
	}
	if th.icebergDestination == "" {
		return icebergDestinationFile
	}
	return th.icebergDestination
}

// IcebergDestinationFile names the iceberg destination config the next sync runs against, for
// suites whose expectations depend on which writer that config selects.
func (th *TestHandler) IcebergDestinationFile() string {
	return th.destinationFile("iceberg")
}

func (th *TestHandler) IcebergWriter(
	ctx context.Context,
	t *testing.T,
	testTable string,
	useArrowWriter bool,
	testFunc func(context.Context, *testing.T, string) error,
) error {
	// Writer variants are separate config files, so no suite ever edits one in place; SyncArgs
	// hands whichever is named here to --destination.
	previous := th.icebergDestination
	th.icebergDestination = testutils.Ternary(useArrowWriter, icebergArrowDestinationFile, icebergDestinationFile).(string)
	defer func() { th.icebergDestination = previous }()

	return testFunc(ctx, t, testTable)
}

type syncTestCase struct {
	name                     string
	operation                string
	useState                 bool
	opSymbol                 string
	expected                 map[string]ExpectedRows             // each table's expected rows, keyed by table key
	preSetup                 []func(*testutils.TestConfig) error // host-side actions executed before the sync
	verifyNoDuplicates       bool                                // if true, assert COUNT(*) == COUNT(DISTINCT _olake_id) after sync
	expectedRowCountByOpType int64                               // when > 0, assert COUNT(DISTINCT _olake_id) == this value (catches over-sync and under-sync)
}

// updateStreamConfig sets sync_mode and cursor_field for the stream identified by namespace+name:
// on its selected_streams entry, which takes priority over streams[], or on streams[] under
// streams v1, whose selected_streams has no such fields.
func updateStreamConfig(config *testutils.TestConfig, namespace, streamName, syncMode, cursorField string) error {
	edit := func(entry map[string]interface{}) {
		entry["sync_mode"] = syncMode
		entry["cursor_field"] = cursorField
	}
	if config.StreamsV1 {
		return editStream(config, namespace, streamName, edit)
	}
	return editSelectedStream(config, namespace, streamName, edit)
}

// updateStreamPrimaryKey sets source_defined_primary_key on the stream identified by
// namespace+name in streams[], for a suite whose table is keyed on a column other than the one
// the committed catalog template declares.
func updateStreamPrimaryKey(config *testutils.TestConfig, namespace, streamName, primaryKey string) error {
	return editStream(config, namespace, streamName, func(stream map[string]interface{}) {
		stream["source_defined_primary_key"] = []interface{}{primaryKey}
	})
}

// editStream applies edit to the stream identified by namespace+name in streams[].
func editStream(config *testutils.TestConfig, namespace, streamName string, edit func(stream map[string]interface{})) error {
	// in case of Oracle, the stream names are in uppercase in the catalog
	streamName = testutils.NormalizeStreamName(config.Driver, streamName)
	catalog := config.Catalog()
	return catalog.Edit(func(doc map[string]interface{}) error {
		stream := testutils.AvailableStreamEntry(doc, namespace, streamName)
		if stream == nil {
			return fmt.Errorf("stream %q not found in namespace %q of %s", streamName, namespace, catalog)
		}
		edit(stream)
		return nil
	})
}

// editSelectedStream applies edit to the selected_streams entry identified by namespace+name.
func editSelectedStream(config *testutils.TestConfig, namespace, streamName string, edit func(entry map[string]interface{})) error {
	streamName = testutils.NormalizeStreamName(config.Driver, streamName)
	catalog := config.Catalog()
	return catalog.Edit(func(doc map[string]interface{}) error {
		entry := testutils.SelectedStreamEntry(doc, namespace, streamName)
		if entry == nil {
			return fmt.Errorf("stream %q not selected in namespace %q of %s", streamName, namespace, catalog)
		}
		edit(entry)
		return nil
	})
}

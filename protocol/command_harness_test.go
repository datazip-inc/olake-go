package protocol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pipeline"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commandTestConfig is the source config the command tests write; a source needs a host.
type commandTestConfig struct {
	Host string `json:"host"`
}

func (c *commandTestConfig) Validate() error {
	if c.Host == "" {
		return errors.New("host is required")
	}
	return nil
}

// commandTestSource is the source behind the command tests: each stream is one table read in a
// single chunk, and an incremental read finds the rows in changes.
type commandTestSource struct {
	config    *commandTestConfig
	setupErr  error
	streams   []*types.Stream
	rows      map[string][]map[string]any
	maxCursor any
	changes   map[string][]map[string]any
	readErr   error
}

func (s *commandTestSource) GetConfigRef() abstract.Config {
	s.config = &commandTestConfig{}
	return s.config
}
func (s *commandTestSource) Spec() any                   { return commandTestConfig{} }
func (s *commandTestSource) Type() string                { return string(constants.Postgres) }
func (s *commandTestSource) Setup(context.Context) error { return s.setupErr }
func (s *commandTestSource) SetupState(*types.State)     {}
func (s *commandTestSource) MaxConnections() int         { return 1 }
func (s *commandTestSource) MaxRetries() int             { return 0 }
func (s *commandTestSource) CDCSupported() bool          { return false }
func (s *commandTestSource) ChangeStreamConfig() (bool, bool, bool) {
	return false, false, false
}
func (s *commandTestSource) GetStreamNames(context.Context) ([]types.StreamID, error) {
	ids := make([]types.StreamID, 0, len(s.streams))
	for _, stream := range s.streams {
		ids = append(ids, types.StreamID{Namespace: stream.Namespace, Name: stream.Name})
	}
	return ids, nil
}
func (s *commandTestSource) ProduceSchema(_ context.Context, id types.StreamID) (*types.Stream, error) {
	for _, stream := range s.streams {
		if stream.Namespace == id.Namespace && stream.Name == id.Name {
			return stream, nil
		}
	}
	return nil, errors.New("stream not in source")
}
func (s *commandTestSource) GetOrSplitChunks(context.Context, *pipeline.Pool, types.StreamInterface) (*types.Set[types.Chunk], error) {
	return types.NewSet(types.Chunk{}), nil
}
func (s *commandTestSource) ChunkIterator(ctx context.Context, stream types.StreamInterface, _ types.Chunk, processFn abstract.BackfillMsgFn) error {
	for _, row := range s.rows[stream.ID()] {
		if err := processFn(ctx, row, 0); err != nil {
			return err
		}
	}
	return nil
}
func (s *commandTestSource) FetchMaxCursorValues(context.Context, types.StreamInterface) (any, any, error) {
	return s.maxCursor, nil, nil
}
func (s *commandTestSource) StreamIncrementalChanges(ctx context.Context, stream types.StreamInterface, processFn abstract.BackfillMsgFn) error {
	for _, row := range s.changes[stream.ID()] {
		if err := processFn(ctx, row, 0); err != nil {
			return err
		}
	}
	return s.readErr
}
func (s *commandTestSource) PreCDC(context.Context, []types.StreamInterface) error { return nil }
func (s *commandTestSource) StreamChanges(context.Context, int, map[string]any, abstract.CDCMsgFn) (any, error) {
	return nil, errors.New("the command test source has no change stream")
}
func (s *commandTestSource) PostCDC(context.Context, int) error { return nil }

// commandTestDestination is the destination type the command tests' destination.json names.
const commandTestDestination types.DestinationType = "protocol-command-test"

// commandTestTables is the fake destination: rows land on a commit, and dropped tables are logged.
type commandTestTables struct {
	checkErr error
	dropErr  error
	closeErr error // the destination's Close fails with it

	mu      sync.Mutex
	rows    map[string][]string
	dropped []string
	events  []string // starts, drops, opens and closes, in order
}

func (t *commandTestTables) event(name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, name)
}

// rowsOf returns a stream's committed rows as "<id>/<_op_type>".
func (t *commandTestTables) rowsOf(streamID string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rows[streamID]
}

// assertOneDestination checks that a command that reached the destination started one and stopped
// it last, with every drop before the first open and every opened table closed.
func (t *commandTestTables) assertOneDestination(tb testing.TB) {
	tb.Helper()
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.events) == 0 {
		return
	}
	starts, stops := 0, 0
	opened := map[string]bool{}
	for _, event := range t.events {
		action, streamID, _ := strings.Cut(event, " ")
		switch action {
		case "start":
			starts++
		case "stop":
			stops++
		case "drop":
			assert.Empty(tb, opened, "a drop comes before every open: %v", t.events)
		case "open":
			opened[streamID] = true
		case "close":
			opened[streamID] = false
		}
	}
	assert.Equal(tb, 1, starts, "one destination: %v", t.events)
	assert.Equal(tb, 1, stops, "stopped once: %v", t.events)
	assert.Equal(tb, "stop", t.events[len(t.events)-1], "stopped last: %v", t.events)
	assert.NotContains(tb, slices.Collect(maps.Values(opened)), true, "every table closed: %v", t.events)
}

// commandTestDest is the fake destination over tables.
type commandTestDest struct{ tables *commandTestTables }

func (d *commandTestDest) ValidateTable(destination.TableSettings) error { return nil }
func (d *commandTestDest) Check(context.Context) error {
	return d.tables.checkErr
}
func (d *commandTestDest) OpenTable(_ context.Context, s destination.TableSettings) (destination.Table, error) {
	d.tables.event("open " + s.Ref.Key)
	return &commandTestTable{tables: d.tables, streamID: s.Ref.Key, schema: s.Schema}, nil
}
func (d *commandTestDest) DropTables(_ context.Context, refs []destination.TableRef) error {
	d.tables.mu.Lock()
	defer d.tables.mu.Unlock()
	for _, ref := range refs {
		d.tables.dropped = append(d.tables.dropped, ref.Key)
		d.tables.events = append(d.tables.events, "drop "+ref.Key)
	}
	return d.tables.dropErr
}
func (d *commandTestDest) Close(context.Context) error {
	d.tables.event("stop")
	return d.tables.closeErr
}

type commandTestTable struct {
	tables   *commandTestTables
	streamID string

	mu     sync.Mutex
	schema *arrow.Schema
}

func (t *commandTestTable) Schema() *arrow.Schema {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.schema
}
func (t *commandTestTable) NewWriter(context.Context, destination.WriterOptions) (destination.Writer, *types.MetadataState, error) {
	return &commandTestWriter{table: t}, nil, nil
}
func (t *commandTestTable) Close(context.Context) error {
	t.tables.event("close " + t.streamID)
	return nil
}

// commandTestWriter is one unit: its rows land on Commit.
type commandTestWriter struct {
	destination.NoUnavailableValues

	table   *commandTestTable
	pending []string // "<id>/<_op_type>"
}

func (w *commandTestWriter) Write(_ context.Context, rec arrow.RecordBatch) error {
	defer rec.Release()
	column := func(name string) (arrow.Array, error) {
		at := rec.Schema().FieldIndices(name)
		if len(at) == 0 {
			return nil, fmt.Errorf("record has no %s column", name)
		}
		return rec.Column(at[0]), nil
	}
	// a single-column key is its own _olake_id, which a record has with normalization on or off
	ids, err := column(constants.OlakeID)
	if err != nil {
		return err
	}
	ops, err := column(constants.OpType)
	if err != nil {
		return err
	}
	for i := range int(rec.NumRows()) {
		w.pending = append(w.pending, ids.ValueStr(i)+"/"+ops.ValueStr(i))
	}
	return nil
}
func (w *commandTestWriter) EvolveSchema(_ context.Context, proposed *arrow.Schema) (*arrow.Schema, error) {
	w.table.mu.Lock()
	defer w.table.mu.Unlock()
	w.table.schema = proposed
	return proposed, nil
}
func (w *commandTestWriter) Commit(ctx context.Context, _ *types.MetadataState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tables := w.table.tables
	tables.mu.Lock()
	defer tables.mu.Unlock()
	tables.rows[w.table.streamID] = append(tables.rows[w.table.streamID], w.pending...)
	return nil
}
func (w *commandTestWriter) Abort(context.Context) error { return nil }

// registerCommandTestDestination makes destination.json files of type commandTestDestination
// write to tables for the rest of the test.
func registerCommandTestDestination(t *testing.T, tables *commandTestTables) {
	t.Helper()
	tables.rows = map[string][]string{}
	destination.Registered[commandTestDestination] = func(any) (destination.Destination, error) {
		tables.event("start")
		return &commandTestDest{tables: tables}, nil
	}
	t.Cleanup(func() { delete(destination.Registered, commandTestDestination) })
}

// runCLI runs `olake <args>` like a driver's main, with dir as the config folder. The root hook may
// run once per process, so this sets the folder's file paths and clears what an earlier run left.
func runCLI(t *testing.T, source *commandTestSource, dir string, args ...string) error {
	t.Helper()
	catalog, state, destinationConfig, syncID = nil, nil, nil, ""
	root := CreateRootCommand(false, source)
	rootHook := root.PersistentPreRunE
	root.PersistentPreRunE = nil
	t.Cleanup(func() { root.PersistentPreRunE = rootHook })
	resetCLIFlags(t, root)

	loadedStateVersion := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = loadedStateVersion })
	t.Setenv(constants.IndexDBDir, dir)
	viper.Set(constants.ConfigFolder, dir)
	for key, file := range map[string]string{
		constants.StatePath:                      "state.json",
		constants.StreamsPath:                    "streams.json",
		constants.AvailableStreamsPath:           "available_streams.json",
		constants.SelectedStreamsPath:            "selected_streams.json",
		constants.DifferencePath:                 "difference_streams.json",
		constants.DifferenceAvailableStreamsPath: "difference_available_streams.json",
		constants.DifferenceSelectedStreamsPath:  "difference_selected_streams.json",
	} {
		viper.Set(key, filepath.Join(dir, file))
	}

	// cobra hands a subcommand the root's context only while it has none, so a later run would
	// inherit an earlier test's canceled one
	for _, cmd := range root.Commands() {
		cmd.SetContext(t.Context())
	}
	root.SetArgs(args)
	return root.ExecuteContext(t.Context())
}

// resetCLIFlags puts every flag back to its default: a parsed flag keeps its value across runs.
func resetCLIFlags(t *testing.T, root *cobra.Command) {
	t.Helper()
	reset := func(flag *pflag.Flag) {
		if slice, isSlice := flag.Value.(pflag.SliceValue); isSlice {
			require.NoError(t, slice.Replace(nil))
		} else {
			require.NoError(t, flag.Value.Set(flag.DefValue))
		}
		flag.Changed = false
	}
	root.PersistentFlags().VisitAll(reset)
	for _, cmd := range root.Commands() {
		cmd.Flags().VisitAll(reset)
	}
}

// testLogFile returns the newest olake.log under testLogDir and its size, "" before the first log
// line. The newest is the one the logger writes: TestRootCmd's root hook restarts it in a new file.
func testLogFile(t *testing.T) (string, int64) {
	t.Helper()
	logFiles, err := filepath.Glob(filepath.Join(testLogDir, "logs", "*", "olake.log"))
	require.NoError(t, err)
	if len(logFiles) == 0 {
		return "", 0
	}
	newest := logFiles[len(logFiles)-1]
	info, err := os.Stat(newest)
	require.NoError(t, err)
	return newest, info.Size()
}

// loggedMessages returns the JSON messages logged past offset, where testLogFile left off.
func loggedMessages(t *testing.T, offset int64) []map[string]any {
	t.Helper()
	logFile, _ := testLogFile(t)
	if logFile == "" {
		return nil
	}
	file, err := os.Open(logFile)
	require.NoError(t, err)
	defer file.Close()
	_, err = file.Seek(offset, io.SeekStart)
	require.NoError(t, err)

	var messages []map[string]any
	lines := bufio.NewScanner(file)
	lines.Buffer(make([]byte, 0, 1<<20), 1<<24)
	for lines.Scan() {
		var entry struct {
			Message any `json:"message"`
		}
		if json.Unmarshal(lines.Bytes(), &entry) == nil {
			if message, isObject := entry.Message.(map[string]any); isObject {
				messages = append(messages, message)
			}
		}
	}
	require.NoError(t, lines.Err())
	return messages
}

// writeTestFile writes content under dir, marshaling it to JSON unless it is already a string.
func writeTestFile(t *testing.T, dir, name string, content any) string {
	t.Helper()
	data, isString := content.(string)
	if !isString {
		encoded, err := json.Marshal(content)
		require.NoError(t, err)
		data = string(encoded)
	}
	filePath := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o750))
	require.NoError(t, os.WriteFile(filePath, []byte(data), 0o600))
	return filePath
}

// commandTestStreams are the source's tables: db.a can be read incrementally on id or updated,
// db.b only in full.
func commandTestStreams() []*types.Stream {
	a := types.NewStream("a", "db", nil).WithPrimaryKey("id").WithCursorField("id", "updated").WithSyncMode(types.FULLREFRESH, types.INCREMENTAL)
	a.UpsertField("id", types.Int64, false, false)
	a.UpsertField("updated", types.Int64, true, false)
	b := types.NewStream("b", "db", nil).WithPrimaryKey("id").WithSyncMode(types.FULLREFRESH)
	b.UpsertField("id", types.Int64, false, false)
	return []*types.Stream{a, b}
}

// savedState is the state file a run left in dir: its version and each stream's entries, keyed
// "<namespace>.<stream>"; nil when the run saved no state.
type savedState struct {
	Version int `json:"version"`
	Streams []struct {
		Stream    string                     `json:"stream"`
		Namespace string                     `json:"namespace"`
		State     map[string]json.RawMessage `json:"state"`
	} `json:"streams"`
}

func readSavedState(t *testing.T, dir string) *savedState {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	saved := &savedState{}
	require.NoError(t, json.Unmarshal(raw, saved))
	return saved
}

// cursors returns each saved stream's value under key as JSON, keyed "<namespace>.<stream>".
func (s *savedState) cursors(key string) map[string]string {
	if s == nil {
		return nil
	}
	values := map[string]string{}
	for _, stream := range s.Streams {
		values[stream.Namespace+"."+stream.Stream] = string(stream.State[key])
	}
	return values
}

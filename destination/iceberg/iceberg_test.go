package iceberg

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/internal"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestIsValidTypeForColumn(t *testing.T) {
	testCases := []struct {
		name       string
		columnType string
		valueType  string
		valid      bool
	}{
		{
			name:       "binary column accepts bytes",
			columnType: "binary",
			valueType:  "binary",
			valid:      true,
		},
		{
			name:       "fixed column accepts fixed bytes of the same width",
			columnType: "fixed[16]",
			valueType:  "fixed[16]",
			valid:      true,
		},
		{
			name:       "fixed column accepts width-less bytes, since a value cannot reveal a width",
			columnType: "fixed[16]",
			valueType:  "binary",
			valid:      true,
		},
		{
			name:       "binary column accepts fixed bytes of any width",
			columnType: "binary",
			valueType:  "fixed[16]",
			valid:      true,
		},
		{
			name:       "fixed column rejects a different width",
			columnType: "fixed[16]",
			valueType:  "fixed[32]",
			valid:      false,
		},
		{
			name:       "string column rejects bytes",
			columnType: "string",
			valueType:  "binary",
			valid:      false,
		},
		{
			name:       "binary column accepts text as its bytes",
			columnType: "binary",
			valueType:  "string",
			valid:      true,
		},
		{
			name:       "fixed column rejects text",
			columnType: "fixed[16]",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "iceberg promotes int to long",
			columnType: "int",
			valueType:  "long",
			valid:      true,
		},
		{
			name:       "an int fits a long column as it is",
			columnType: "long",
			valueType:  "int",
			valid:      true,
		},
		{
			name:       "float column accepts double",
			columnType: "float",
			valueType:  "double",
			valid:      true,
		},
		{
			name:       "double column accepts float",
			columnType: "double",
			valueType:  "float",
			valid:      true,
		},
		{
			name:       "anything fits a string column",
			columnType: "string",
			valueType:  "int",
			valid:      true,
		},
		{
			name:       "int column rejects string",
			columnType: "int",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "boolean column rejects int",
			columnType: "boolean",
			valueType:  "int",
			valid:      false,
		},
		{
			name:       "timestamptz column accepts timestamptz",
			columnType: "timestamptz",
			valueType:  "timestamptz",
			valid:      true,
		},
		{
			name:       "timestamptz column rejects string",
			columnType: "timestamptz",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "a column type olake does not map keeps its own value type and rejects string",
			columnType: "date",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "decimal column accepts a narrower decimal of its scale",
			columnType: "decimal(12, 2)",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
		{
			name:       "iceberg widens a decimal's precision",
			columnType: "decimal(10, 2)",
			valueType:  "decimal(12, 2)",
			valid:      true,
		},
		{
			name:       "decimal column holds a smaller scale exactly",
			columnType: "decimal(11, 3)",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
		{
			name:       "decimal column rejects a larger scale",
			columnType: "decimal(10, 2)",
			valueType:  "decimal(10, 3)",
			valid:      false,
		},
		{
			name:       "decimal column rejects double",
			columnType: "decimal(10, 2)",
			valueType:  "double",
			valid:      false,
		},
		{
			name:       "double column accepts decimal",
			columnType: "double",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.valid, isValidTypeForColumn(tc.columnType, tc.valueType))
		})
	}
}

func TestIsPromotionRequired(t *testing.T) {
	testCases := []struct {
		name     string
		oldType  string
		newType  string
		required bool
	}{
		{
			name:     "int widens to long",
			oldType:  "int",
			newType:  "long",
			required: true,
		},
		{
			name:     "a decimal widens its precision",
			oldType:  "decimal(10, 2)",
			newType:  "decimal(12, 2)",
			required: true,
		},
		{
			name:     "a narrower decimal needs nothing",
			oldType:  "decimal(12, 2)",
			newType:  "decimal(10, 2)",
			required: false,
		},
		{
			name:     "a decimal never changes its scale",
			oldType:  "decimal(10, 2)",
			newType:  "decimal(12, 3)",
			required: false,
		},
		{
			name:     "a double never becomes a decimal",
			oldType:  "double",
			newType:  "decimal(10, 2)",
			required: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.required, isPromotionRequired(tc.oldType, tc.newType))
		})
	}
}

// TestParseSchema reads the schema the java writer prints.
func TestParseSchema(t *testing.T) {
	testCases := []struct {
		name   string
		schema string
		want   map[string]string
	}{
		{
			name:   "an identifier field ends in (id)",
			schema: "table {\n  1: _olake_id: required string (id)\n}",
			want:   map[string]string{"_olake_id": "string"},
		},
		{
			name:   "a decimal type holds a space",
			schema: "table {\n  2: price: optional decimal(10, 2)\n}",
			want:   map[string]string{"price": "decimal(10, 2)"},
		},
		{
			name:   "a documented field ends in its doc",
			schema: "table {\n  3: qty: optional long (units sold)\n}",
			want:   map[string]string{"qty": "long"},
		},
		{
			name:   "a fixed type",
			schema: "table {\n  4: digest: optional fixed[16]\n}",
			want:   map[string]string{"digest": "fixed[16]"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := parseSchema(tc.schema)
			assert.NoError(t, err)
			assert.Equal(t, tc.want, schema)
		})
	}
}

// olakeColumns are the columns OLake adds to every table, with the types the writer reports back.
var olakeColumns = map[string]string{
	constants.OlakeID:        "string",
	constants.OpType:         "string",
	constants.OlakeTimestamp: "timestamptz",
	constants.CdcTimestamp:   "timestamptz",
}

// memoryIndex is a stream index held in memory, which a test reads back after the writer synced it.
type memoryIndex struct {
	rows       map[string]types.RowLocation
	snapshotID int64
	truncated  bool
	// failing names the method that fails: LastCommittedSnapshot or Commit.
	failing string
}

var errIndexUnavailable = errors.New("stream index unavailable")

func (m *memoryIndex) Lookup(key string) (types.RowLocation, bool, error) {
	loc, found := m.rows[key]
	return loc, found, nil
}

func (m *memoryIndex) Commit(batch *types.StreamIndexThread, snapshotID *int64) error {
	if m.failing == "Commit" {
		return errIndexUnavailable
	}
	if snapshotID != nil {
		m.snapshotID = *snapshotID
	}
	return batch.Range(func(key string, loc types.RowLocation) error {
		m.rows[key] = loc
		return nil
	})
}

func (m *memoryIndex) LastCommittedSnapshot() (int64, error) {
	if m.failing == "LastCommittedSnapshot" {
		return 0, errIndexUnavailable
	}
	return m.snapshotID, nil
}

func (m *memoryIndex) Truncate() error {
	m.rows, m.truncated = map[string]types.RowLocation{}, true
	return nil
}

func (m *memoryIndex) Close() error {
	return nil
}

// commitUsers commits a users row for each id to the stream's table, as the backfill thread threadID does.
func commitUsers(t *testing.T, stream *types.ConfiguredStream, threadID string, ids ...int64) {
	t.Helper()
	writer, _, _ := openUsersTable(t, stream, threadID)
	records := make([]types.RawRecord, 0, len(ids))
	for _, id := range ids {
		records = append(records, types.RawRecord{
			Data:         map[string]any{"id": id, "name": "user " + strconv.FormatInt(id, 10)},
			OlakeColumns: map[string]any{constants.OlakeID: strconv.FormatInt(id, 10), constants.OpType: "r", constants.OlakeTimestamp: time.Now().UTC()},
		})
	}
	_, flattened, _, err := writer.FlattenAndCleanData(t.Context(), records)
	require.NoError(t, err)
	require.NoError(t, writer.Write(t.Context(), flattened))
	require.NoError(t, writer.Close(t.Context(), nil))
}

func TestIcebergSetup(t *testing.T) {
	testCases := []struct {
		name           string
		normalization  bool
		partitionRegex string
		// updateType is the stream's update_type; empty keeps the default.
		updateType string
		canceled   bool
		// committed are the ids of the rows a backfill thread committed to the table before Setup.
		committed []int64
		// index is the stream index the thread syncs; nil syncs without one.
		index *memoryIndex
		// want is the table's schema besides the olake columns, as the writer reports it back.
		want map[string]string
		// wantIndexed are the ids the stream index holds after Setup, each at its own row of one data file.
		wantIndexed []string
		wantRebuilt bool
		wantErr     string
	}{
		{
			name:          "leaves a stream index that is at the table's snapshot as it is",
			normalization: true,
			index: &memoryIndex{
				rows: map[string]types.RowLocation{},
			},
			want: map[string]string{"id": "long", "name": "string"},
		},
		{
			name:          "rebuilds a stream index that has not indexed the table's rows",
			normalization: true,
			committed:     []int64{1, 2},
			index: &memoryIndex{
				rows: map[string]types.RowLocation{},
			},
			want:        map[string]string{"id": "long", "name": "string"},
			wantIndexed: []string{"1", "2"},
			wantRebuilt: true,
		},
		{
			name: "creates a table that keeps each record in one data column",
			want: map[string]string{constants.StringifiedData: "string"},
		},
		{
			name:          "creates a column for each field when normalization is on",
			normalization: true,
			want:          map[string]string{"id": "long", "name": "string"},
		},
		{
			name:           "a table partitioned without normalization keeps its partition column",
			partitionRegex: "/{id,identity}",
			want:           map[string]string{constants.StringifiedData: "string", "id": "long"},
		},
		{
			name:           "partitions a normalized table by a transform of the sync time",
			normalization:  true,
			partitionRegex: "/{now(),day}/{name,identity}",
			want:           map[string]string{"id": "long", "name": "string"},
		},
		{
			name:           "a partition regex without a column and transform pair fails",
			normalization:  true,
			partitionRegex: "/id/day",
			wantErr:        "failed to parse partition regex",
		},
		{
			name:          "a canceled setup fails",
			normalization: true,
			canceled:      true,
			wantErr:       "failed to load or create table",
		},
		{
			name:          "a stream of an update type the writer does not know fails",
			normalization: true,
			updateType:    "unknown",
			wantErr:       "failed to load or create table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share one writer JVM, each in a namespace of its own.
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			stream := types.NewStream("users", "public", nil)
			stream.UpsertField("id", types.Int64, false, false)
			stream.UpsertField("name", types.String, true, false)
			stream.UpsertField(constants.OlakeID, types.String, false, true)
			stream.UpsertField(constants.OpType, types.String, false, true)
			stream.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
			stream.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
			configured := stream.Wrap(0)
			configured.StreamMetadata.DestinationDatabase = dest.Database
			configured.StreamMetadata.Normalization = &tc.normalization
			configured.StreamMetadata.PartitionRegex = tc.partitionRegex
			if tc.updateType != "" {
				configured.StreamMetadata.UpdateType = &tc.updateType
			}
			if len(tc.committed) > 0 {
				commitUsers(t, configured, dest.Database+"_backfill", tc.committed...)
			}
			options := &destination.Options{ThreadID: dest.Database, Backfill: true}
			if tc.index != nil {
				options.TableIndex = tc.index
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			i := &Iceberg{config: &Config{}, server: sharedJVM(t)}
			got, _, err := i.Setup(ctx, configured, nil, options)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			// Close ends the writer session Setup opened in the shared JVM.
			require.NoError(t, i.Close(t.Context(), nil))
			want := maps.Clone(olakeColumns)
			maps.Copy(want, tc.want)
			require.Equal(t, want, got)
			if tc.index == nil {
				return
			}
			require.Equal(t, tc.wantRebuilt, tc.index.truncated)
			require.Equal(t, tc.wantRebuilt, tc.index.snapshotID != 0)
			require.ElementsMatch(t, tc.wantIndexed, slices.Collect(maps.Keys(tc.index.rows)))
			files := map[string]bool{}
			var positions, wantPositions []int64
			for _, loc := range tc.index.rows {
				files[loc.FilePath] = true
				positions = append(positions, loc.Position)
				wantPositions = append(wantPositions, int64(len(wantPositions)))
			}
			require.ElementsMatch(t, wantPositions, positions)
			require.LessOrEqual(t, len(files), 1)
			require.NotContains(t, files, "")
		})
	}
}

func TestIcebergFlattenAndCleanData(t *testing.T) {
	testCases := []struct {
		name          string
		normalization bool
		// schema is the table's schema the writer thread holds.
		schema map[string]string
		// filter is the stream's filter config, which the batch is filtered with; legacyFilter is
		// the filter text older catalogs hold.
		filter       *types.FilterConfig
		legacyFilter string
		// partitionInfo are the table's partition fields, read from the raw record without normalization.
		partitionInfo []internal.PartitionInfo
		records       []types.RawRecord
		wantChange    bool
		wantRecords   []map[string]any
		wantSchema    map[string]string
		wantErr       string
	}{
		{
			name:          "a batch that fits the table needs no change and drops its nulls",
			normalization: true,
			schema:        map[string]string{"id": "long", "name": "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": int64(1), "name": "a", "note": nil},
					OlakeColumns: map[string]any{constants.OpType: "r"},
				},
			},
			wantRecords: []map[string]any{
				{"id": int64(1), "name": "a", constants.OpType: "r"},
			},
			wantSchema: map[string]string{"id": "long", "name": "string", constants.OpType: "string"},
		},
		{
			name:          "a new column is a change typed from its value",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1), "price": 9.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"id": int64(1), "price": 9.5},
			},
			wantSchema: map[string]string{"id": "long", "price": "double"},
		},
		{
			name:          "an int column widens to long for a long value",
			normalization: true,
			schema:        map[string]string{"n": "int"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": int64(5)}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"n": int64(5)},
			},
			wantSchema: map[string]string{"n": "long"},
		},
		{
			name:          "a float column widens to double for a double value",
			normalization: true,
			schema:        map[string]string{"f": "float"},
			records: []types.RawRecord{
				{Data: map[string]any{"f": 1.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"f": 1.5},
			},
			wantSchema: map[string]string{"f": "double"},
		},
		{
			name:          "a long column stays long for an int value",
			normalization: true,
			schema:        map[string]string{"n": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": int32(5)}},
			},
			wantRecords: []map[string]any{
				{"n": int32(5)},
			},
			wantSchema: map[string]string{"n": "long"},
		},
		{
			name:          "a value that would retype a column fails",
			normalization: true,
			schema:        map[string]string{"n": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": "text"}},
			},
			wantErr: "failed to validate schema for field[n]",
		},
		{
			name:          "a new column with values of two types takes their common type",
			normalization: true,
			schema:        map[string]string{},
			records: []types.RawRecord{
				{Data: map[string]any{"v": int32(1)}},
				{Data: map[string]any{"v": 1.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"v": int32(1)},
				{"v": 1.5},
			},
			wantSchema: map[string]string{"v": "double"},
		},
		{
			name:          "nested values become JSON text under the destination column name",
			normalization: true,
			schema:        map[string]string{},
			records: []types.RawRecord{
				{Data: map[string]any{"User Info": map[string]any{"age": 30}}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"user_info": `{"age":30}`},
			},
			wantSchema: map[string]string{"user_info": "string"},
		},
		{
			name:          "a filter keeps only the matching records",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "id",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
				{Data: map[string]any{"id": int64(2)}},
			},
			wantRecords: []map[string]any{
				{"id": int64(2)},
			},
			wantSchema: map[string]string{"id": "long"},
		},
		{
			name:   "without normalization a record is kept as JSON text beside its olake columns",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": 1, "name": "a"},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantRecords: []map[string]any{
				{constants.StringifiedData: `{"id":1,"name":"a"}`, constants.OpType: "c"},
			},
			wantSchema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
		},
		{
			name:   "without normalization a record keeps its partition columns beside its JSON text",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string", "created_at": "string"},
			partitionInfo: []internal.PartitionInfo{
				{
					Field:       constants.OlakeTimestamp,
					SchemaField: constants.OlakeTimestamp,
					Transform:   "day",
				},
				{
					Field:       "Created At",
					SchemaField: "created_at",
					Transform:   "identity",
				},
			},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": 1, "Created At": "2024-03-05"},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantRecords: []map[string]any{
				{constants.StringifiedData: `{"Created At":"2024-03-05","id":1}`, constants.OpType: "c", "created_at": "2024-03-05"},
			},
			wantSchema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string", "created_at": "string"},
		},
		{
			name:   "without normalization a record that is no JSON fails",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"price": math.Inf(1)},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantErr: "failed to pre-shape raw records",
		},
		{
			name:          "a filter that does not parse fails",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			legacyFilter:  "id >",
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
			},
			wantErr: "failed to parse stream filter",
		},
		{
			name:          "a filter on a column the batch does not have fails",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "region",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
			},
			wantErr: "failed to filter records",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("users", "public", nil).Wrap(0)
			stream.StreamMetadata.Normalization = &tc.normalization
			stream.StreamMetadata.FilterConfig = tc.filter
			stream.StreamMetadata.Filter = tc.legacyFilter
			i := &Iceberg{
				options:       &destination.Options{ApplyFilter: tc.filter != nil || tc.legacyFilter != ""},
				stream:        stream,
				schema:        tc.schema,
				partitionInfo: tc.partitionInfo,
			}

			change, records, schema, err := i.FlattenAndCleanData(t.Context(), tc.records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantChange, change)
			gotRecords := make([]map[string]any, 0, len(records))
			for _, record := range records {
				gotRecords = append(gotRecords, record.Data)
			}
			require.Equal(t, tc.wantRecords, gotRecords)
			require.Equal(t, tc.wantSchema, schema)
		})
	}
}

// usersColumns are the columns of the users stream the writer tests sync.
var usersColumns = map[string]types.DataType{"id": types.Int64, "name": types.String}

// usersStream is a users stream of columns and the olake columns, synced into namespace.
func usersStream(namespace string, normalization bool, columns map[string]types.DataType) *types.ConfiguredStream {
	stream := types.NewStream("users", "public", nil)
	for column, dataType := range columns {
		stream.UpsertField(column, dataType, column != "id", false)
	}
	stream.UpsertField(constants.OlakeID, types.String, false, true)
	stream.UpsertField(constants.OpType, types.String, false, true)
	stream.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	stream.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
	configured := stream.Wrap(0)
	configured.StreamMetadata.DestinationDatabase = namespace
	configured.StreamMetadata.Normalization = &normalization
	return configured
}

// openUsersTable opens a writer session on the stream's table in the shared JVM, as the sync thread threadID does.
func openUsersTable(t *testing.T, stream *types.ConfiguredStream, threadID string) (*Iceberg, map[string]string, *types.MetadataState) {
	t.Helper()
	i := &Iceberg{config: &Config{}, server: sharedJVM(t)}
	schema, state, err := i.Setup(t.Context(), stream, nil, &destination.Options{ThreadID: threadID, Backfill: true})
	require.NoError(t, err)
	return i, schema.(map[string]string), state
}

// withColumns returns schema with columns set over it.
func withColumns(schema map[string]string, columns map[string]string) map[string]string {
	merged := maps.Clone(schema)
	maps.Copy(merged, columns)
	return merged
}

func TestIcebergCheck(t *testing.T) {
	testCases := []struct {
		name     string
		canceled bool
		wantErr  string
	}{
		{
			name: "creates the check table and writes a record to it",
		},
		{
			name:     "a canceled check fails",
			canceled: true,
			wantErr:  "failed to create or get table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			// The prefix puts the check table in a namespace of this test's own beside the test's namespace, so this
			// cleanup closes the session Check leaves open and drops that namespace itself.
			previousPrefix := viper.Get(constants.DestinationDatabasePrefix)
			viper.Set(constants.DestinationDatabasePrefix, dest.Database)
			t.Cleanup(func() { viper.Set(constants.DestinationDatabasePrefix, previousPrefix) })
			server := sharedJVM(t)
			server.defaultServerID = dest.Database
			t.Cleanup(func() {
				ctx := context.Background()
				_, _ = server.SendClientRequest(ctx, &proto.IcebergPayload{
					Type:     proto.IcebergPayload_CLOSE_SESSION,
					Metadata: &proto.IcebergPayload_Metadata{ThreadId: dest.Database},
				})
				assert.NoError(t, destinationtest.IcebergJVM.Drop(ctx, dest.Database+"_test_olake"))
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := (&Iceberg{config: &Config{}, server: server}).Check(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestIcebergEvolveSchema(t *testing.T) {
	columns := map[string]types.DataType{"id": types.Int64, "n": types.Int32, "f": types.Float32, "name": types.String}
	testCases := []struct {
		name          string
		normalization bool
		// batch are the columns of the records' schema that differ from the table's.
		batch map[string]string
		// notAColumnMap and batchNotAColumnMap hand EvolveSchema a table or batch schema that is no column map.
		notAColumnMap      bool
		batchNotAColumnMap bool
		// want are the columns of the evolved schema that differ from the table's.
		want    map[string]string
		wantErr string
	}{
		{
			name:          "adds a column the batch brings",
			normalization: true,
			batch:         map[string]string{"price": "double"},
			want:          map[string]string{"price": "double"},
		},
		{
			name:          "widens an int column to long",
			normalization: true,
			batch:         map[string]string{"n": "long"},
			want:          map[string]string{"n": "long"},
		},
		{
			name:          "widens a float column to double",
			normalization: true,
			batch:         map[string]string{"f": "double"},
			want:          map[string]string{"f": "double"},
		},
		{
			name:          "a batch of the table's schema keeps it",
			normalization: true,
		},
		{
			name:          "a narrower type keeps the wider column",
			normalization: true,
			batch:         map[string]string{"id": "int"},
		},
		{
			name:          "a narrower type beside a new column does not narrow the table",
			normalization: true,
			batch:         map[string]string{"id": "int", "price": "double"},
			want:          map[string]string{"price": "double"},
		},
		{
			name:          "a retyped column keeps the table's type",
			normalization: true,
			batch:         map[string]string{"name": "long"},
		},
		{
			name:          "a retyped column beside a new column fails",
			normalization: true,
			batch:         map[string]string{"name": "long", "price": "double"},
			wantErr:       "Cannot change column type: name: string -> long",
		},
		{
			name:  "a stream without normalization keeps its schema",
			batch: map[string]string{"price": "double"},
		},
		{
			name:          "a table schema that is no column map fails",
			normalization: true,
			notAColumnMap: true,
			wantErr:       "failed to convert globalSchema",
		},
		{
			name:               "a batch schema that is no column map fails",
			normalization:      true,
			batchNotAColumnMap: true,
			wantErr:            "failed to convert newSchemaMap",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			i, table, _ := openUsersTable(t, usersStream(dest.Database, tc.normalization, columns), dest.Database)
			t.Cleanup(func() { _ = i.Close(context.Background(), nil) })
			var global, batch any = table, withColumns(table, tc.batch)
			if tc.notAColumnMap {
				global = []string{"id"}
			}
			if tc.batchNotAColumnMap {
				batch = []string{"id"}
			}

			got, err := i.EvolveSchema(t.Context(), global, batch)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, withColumns(table, tc.want), got)
		})
	}
}

func TestIcebergDropStreams(t *testing.T) {
	// The table is first made with an extra column, which a table made again after a drop no longer has.
	withExtra := map[string]types.DataType{"id": types.Int64, "name": types.String, "extra": types.String}
	testCases := []struct {
		name string
		// created makes the table before the drop.
		created bool
		// dropped hands DropStreams the users stream; otherwise it gets none.
		dropped  bool
		canceled bool
		// want are the user columns of the table made again after the drop.
		want    map[string]string
		wantErr string
	}{
		{
			name:    "drops the table of each stream",
			created: true,
			dropped: true,
			want:    map[string]string{"id": "long", "name": "string"},
		},
		{
			name:    "no streams drop nothing",
			created: true,
			want:    map[string]string{"id": "long", "name": "string", "extra": "string"},
		},
		{
			name:    "dropping a table that does not exist succeeds",
			dropped: true,
			want:    map[string]string{"id": "long", "name": "string"},
		},
		{
			name:     "a canceled drop fails",
			dropped:  true,
			canceled: true,
			wantErr:  "failed to drop table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			if tc.created {
				created, _, _ := openUsersTable(t, usersStream(dest.Database, true, withExtra), dest.Database+"_create")
				require.NoError(t, created.Close(t.Context(), nil))
			}
			var streams []types.StreamInterface
			if tc.dropped {
				streams = append(streams, usersStream(dest.Database, true, usersColumns))
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := (&Iceberg{config: &Config{}, server: sharedJVM(t)}).DropStreams(ctx, streams)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			reopened, table, _ := openUsersTable(t, usersStream(dest.Database, true, usersColumns), dest.Database+"_reopen")
			t.Cleanup(func() { _ = reopened.Close(context.Background(), nil) })
			require.Equal(t, withColumns(olakeColumns, tc.want), table)
		})
	}
}

func TestIcebergClose(t *testing.T) {
	committed := true
	testCases := []struct {
		name string
		// metadata is the sync's state Close commits with the batch.
		metadata any
		canceled bool
		// wantState is the 2PC state the next session on the table reads back, given the closed thread's id.
		wantState func(thread string) types.MetadataState
		wantErr   string
	}{
		{
			name: "a backfill thread's close marks the thread committed",
			wantState: func(thread string) types.MetadataState {
				return types.MetadataState{FullRefreshCommittedIDs: []string{thread}, DedupInserts: &committed}
			},
		},
		{
			name: "a change stream's close commits its position with the batch",
			metadata: &types.MetadataState{
				State: map[string]any{"lsn": "0/16"},
			},
			wantState: func(thread string) types.MetadataState {
				return types.MetadataState{ID: thread, State: map[string]any{"lsn": "0/16"}}
			},
		},
		{
			name:     "a canceled close aborts the batch and commits nothing",
			canceled: true,
			wantState: func(string) types.MetadataState {
				return types.MetadataState{}
			},
			wantErr: "context canceled",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			stream := usersStream(dest.Database, true, usersColumns)
			thread := dest.Database + "_writer"
			i, _, _ := openUsersTable(t, stream, thread)
			_, records, _, err := i.FlattenAndCleanData(t.Context(), []types.RawRecord{
				{
					Data:         map[string]any{"id": int64(1), "name": "a"},
					OlakeColumns: map[string]any{constants.OlakeID: "1", constants.OpType: "r", constants.OlakeTimestamp: time.Now().UTC()},
				},
			})
			require.NoError(t, err)
			require.NoError(t, i.Write(t.Context(), records))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err = i.Close(ctx, tc.metadata)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			reopened, _, state := openUsersTable(t, stream, dest.Database+"_reader")
			t.Cleanup(func() { _ = reopened.Close(context.Background(), nil) })
			require.Equal(t, tc.wantState(thread), *state)
		})
	}
}

// userChange is a change stream record of the users row id, synced with op.
func userChange(id int64, op string) types.RawRecord {
	return types.RawRecord{
		Data: map[string]any{"id": id, "name": "user " + strconv.FormatInt(id, 10)},
		OlakeColumns: map[string]any{
			constants.OlakeID:        strconv.FormatInt(id, 10),
			constants.OpType:         op,
			constants.OlakeTimestamp: time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC),
		},
	}
}

func TestIcebergWrite(t *testing.T) {
	testCases := []struct {
		name       string
		updateType string
		dedupKeys  []string
		// committed are the ids a backfill committed before the change stream's batch.
		committed []int64
		records   []types.RawRecord
		// wantOps are the ops the batch's records carry once written.
		wantOps []string
		// failing names the stream index method that fails once the table is open.
		failing string
		// wantMoved are the ids the batch wrote, in its order, each at its own row of one new data file.
		wantMoved   []string
		wantIndexed []string
		wantErr     string
	}{
		{
			name:        "an update and an insert move their rows to the file the batch writes",
			updateType:  "pos",
			committed:   []int64{1, 2},
			records:     []types.RawRecord{userChange(1, "u"), userChange(3, "c")},
			wantOps:     []string{"u", "c"},
			wantMoved:   []string{"1", "3"},
			wantIndexed: []string{"1", "2", "3"},
		},
		{
			name:        "an update deleted by a deletion vector moves its row to the file the batch writes",
			updateType:  "dv",
			committed:   []int64{1, 2},
			records:     []types.RawRecord{userChange(1, "u")},
			wantOps:     []string{"u"},
			wantMoved:   []string{"1"},
			wantIndexed: []string{"1", "2"},
		},
		{
			name:        "an update of a row the table lacks is stored as an insert when the stream dedups",
			updateType:  "pos",
			dedupKeys:   []string{"id"},
			committed:   []int64{1},
			records:     []types.RawRecord{userChange(9, "u")},
			wantOps:     []string{"c"},
			wantMoved:   []string{"9"},
			wantIndexed: []string{"1", "9"},
		},
		{
			name:        "an update of a row the table lacks stays an update when the stream does not dedup",
			updateType:  "pos",
			committed:   []int64{1},
			records:     []types.RawRecord{userChange(9, "u")},
			wantOps:     []string{"u"},
			wantMoved:   []string{"9"},
			wantIndexed: []string{"1", "9"},
		},
		{
			name:        "an empty batch moves no row",
			updateType:  "pos",
			committed:   []int64{1},
			wantIndexed: []string{"1"},
		},
		{
			name:       "a stream index that cannot report its checkpoint fails the commit",
			updateType: "pos",
			committed:  []int64{1},
			records:    []types.RawRecord{userChange(1, "u")},
			failing:    "LastCommittedSnapshot",
			wantErr:    "failed to get last committed snapshot ID",
		},
		{
			name:       "a stream index that cannot take the batch's rows fails the commit",
			updateType: "pos",
			committed:  []int64{1},
			records:    []types.RawRecord{userChange(1, "u")},
			failing:    "Commit",
			wantErr:    "failed to apply stream index",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			stream := usersStream(dest.Database, true, usersColumns)
			stream.StreamMetadata.UpdateType = &tc.updateType
			stream.StreamMetadata.DedupKeys = tc.dedupKeys
			commitUsers(t, stream, dest.Database+"_backfill", tc.committed...)
			index := &memoryIndex{rows: map[string]types.RowLocation{}}
			i := &Iceberg{config: &Config{}, server: sharedJVM(t)}
			_, _, err := i.Setup(t.Context(), stream, nil, &destination.Options{ThreadID: dest.Database + "_cdc", TableIndex: index})
			require.NoError(t, err)
			committed := maps.Clone(index.rows)
			index.failing = tc.failing
			_, records, _, err := i.FlattenAndCleanData(t.Context(), tc.records)
			require.NoError(t, err)

			require.NoError(t, i.Write(t.Context(), records))
			err = i.Close(t.Context(), nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			var ops []string
			for _, record := range records {
				ops = append(ops, record.OlakeColumns[constants.OpType].(string))
			}
			require.Equal(t, tc.wantOps, ops)
			require.ElementsMatch(t, tc.wantIndexed, slices.Collect(maps.Keys(index.rows)))
			for id, location := range committed {
				if !slices.Contains(tc.wantMoved, id) {
					require.Equal(t, location, index.rows[id], "row %s the batch did not write", id)
				}
			}
			for position, id := range tc.wantMoved {
				location := index.rows[id]
				require.Equal(t, types.RowLocation{FilePath: index.rows[tc.wantMoved[0]].FilePath, Position: int64(position)}, location, "row %s", id)
				for _, previous := range committed {
					require.NotEqual(t, previous.FilePath, location.FilePath, "row %s", id)
				}
			}
		})
	}
}

func TestIcebergRecoverUnavailableValues(t *testing.T) {
	testCases := []struct {
		name    string
		records []types.RawRecord
		want    int
	}{
		{
			name:    "a writer without a stream index keeps every record as it is",
			records: []types.RawRecord{userChange(1, "u"), userChange(2, "u")},
			want:    2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (&Iceberg{}).RecoverUnavailableValues(t.Context(), tc.records)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestIcebergType(t *testing.T) {
	testCases := []struct {
		name string
		want string
	}{
		{
			name: "is the iceberg destination",
			want: "ICEBERG",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Iceberg{}).Type())
		})
	}
}

func TestIcebergSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "is the writer's config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Iceberg{}).Spec())
		})
	}
}

// TestNewWriterPool covers the Iceberg writer the pool makes; a valid config would start a JVM on the shared port.
func TestNewWriterPool(t *testing.T) {
	testCases := []struct {
		name    string
		config  map[string]any
		wantErr string
	}{
		{
			name:    "a config without an S3 path starts no writer",
			config:  map[string]any{},
			wantErr: "s3_path is required",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: types.Iceberg, WriterConfig: tc.config}, nil, 0)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

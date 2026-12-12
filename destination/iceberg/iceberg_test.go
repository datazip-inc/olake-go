package iceberg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/datazip-inc/olake/utils/typeutils"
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

func TestIcebergSetup(t *testing.T) {
	testCases := []struct {
		name          string
		normalization bool
		cdc           bool
		// want is the table's schema besides the olake columns, as the writer reports it back.
		want map[string]string
		// wantFlattenOnPush is true when Setup gives the thread a flattener, to flatten records as they are pushed
		wantFlattenOnPush bool
	}{
		{
			name: "creates a table that keeps each record in one data column",
			want: map[string]string{constants.StringifiedData: "string"},
		},
		{
			name:              "creates a column for each field when normalization is on",
			normalization:     true,
			want:              map[string]string{"id": "long", "name": "string"},
			wantFlattenOnPush: true,
		},
		{
			name:          "a CDC thread flattens its records at flush",
			normalization: true,
			cdc:           true,
			want:          map[string]string{"id": "long", "name": "string"},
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

			i := &Iceberg{config: &Config{}, server: sharedJVM(t)}
			got, _, err := i.Setup(t.Context(), configured, nil, &destination.Options{ThreadID: dest.Database, Backfill: !tc.cdc})
			require.NoError(t, err)
			assert.Equal(t, tc.wantFlattenOnPush, i.FlattenOnPush() != nil)
			// Close ends the writer session Setup opened in the shared JVM.
			require.NoError(t, i.Close(t.Context(), nil))
			want := maps.Clone(olakeColumns)
			maps.Copy(want, tc.want)
			require.Equal(t, want, got)
		})
	}
}

// TestIcebergFlattenOnPush checks that flattening a record when it is pushed leaves FlattenAndCleanData
// with the same records and schema as flattening it at flush, without flattening it again.
func TestIcebergFlattenOnPush(t *testing.T) {
	threadSchema := map[string]string{"id": "long", "name": "string", constants.OlakeID: "string", constants.OpType: "string"}
	// "Joined At" is a column the table does not have yet, under a name the flattener resolves
	data := map[string]any{"id": int64(1), "Joined At": time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)}

	flatten := func(onPush bool) (bool, []types.RawRecord, any, types.Record) {
		normalization := true
		stream := types.NewStream("users", "public", nil).Wrap(0)
		stream.StreamMetadata.Normalization = &normalization
		i := &Iceberg{options: &destination.Options{}, stream: stream, schema: maps.Clone(threadSchema)}
		if onPush {
			i.pushFlattener = typeutils.NewFlattener(stream.ResolveColumnName)
		}

		record := testRecord("1", "r", maps.Clone(data))
		if flattener := i.FlattenOnPush(); flattener != nil {
			// as the writer thread does on push
			flattened, err := flattener.Flatten(record.Data)
			require.NoError(t, err)
			record.Data = flattened
		}
		changed, records, schema, err := i.FlattenAndCleanData(t.Context(), []types.RawRecord{record})
		require.NoError(t, err)
		return changed, records, schema, record.Data
	}

	wantChanged, wantRecords, wantSchema, _ := flatten(false)
	changed, records, schema, pushed := flatten(true)
	assert.Equal(t, wantChanged, changed)
	assert.Equal(t, wantRecords, records)
	assert.Equal(t, wantSchema, schema)
	require.Len(t, records, 1)
	assert.Equal(t, reflect.ValueOf(pushed).UnsafePointer(), reflect.ValueOf(records[0].Data).UnsafePointer(), "the flush keeps the row flattened on push")
	assert.Equal(t, "1", records[0].Data[constants.OlakeID], "the row carries its olake columns")
}

// sharedJVMIceberg is an Iceberg destination on the shared writer JVM. Check is a no-op: the real one writes a
// test table into a namespace every test shares.
type sharedJVMIceberg struct{ *Iceberg }

func (sharedJVMIceberg) Check(context.Context) error { return nil }

// TestIcebergWrite pushes records through a real backfill writer thread on the shared JVM, which flattens them
// on push, and reads the committed rows back.
func TestIcebergWrite(t *testing.T) {
	const sharedJVMDestination types.DestinationType = "iceberg-shared-jvm"
	dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
	server := sharedJVM(t)
	// The test must not run in parallel: it writes the global map NewWriterPool reads.
	destination.RegisteredWriters[sharedJVMDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return sharedJVMIceberg{&Iceberg{config: &Config{}, server: server}}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, sharedJVMDestination) })

	stream := types.NewStream("users", "public", nil)
	stream.UpsertField("id", types.Int64, false, false)
	stream.UpsertField("name", types.String, true, false)
	stream.UpsertField(constants.OlakeID, types.String, false, true)
	stream.UpsertField(constants.OpType, types.String, false, true)
	stream.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	configured := stream.Wrap(0)
	configured.StreamMetadata.DestinationDatabase = dest.Database
	normalization := true
	configured.StreamMetadata.Normalization = &normalization

	// Two records a batch: the thread flushes twice and Close flushes the last record.
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: sharedJVMDestination}, []types.StreamInterface{configured}, 2)
	require.NoError(t, err)
	thread, _, err := pool.NewWriter(t.Context(), configured, destination.WithThreadID(dest.Database), destination.WithBackfill(true))
	require.NoError(t, err)
	sent := []map[string]any{
		{"id": int64(1), "name": "ada", "address": map[string]any{"city": "x", "zip": []any{1, 2}}},
		{"id": int64(2), "name": "bo", "address": nil},
		{"id": int64(3), "name": "cy", "Joined At": "2024"}, // a column the second batch adds to the table
		{"id": int64(4), "address": map[string]any{"city": "y"}},
		{"id": int64(5), "name": "eve"},
	}
	at := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	for idx, data := range sent {
		columns := map[string]any{constants.OlakeID: fmt.Sprint(idx + 1), constants.OpType: "r", constants.OlakeTimestamp: at}
		require.NoError(t, thread.Push(t.Context(), types.CreateRawRecord(data, columns, nil), 0))
	}
	require.NoError(t, thread.Close(t.Context(), nil))

	// A session of its own reads the committed rows back. ReadRows reads string columns only, so id is not read.
	reader := &Iceberg{config: &Config{}, server: server}
	readerOptions := &destination.Options{ThreadID: dest.Database + "_read", Backfill: true}
	_, _, err = reader.Setup(t.Context(), configured, nil, readerOptions)
	require.NoError(t, err)
	scan, err := server.tableIndexClient.ScanTableForIndexing(t.Context(), &proto.TableIndexScanRequest{ThreadId: readerOptions.ThreadID})
	require.NoError(t, err)
	request := &proto.ReadRowsRequest{ThreadId: readerOptions.ThreadID}
	for {
		batch, err := scan.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		for _, entry := range batch.GetEntries() {
			row := &proto.ReadRowsRequest_Row{Position: entry.GetPosition(), Columns: []string{constants.OlakeID, "name", "address", "joined_at"}}
			request.Files = append(request.Files, &proto.ReadRowsRequest_FileRows{FilePath: entry.GetFilePath(), Rows: []*proto.ReadRowsRequest_Row{row}})
		}
	}
	require.Equal(t, len(sent), len(request.Files), "each pushed record is stored once")
	rows, err := server.tableIndexClient.ReadRows(t.Context(), request)
	require.NoError(t, err)
	got := make(map[string]map[string]any)
	for {
		batch, err := rows.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		for _, row := range batch.GetRows() {
			values := make(map[string]any)
			for column, value := range row.GetValues() {
				if v := fieldValue(value); v != nil {
					values[column] = v
				}
			}
			got[fmt.Sprint(values[constants.OlakeID])] = values
		}
	}
	require.NoError(t, reader.Close(t.Context(), nil))

	assert.Equal(t, map[string]map[string]any{
		"1": {constants.OlakeID: "1", "name": "ada", "address": `{"city":"x","zip":[1,2]}`},
		"2": {constants.OlakeID: "2", "name": "bo"},
		"3": {constants.OlakeID: "3", "name": "cy", "joined_at": "2024"},
		"4": {constants.OlakeID: "4", "address": `{"city":"y"}`},
		"5": {constants.OlakeID: "5", "name": "eve"},
	}, got)
}

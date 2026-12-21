package iceberg

import (
	"maps"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// sharedJVM connects a test to the writer JVM every unit test shares. Get the JVM ready first with testhandler's
// Destination(destinationtest.IcebergJVM), which also gives the test a namespace.
func sharedJVM(t *testing.T) *serverInstance {
	conn := destinationtest.IcebergJVMConn(t)
	return &serverInstance{
		conn: conn,
		clients: grpcClients{
			RecordIngestServiceClient: proto.NewRecordIngestServiceClient(conn),
			ArrowIngestServiceClient:  proto.NewArrowIngestServiceClient(conn),
			TableIndexServiceClient:   proto.NewTableIndexServiceClient(conn),
		},
	}
}

// TestIcebergOpenTable opens a new table through the shared writer JVM and reads back the schema
// the catalog created, in raw mode and with normalization on.
func TestIcebergOpenTable(t *testing.T) {
	testCases := []struct {
		name    string
		columns []arrow.Field
		// want is the table's schema besides the olake columns, as the writer reports it back.
		want map[string]arrow.DataType
	}{
		{
			name:    "creates a table that keeps each record in one data column",
			columns: []arrow.Field{strCol(constants.StringifiedData)},
			want:    map[string]arrow.DataType{constants.StringifiedData: arrow.BinaryTypes.String},
		},
		{
			name:    "creates a column for each field when normalization is on",
			columns: []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}, strCol("name")},
			want:    map[string]arrow.DataType{"id": arrow.PrimitiveTypes.Int64, "name": arrow.BinaryTypes.String},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share one writer JVM, each in a namespace of its own.
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			d := &icebergDestination{cfg: &Config{}, java: sharedJVM(t)}
			table, err := d.OpenTable(t.Context(), testSettings(dest.Database, "users", types.UpdateTypeEquality, tc.columns...))
			require.NoError(t, err)
			defer table.Close(t.Context())

			want := map[string]arrow.DataType{
				constants.OlakeID:        arrow.BinaryTypes.String,
				constants.OpType:         arrow.BinaryTypes.String,
				constants.OlakeTimestamp: arrow.FixedWidthTypes.Timestamp_us,
				constants.CdcTimestamp:   arrow.FixedWidthTypes.Timestamp_us,
			}
			maps.Copy(want, tc.want)
			got := map[string]arrow.DataType{}
			for _, f := range table.Schema().Fields() {
				got[f.Name] = f.Type
			}
			require.Len(t, got, len(want))
			for name, typ := range want {
				require.Contains(t, got, name)
				require.Equal(t, typ.ID(), got[name].ID(), "column %s is %s, want %s", name, got[name], typ)
			}
		})
	}
}

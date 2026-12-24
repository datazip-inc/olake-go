package binlog

import (
	"encoding/binary"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/stretchr/testify/require"
)

func TestDecodeRowsEvent(t *testing.T) {
	// Use the parser to populate the decoder's private table map and header sizes.
	stream := &types.ConfiguredStream{Stream: types.NewStream("items", "db", nil)}
	filter := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
	for _, tc := range []struct {
		name      string
		schema    string
		truncated bool
		wantErr   bool
		wantRows  [][]any
	}{
		{name: "synced", schema: "db", wantRows: [][]any{{int32(42)}}},
		{name: "same table in unsynced schema", schema: "other"},
		{name: "unsynced skips malformed data", schema: "other", truncated: true},
		{name: "synced propagates decode error", schema: "db", truncated: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parser := replication.NewBinlogParser()
			parser.SetRowsEventDecodeFunc(filter.DecodeRowsEvent)
			parse := func(kind replication.EventType, body []byte) (*replication.BinlogEvent, error) {
				header := make([]byte, replication.EventHeaderSize)
				header[4] = byte(kind)
				binary.LittleEndian.PutUint32(header[9:], uint32(len(header)+len(body)))
				return parser.Parse(append(header, body...))
			}

			// Binlog v4 without checksums, using six-byte table IDs.
			const fixed = 2 + 50 + 4 + 1 // version, server version, timestamp, header length
			format := make([]byte, fixed+int(replication.WRITE_ROWS_EVENTv1))
			format[0] = 4
			copy(format[2:], "5.5.0")
			format[fixed-1] = replication.EventHeaderSize
			format[fixed+replication.TABLE_MAP_EVENT-1] = 8
			format[fixed+replication.WRITE_ROWS_EVENTv1-1] = 8
			_, err := parse(replication.FORMAT_DESCRIPTION_EVENT, format)
			require.NoError(t, err)

			// Map table 1 to <schema>.items with one non-null INT column.
			table := []byte{1, 0, 0, 0, 0, 0, 0, 0, byte(len(tc.schema))}
			table = append(table, tc.schema...)
			table = append(table, 0, 5, 'i', 't', 'e', 'm', 's', 0, 1, mysql.MYSQL_TYPE_LONG, 0, 0)
			_, err = parse(replication.TABLE_MAP_EVENT, table)
			require.NoError(t, err)

			// Table ID, flags, column count, included columns, null bitmap, value.
			row := []byte{1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 42, 0, 0, 0}
			if tc.truncated {
				row = row[:len(row)-2]
			}
			event, err := parse(replication.WRITE_ROWS_EVENTv1, row)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			rows := event.Event.(*replication.RowsEvent)
			require.Equal(t, tc.schema, string(rows.Table.Schema))
			require.Equal(t, "items", string(rows.Table.Table))
			require.Equal(t, tc.wantRows, rows.Rows)
		})
	}
}

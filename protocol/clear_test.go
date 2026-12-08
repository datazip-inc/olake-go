package protocol

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClearCmd(t *testing.T) {
	dropErr := errors.New("table is locked")
	// db.a and db.b both hold a cursor; only db.a is selected for clearing
	const savedState = `{"type":"STREAM","version":3,"streams":[` +
		`{"stream":"a","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"updated":10}},` +
		`{"stream":"b","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"updated":99}}]}`

	testCases := []struct {
		name string
		// stateJSON is passed as --state when set
		stateJSON       string
		omitDestination bool
		omitCatalog     bool
		dropErr         error
		wantErr         string
		wantErrCode     string
		wantDropped     []string
		// wantCursors are the cursors the state file holds after the run, nil for no state file
		wantCursors map[string]string
	}{
		{
			name:        "clearing drops the selected streams' tables and state and keeps the rest",
			stateJSON:   savedState,
			wantDropped: []string{"db.a"},
			wantCursors: map[string]string{"db.b": "99"},
		},
		{
			name:        "a failed drop keeps the state file as it was",
			stateJSON:   savedState,
			dropErr:     dropErr,
			wantErr:     "failed to clear destination: failed to drop streams: " + dropErr.Error(),
			wantDropped: []string{"db.a"},
			wantCursors: map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:        "clearing without a state file drops the tables and saves no state",
			wantDropped: []string{"db.a"},
		},
		{
			name:            "clearing without a destination fails",
			stateJSON:       savedState,
			omitDestination: true,
			wantErr:         "--destination not passed",
			wantErrCode:     "config.flag_missing",
			wantCursors:     map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:        "clearing without a catalog fails",
			stateJSON:   savedState,
			omitCatalog: true,
			wantErr:     "--streams or --available-streams and --selected-streams not passed",
			wantErrCode: "config.flag_missing",
			wantCursors: map[string]string{"db.a": "10", "db.b": "99"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configDir := t.TempDir()
			tables := &commandTestTables{dropErr: tc.dropErr}
			registerCommandTestDestination(t, tables)
			args := []string{"clear-destination"}
			if !tc.omitDestination {
				args = append(args, "--destination", writeTestFile(t, configDir, "destination.json", map[string]any{"type": commandTestDestination}))
			}
			if !tc.omitCatalog {
				catalog := &types.Catalog{SelectedStreams: map[string][]types.StreamMetadata{"db": {{StreamName: "a", SyncMode: types.INCREMENTAL, CursorField: "updated"}}}}
				for _, stream := range commandTestStreams() {
					catalog.Streams = append(catalog.Streams, stream.Wrap(0))
				}
				available, selected := filepath.Join(configDir, "available_streams.json"), filepath.Join(configDir, "selected_streams.json")
				require.NoError(t, catalog.WriteSplitToFiles(available, selected))
				args = append(args, "--available-streams", available, "--selected-streams", selected)
			}
			if tc.stateJSON != "" {
				args = append(args, "--state", writeTestFile(t, configDir, "state.json", tc.stateJSON))
			}

			err := runCLI(t, &commandTestSource{streams: commandTestStreams()}, configDir, args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrCode != "" {
					assert.Equal(t, tc.wantErrCode, errs.From(err).Code)
				}
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantDropped, tables.dropped)
			assert.Equal(t, tc.wantCursors, readSavedState(t, configDir).cursors("updated"))
		})
	}
}

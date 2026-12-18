package driver

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
)

func TestChunkPlanForRead(t *testing.T) {
	testutils.UseStateFile(t)
	// sales has PRIMARY KEY (zone, area): out of name order, as in the customer's table
	newSales := func(mode types.SyncMode, chunkColumn string) *types.ConfiguredStream {
		stream := types.NewStream("sales", "shop", nil).WithPrimaryKey("zone").WithPrimaryKey("area").Wrap(0)
		stream.Stream.SyncMode = mode
		stream.StreamMetadata.ChunkColumn = chunkColumn
		return stream
	}
	indexOrder := chunkPlan{Columns: []string{"zone", "area"}, ForcePrimary: true}
	nameOrder := chunkPlan{Columns: []string{"area", "zone"}}

	// reload passes the state through its JSON file, as a resumed sync reads it
	reload := func(t *testing.T, state *types.State) *types.State {
		t.Helper()
		raw, err := json.Marshal(state)
		require.NoError(t, err)
		loaded := &types.State{RWMutex: &sync.RWMutex{}}
		require.NoError(t, json.Unmarshal(raw, loaded))
		return loaded
	}

	testCases := []struct {
		name string
		mode types.SyncMode
		// saved is the plan a previous sync split the stream on; nil when that sync saved none
		saved       *chunkPlan
		chunkColumn string
		// sameSync reads in the sync that split, from memory, instead of after a reload
		sameSync bool
		want     chunkPlan
	}{
		{
			name:     "this sync's split is read on its own plan",
			mode:     types.CDC,
			saved:    &indexOrder,
			sameSync: true,
			want:     indexOrder,
		},
		{
			name:  "a resumed backfill reads its chunks on the plan saved with them",
			mode:  types.CDC,
			saved: &indexOrder,
			want:  indexOrder,
		},
		{
			name:        "a chunk column set after the split does not change how saved chunks are read",
			mode:        types.INCREMENTAL,
			saved:       &indexOrder,
			chunkColumn: "area",
			want:        indexOrder,
		},
		{
			name: "chunks saved before plans were saved are read in key name order",
			mode: types.CDC,
			want: nameOrder,
		},
		{
			name:        "chunks saved before plans were saved on a chunk column are read on it",
			mode:        types.CDC,
			chunkColumn: "area",
			want:        chunkPlan{Columns: []string{"area"}},
		},
		{
			name:  "a table split by row offsets resumes on row offsets",
			mode:  types.CDC,
			saved: &chunkPlan{},
			want:  chunkPlan{Columns: []string{}},
		},
		{
			// full refresh saves no chunks, so it saves no plan either and splits again on the next sync
			name:     "a full refresh keeps its plan in memory only",
			mode:     types.FULLREFRESH,
			saved:    &indexOrder,
			sameSync: true,
			want:     indexOrder,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := newSales(tc.mode, "")
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			splitter := &MySQL{state: state, chunkPlans: &sync.Map{}}
			if tc.saved != nil {
				splitter.saveChunkPlan(stream, *tc.saved)
			}
			stream.StreamMetadata.ChunkColumn = tc.chunkColumn

			reader := splitter
			if !tc.sameSync {
				reader = &MySQL{state: reload(t, state), chunkPlans: &sync.Map{}}
			}
			assert.Equal(t, tc.want, reader.chunkPlanForRead(stream))
		})
	}

	t.Run("a full refresh saves no plan in the state", func(t *testing.T) {
		stream := newSales(types.FULLREFRESH, "")
		state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
		(&MySQL{state: state, chunkPlans: &sync.Map{}}).saveChunkPlan(stream, indexOrder)
		assert.Nil(t, state.GetCursor(stream, chunkColumnsKey))
	})
}

func TestSameColumns(t *testing.T) {
	assert.True(t, sameColumns([]string{"zone", "area"}, []string{"area", "zone"}))
	assert.False(t, sameColumns([]string{"zone"}, []string{"area", "zone"}))
	assert.False(t, sameColumns([]string{"zone", "id"}, []string{"area", "zone"}))
	assert.False(t, sameColumns(nil, []string{"zone"}))
}

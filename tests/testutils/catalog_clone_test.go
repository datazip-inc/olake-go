package testutils

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCloneStream(t *testing.T) {
	newDoc := func() map[string]interface{} {
		doc, err := ParseJSONDoc([]byte(`{"streams":[{"stream":{"name":"T_ONE","namespace":"ns","destination_table":"t_one","schema":{"a":1}}}],
			"selected_streams":{"ns":[{"stream_name":"T_ONE","normalization":true}]}}`))
		require.NoError(t, err)
		return doc
	}

	t.Run("clones both entries and keeps case", func(t *testing.T) {
		doc := newDoc()
		require.NoError(t, CloneStream(doc, "ns", "t_one", "t_two"))
		stream := AvailableStreamEntry(doc, "ns", "T_TWO")
		require.NotNil(t, stream)
		require.Equal(t, "t_two", stream["destination_table"])
		require.Equal(t, stream["schema"], AvailableStreamEntry(doc, "ns", "T_ONE")["schema"])
		require.NotNil(t, SelectedStreamEntry(doc, "ns", "T_TWO"))
		require.NotNil(t, SelectedStreamEntry(doc, "ns", "T_ONE"))
	})

	t.Run("keeps the case of each name field", func(t *testing.T) {
		doc, err := ParseJSONDoc([]byte(`{"streams":[{"stream":{"name":"T_ONE","namespace":"ns","destination_table":"t_one"}}],
			"selected_streams":{"ns":[{"stream_name":"T_ONE"}]}}`))
		require.NoError(t, err)
		require.NoError(t, CloneStream(doc, "ns", "t_one", "t_two"))
		stream := AvailableStreamEntry(doc, "ns", "T_TWO")
		require.NotNil(t, stream)
		require.Equal(t, "t_two", stream["destination_table"], "the destination table stays lower case")
		require.NotNil(t, SelectedStreamEntry(doc, "ns", "T_TWO"))
	})

	t.Run("missing source stream", func(t *testing.T) {
		require.Error(t, CloneStream(newDoc(), "ns", "absent", "t_two"))
	})
}

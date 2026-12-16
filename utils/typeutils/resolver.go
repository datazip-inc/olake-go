package typeutils

import "github.com/datazip-inc/olake/types"

func Resolve(stream *types.Stream, objects ...map[string]interface{}) error {
	allfields := Fields{}
	presence := map[string]int{}

	for _, object := range objects {
		fields := Fields{}
		// apply default typecast and define column types
		for k, v := range object {
			fields[k] = NewField(TypeFromValue(v))
			presence[k]++
		}

		allfields.Merge(fields)
	}

	for column, field := range allfields {
		// a column missing from some of the sampled records can hold nulls,
		// whether it disappears later or only shows up partway through
		nullable := field.isNullable() || presence[column] < len(objects)
		stream.UpsertField(column, field.Type(), nullable, false)
	}

	return nil
}

// SampleNullability tracks which columns the sampled records carried, so a
// caller that resolves records one at a time can still mark a column nullable
// when some sampled records did not have it. Resolve only sees absence within
// a single call, so streaming callers observe every record here and apply the
// result once sampling finishes.
type SampleNullability struct {
	total int
	seen  map[string]int
}

func NewSampleNullability() *SampleNullability {
	return &SampleNullability{seen: map[string]int{}}
}

// Observe records one sampled record. Nil records carry no columns and say
// nothing about presence, so they are not counted.
func (s *SampleNullability) Observe(record map[string]interface{}) {
	if record == nil {
		return
	}
	s.total++
	for column := range record {
		s.seen[column]++
	}
}

// Apply marks every column that was present in some but not all sampled
// records as nullable. Columns never observed are left alone: they were not
// part of the sampled records (for example a column declared explicitly by
// the driver), so absence in the sample says nothing about them.
func (s *SampleNullability) Apply(stream *types.Stream) {
	if s.total == 0 {
		return
	}
	for _, column := range stream.Schema.ColumnNames() {
		seen := s.seen[column]
		if seen == 0 || seen == s.total {
			continue
		}
		if found, prop := stream.Schema.GetProperty(column); found {
			stream.UpsertField(column, prop.DataType(), true, prop.OlakeColumn)
		}
	}
}

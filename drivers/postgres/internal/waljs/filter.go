package waljs

import (
	"github.com/datazip-inc/olake/types"
)

type ChangeFilter struct {
	tables    map[string]types.StreamInterface
	converter func(value interface{}, columnType string) (interface{}, error)
}

func NewChangeFilter(typeConverter func(value interface{}, columnType string) (interface{}, error), streams ...types.StreamInterface) ChangeFilter {
	filter := ChangeFilter{
		converter: typeConverter,
		tables:    make(map[string]types.StreamInterface),
	}

	for _, stream := range streams {
		filter.tables[stream.ID()] = stream
	}
	return filter
}

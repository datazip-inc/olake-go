package pipeline

import (
	"fmt"
	"strings"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// The row path of earlier OLake versions, kept only as a test reference: column types found per
// batch, values reformatted to them and the stream filter run on the reformatted rows. The parity
// tests check that the Arrow pipeline gives the same columns, values and kept rows.

// todayField is a column's types seen so far; its type is their common ancestor.
type todayField map[types.DataType]bool

func (f todayField) Type() types.DataType {
	var common types.DataType
	first := true
	for t := range f {
		if first {
			common, first = t, false
			continue
		}
		common = types.GetCommonAncestorType(common, t)
	}
	return common
}

type todayFields map[string]todayField

// fromSchema seeds the columns from the stream's discovered schema, under their destination names.
func (f todayFields) fromSchema(schema *types.TypeSchema, resolve func(string) string) {
	schema.Properties.Range(func(key, value any) bool {
		property := value.(*types.Property)
		columnName := key.(string)
		if property.DestinationColumnName != "" {
			columnName = resolve(columnName)
		}
		f[columnName] = todayField{property.DataType(): true}
		return true
	})
}

// process adds each value's type to its column: a new column takes it, an existing one widens
// when the value's type differs from the column's value type.
func (f todayFields) process(record types.Record) {
	for key, value := range record {
		detected := typeutils.TypeFromValue(value)
		field, found := f[key]
		if !found {
			f[key] = todayField{detected: true}
			continue
		}
		if detected != types.Null && field.Type().ValueType() != detected {
			field[detected] = true
		}
	}
}

// reformat converts every value of record to its column's type; a value that becomes null is null.
func (f todayFields) reformat(record types.Record) error {
	for key, value := range record {
		field, found := f[key]
		if !found {
			return fmt.Errorf("missing field [%s]", key)
		}
		updated, err := typeutils.ReformatValue(field.Type(), value)
		if err != nil && err != typeutils.ErrNullValue {
			return fmt.Errorf("failed to reformat value[%s] to datatype[%s] for key[%s]: %s", value, field.Type(), key, err)
		}
		record[key] = updated
	}
	return nil
}

// todayFilterRecords keeps the rows that match the filter, in order. With keepDeletes a delete is
// kept whatever the filter says, and a batch of deletes alone never reads the filter's columns.
func todayFilterRecords(records []types.RawRecord, filter types.FilterConfig, legacy bool, fields todayFields,
	resolve func(string) string, keepDeletes bool) ([]types.RawRecord, error) {
	if len(filter.Conditions) == 0 || legacy {
		return records, nil
	}
	keep := make([]bool, len(records))
	var toFilter []int
	for i, record := range records {
		if operator, _ := record.OlakeColumns[constants.OpType].(string); keepDeletes && operator == "d" {
			keep[i] = true
		} else {
			toFilter = append(toFilter, i)
		}
	}
	if len(toFilter) > 0 {
		type condition struct {
			column, operator string
			value            any
		}
		conditions := make([]condition, len(filter.Conditions))
		for i, cond := range filter.Conditions {
			column := resolve(cond.Column)
			field, found := fields[column]
			if !found {
				return nil, fmt.Errorf("filter column [%s] missing from schema", column)
			}
			value, err := typeutils.ParseFilterValue(field.Type(), cond.Value)
			if err != nil && err != typeutils.ErrNullValue {
				return nil, fmt.Errorf("failed to parse filter value for column [%s]: %s", column, err)
			}
			conditions[i] = condition{column, cond.Operator, value}
		}
		evaluate := func(recordVal, filterVal any, operator string) bool {
			if recordVal == nil || filterVal == nil {
				return (operator == "=" && recordVal == filterVal) || (operator == "!=" && recordVal != filterVal)
			}
			cmp := typeutils.Compare(recordVal, filterVal)
			return (operator == "=" && cmp == 0) || (operator == "!=" && cmp != 0) || (operator == ">" && cmp > 0) ||
				(operator == ">=" && cmp >= 0) || (operator == "<" && cmp < 0) || (operator == "<=" && cmp <= 0)
		}
		isOr := strings.EqualFold(strings.TrimSpace(filter.LogicalOperator), "OR")
		for _, index := range toFilter {
			keep[index] = !isOr
			for _, condition := range conditions {
				if evaluate(records[index].Data[condition.column], condition.value, condition.operator) == isOr {
					keep[index] = isOr
					break
				}
			}
		}
	}
	kept := make([]types.RawRecord, 0, len(records))
	for i, record := range records {
		if keep[i] {
			kept = append(kept, record)
		}
	}
	return kept, nil
}

package pipeline

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/scalar"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// codeFilterInvalid names a stream filter that can't be parsed.
const codeFilterInvalid = "destination.filter_invalid"

// The stream filter runs on the finished Arrow record, with Arrow's own compute kernels: one
// boolean mask per record, then the filter kernel drops the rows. The record keeps its schema
// pointer and field IDs (FilterRecordBatch builds its result with batch.Schema()). It keeps the
// same rows as the row filter of earlier OLake versions run on converted values (oracle_test.go).

// rowFilter is one stream's filter, parsed once in NewPool. Each value is typed per record by its
// column in that record's schema: a column's type can change during a sync (Parquet widens an int
// column to string), and a kernel refuses a value of another type.
type rowFilter struct {
	conds []types.FilterCondition // Column holds the destination name
	or    bool                    // OR between the conditions; AND otherwise
}

// compareFuncs maps a filter operator to its Arrow compare function.
var compareFuncs = map[string]string{
	"=": "equal", "!=": "not_equal",
	"<": "less", "<=": "less_equal", ">": "greater", ">=": "greater_equal",
}

// compileFilter runs once per stream in NewPool. nil = nothing to do here: no filter, a legacy
// filter (pushed down to the source's SQL), or a raw table (never filtered). A legacy
// filter that doesn't parse fails here, before any read.
func compileFilter(s types.StreamInterface, raw bool) (*rowFilter, error) {
	filter, legacy, err := s.GetFilter()
	if err != nil {
		return nil, errs.Precondition(errs.ConfigInvalid, codeFilterInvalid,
			fmt.Errorf("stream[%s]: failed to parse filter: %w", s.ID(), err))
	}
	if raw || legacy || len(filter.Conditions) == 0 {
		return nil, nil //nolint:nilnil // nil is "no filter", not a missing value
	}
	f := &rowFilter{or: strings.EqualFold(strings.TrimSpace(filter.LogicalOperator), "OR")}
	for _, c := range filter.Conditions {
		if _, ok := compareFuncs[c.Operator]; !ok {
			// The condition matches no row, and a pushed-down filter sends the operator to the
			// source as written. The warning makes a typo visible.
			logger.Warnf("stream[%s]: unknown filter operator [%s]: the condition matches no row",
				s.ID(), c.Operator)
		}
		c.Column = s.ResolveColumnName(c.Column)
		f.conds = append(f.conds, c)
	}
	return f, nil
}

// serialExec keeps the kernels on the calling goroutine (the writer goroutine), so a panic inside
// one is recovered with the unit's own wrapper and the filter adds no goroutines of its own.
var serialExec = func() compute.ExecCtx {
	ec := compute.DefaultExecCtx()
	ec.NumParallel = 1
	return ec
}()

// filterOn reports whether this Thread filters rows: the stream has a filter and the driver asked.
func (t *Thread) filterOn() bool {
	return t.stream.filter != nil && t.opts.ApplyFilter
}

// filterRecords filters a batch's records and drops the ones left empty. It owns recs: on error
// every record, filtered or not, is released.
func (t *Thread) filterRecords(ctx context.Context, recs []arrow.RecordBatch) ([]arrow.RecordBatch, error) {
	start := time.Now()
	defer t.metrics.since(&t.metrics.filter, start)
	ctx = compute.WithAllocator(compute.SetExecCtx(ctx, serialExec), t.pool.mem)
	out := make([]arrow.RecordBatch, 0, len(recs))
	for i, rec := range recs {
		kept, err := t.filterRecord(ctx, rec)
		if err != nil {
			releaseRecords(out)
			releaseRecords(recs[i+1:])
			return nil, err
		}
		if kept != nil {
			out = append(out, kept)
		}
	}
	return out, nil
}

// filterRecord keeps the rows the filter accepts. It owns rec and returns nil when no row is
// left.
func (t *Thread) filterRecord(ctx context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
	mask, err := t.stream.filter.keepMask(ctx, rec, t.opts.KeepDeletesThroughFilter)
	if err != nil {
		rec.Release()
		return nil, err
	}
	defer mask.Release()
	// A null in the mask drops its row: FilterOptions' zero NullSelection is DropNulls.
	out, err := compute.FilterRecordBatch(ctx, rec, mask, compute.DefaultFilterOptions())
	rec.Release()
	if err != nil {
		return nil, fmt.Errorf("failed to filter records: %w", err)
	}
	dropped := int64(mask.Len()) - out.NumRows()
	t.pool.stats.RecordsFiltered.Add(dropped)
	t.rowsFiltered.Add(dropped)
	if out.NumRows() == 0 {
		out.Release()
		return nil, nil //nolint:nilnil // nil is "every row filtered out", which the caller skips
	}
	return out, nil
}

// keepMask returns one boolean per row of rec, in row order: true keeps the row, false or null
// drops it. AND and OR use Kleene logic, where a null acts as false for the final keep: null OR
// true is true, null AND false is false, and every other null stays null and drops. Nothing
// negates a joined mask, so a null never turns into a keep.
func (f *rowFilter) keepMask(ctx context.Context, rec arrow.RecordBatch, keepDeletes bool,
) (arrow.Array, error) {
	var deletes compute.Datum
	// Kafka: a delete passes whatever the filter says. A row's _op_type comes with its
	// OLake columns, so a record without the column has no deletes.
	if keepDeletes && len(rec.Schema().FieldIndices(constants.OpType)) > 0 {
		var err error
		if deletes, err = matchCondition(ctx, rec,
			types.FilterCondition{Column: constants.OpType, Operator: "=", Value: "d"}); err != nil {
			return nil, err
		}
		// Only the rows that aren't deletes are filtered, so a record of deletes alone never
		// reads the filter's columns.
		if allTrue(deletes) {
			defer deletes.Release()
			return deletes.(*compute.ArrayDatum).MakeArray(), nil
		}
	}
	join := "and_kleene"
	if f.or {
		join = "or_kleene"
	}
	var mask compute.Datum
	for i, c := range f.conds { // compileFilter returns nil for no conditions, so i == 0 runs
		m, err := matchCondition(ctx, rec, c)
		if err != nil {
			releaseDatums(mask, deletes)
			return nil, err
		}
		if i == 0 {
			mask = m
			continue
		}
		if mask, err = combine(ctx, join, mask, m); err != nil {
			releaseDatums(deletes)
			return nil, err
		}
	}
	if deletes != nil {
		var err error
		if mask, err = combine(ctx, "or_kleene", mask, deletes); err != nil {
			return nil, err
		}
	}
	defer mask.Release()
	return mask.(*compute.ArrayDatum).MakeArray(), nil // the array holds its own reference
}

// matchCondition compares one column of rec with one filter value, with the same results as the
// oracle's row filter (oracle_test.go), which orders values with typeutils.Compare:
//   - null = null is true; x != null and null != v are true; every other comparison with a null
//     is false. A compare kernel returns null for a null input, and null drops, so only
//     "= null", "!= null" and "!=" need more than the kernel;
//   - booleans order false < true; Arrow has no boolean ordering kernels, so both sides are
//     compared as int8;
//   - a NaN compares equal to every value (Compare finds it neither less nor greater), which the
//     IEEE compare kernels don't do, so NaN rows and NaN values are fixed up by hand;
//   - an unknown operator matches no row.
func matchCondition(ctx context.Context, rec arrow.RecordBatch, c types.FilterCondition,
) (compute.Datum, error) {
	idx := rec.Schema().FieldIndices(c.Column)
	if len(idx) == 0 {
		return nil, fmt.Errorf("filter column [%s] missing from schema", c.Column)
	}
	colType := rec.Schema().Field(idx[0]).Type
	val, err := filterScalar(colType, c.Value)
	if err != nil {
		return nil, fmt.Errorf("failed to parse filter value for column [%s]: %w", c.Column, err)
	}
	fn, known := compareFuncs[c.Operator]
	if !known {
		return allFalse(ctx, rec.NumRows())
	}
	col := compute.NewDatumWithoutOwning(rec.Column(idx[0])) // borrowed: rec keeps it alive
	switch {
	case !val.IsValid() && c.Operator == "=":
		return compute.CallFunction(ctx, "is_null", nil, col)
	case !val.IsValid() && c.Operator == "!=":
		return compute.CallFunction(ctx, "is_not_null", nil, col)
	case !val.IsValid():
		return allFalse(ctx, rec.NumRows()) // an ordering against null is false
	case isNaNScalar(val):
		return matchNaNValue(ctx, col, c.Operator, rec.NumRows())
	case colType.ID() == arrow.BOOL && c.Operator != "=" && c.Operator != "!=":
		if col, val, err = boolsAsInt8(ctx, col, val); err != nil {
			return nil, err
		}
		defer col.Release()
	}
	valDatum := compute.NewDatum(val)
	defer valDatum.Release()
	cmp, err := compute.CallFunction(ctx, fn, nil, col, valDatum)
	if err != nil {
		return nil, err
	}
	if isFloat(colType) {
		if cmp, err = fixNaNRows(ctx, cmp, col, rec.Column(idx[0]).NullN() > 0, c.Operator); err != nil {
			return nil, err
		}
	}
	if c.Operator != "!=" {
		return cmp, nil
	}
	// null != v is true; the kernel says null.
	nulls, err := compute.CallFunction(ctx, "is_null", nil, col)
	if err != nil {
		cmp.Release()
		return nil, err
	}
	return combine(ctx, "or_kleene", cmp, nulls)
}

// equalOrdering reports whether an operator is true for two values that compare equal.
func equalOrdering(op string) bool {
	return op == "=" || op == "<=" || op == ">="
}

// matchNaNValue is the mask for a NaN filter value: every non-null row compares equal to it, and
// a null row only matches "!=".
func matchNaNValue(ctx context.Context, col compute.Datum, op string, n int64) (compute.Datum, error) {
	switch {
	case equalOrdering(op):
		return compute.CallFunction(ctx, "is_not_null", nil, col)
	case op == "!=":
		return compute.CallFunction(ctx, "is_null", nil, col)
	}
	return allFalse(ctx, n)
}

// fixNaNRows makes the NaN rows of a float column compare equal to any value: true for =, <= and
// >=, false for !=; < and > are already false. It releases cmp.
func fixNaNRows(ctx context.Context, cmp, col compute.Datum, hasNulls bool, op string,
) (compute.Datum, error) {
	var join string
	switch {
	case equalOrdering(op):
		join = "or_kleene" // cmp OR nan
	case op == "!=":
		join = "and_not_kleene" // cmp AND NOT nan
	default:
		return cmp, nil
	}
	nan, err := nanRows(ctx, col, hasNulls)
	if err != nil {
		cmp.Release()
		return nil, err
	}
	return combine(ctx, join, cmp, nan)
}

// nanRows is true for the rows that hold a NaN. is_nan reads the value slot even of a null row,
// so with nulls it is joined with is_not_null: a null row is never a NaN.
func nanRows(ctx context.Context, col compute.Datum, hasNulls bool) (compute.Datum, error) {
	nan, err := compute.CallFunction(ctx, "is_nan", nil, col)
	if err != nil || !hasNulls {
		return nan, err
	}
	valid, err := compute.CallFunction(ctx, "is_not_null", nil, col)
	if err != nil {
		nan.Release()
		return nil, err
	}
	return combine(ctx, "and_kleene", nan, valid)
}

// filterScalar types a filter value for a column of type t: typeutils.ParseFilterValue with the
// column's OLake type, then an Arrow scalar of type t, because a kernel refuses a timestamp of
// another zone. A time becomes microseconds in t's zone; a decimal becomes a decimal128 at t's
// precision and scale when it fits there, else (more digits than the column keeps) an exact
// decimal256 that the kernel widens the column to, so both compare exactly; bytes of another
// width than a fixed column's are binary, which the kernel compares byte by byte. A null value
// (typeutils.ErrNullValue) is a null scalar of type t.
func filterScalar(t arrow.DataType, v any) (scalar.Scalar, error) {
	parsed, err := typeutils.ParseFilterValue(destination.OlakeType(t), v)
	switch {
	case errors.Is(err, typeutils.ErrNullValue) || (err == nil && parsed == nil):
		return scalar.MakeNullScalar(t), nil
	case err != nil:
		return nil, err
	}
	switch p := parsed.(type) {
	case time.Time:
		if ts, ok := t.(*arrow.TimestampType); ok {
			return scalar.NewTimestampScalar(timestampIn(ts.Unit, p), t), nil
		}
	case typeutils.Date:
		if t.ID() == arrow.DATE32 {
			return scalar.NewDate32Scalar(arrow.Date32(p.EpochDays())), nil
		}
	case typeutils.DateTime:
		if ts, ok := t.(*arrow.TimestampType); ok {
			return scalar.NewTimestampScalar(timestampIn(ts.Unit, p.Time), t), nil
		}
	case typeutils.Decimal:
		return decimalScalar(t, p)
	case []byte:
		if fixed, ok := t.(*arrow.FixedSizeBinaryType); ok && len(p) != fixed.ByteWidth {
			return scalar.MakeScalarParam(p, arrow.BinaryTypes.Binary)
		}
	}
	return scalar.MakeScalarParam(parsed, t)
}

// decimalScalar is d as a scalar to compare with a decimal column of type t.
func decimalScalar(t arrow.DataType, d typeutils.Decimal) (scalar.Scalar, error) {
	if col, ok := t.(*arrow.Decimal128Type); ok {
		if unscaled, err := typeutils.DecimalUnscaled(d, col.Precision, col.Scale); err == nil {
			return scalar.NewDecimal128Scalar(unscaled, t), nil
		}
	}
	isDecimal, precision, scale := types.IsDecimal(d.Type())
	if !isDecimal {
		return nil, fmt.Errorf("filter value [%s] is not a decimal", d)
	}
	unscaled, err := typeutils.DecimalUnscaled(d, precision, scale)
	if err != nil {
		return nil, err
	}
	typ := &arrow.Decimal256Type{Precision: precision, Scale: scale}
	return scalar.NewDecimal256Scalar(decimal256.FromDecimal128(unscaled), typ), nil
}

// isFloat reports whether t is a float column, the only kind with NaN values.
func isFloat(t arrow.DataType) bool {
	return t.ID() == arrow.FLOAT32 || t.ID() == arrow.FLOAT64
}

// isNaNScalar reports whether a filter value is a float NaN.
func isNaNScalar(s scalar.Scalar) bool {
	switch v := s.(type) {
	case *scalar.Float32:
		return math.IsNaN(float64(v.Value))
	case *scalar.Float64:
		return math.IsNaN(v.Value)
	}
	return false
}

// allFalse is a boolean array of n false values: the mask of a condition that matches no row.
func allFalse(ctx context.Context, n int64) (compute.Datum, error) {
	b := array.NewBooleanBuilder(compute.GetAllocator(ctx))
	defer b.Release()
	b.AppendEmptyValues(int(n))
	arr := b.NewArray()
	defer arr.Release()
	return compute.NewDatum(arr), nil
}

// allTrue reports whether every value of a boolean mask is true (no false, no null).
func allTrue(d compute.Datum) bool {
	arr := d.(*compute.ArrayDatum).MakeArray()
	defer arr.Release()
	mask := arr.(*array.Boolean)
	if mask.NullN() > 0 {
		return false
	}
	for i := range mask.Len() {
		if !mask.Value(i) {
			return false
		}
	}
	return true
}

// combine calls a two-input boolean kernel (and_kleene, or_kleene, and_not_kleene) and releases
// both inputs.
func combine(ctx context.Context, fn string, a, b compute.Datum) (compute.Datum, error) {
	defer a.Release()
	defer b.Release()
	return compute.CallFunction(ctx, fn, nil, a, b)
}

// boolsAsInt8 casts a boolean column and a boolean value to int8: false = 0, true = 1, so the
// ordering kernels see false < true. The returned column is owned by the caller.
func boolsAsInt8(ctx context.Context, col compute.Datum, val scalar.Scalar,
) (compute.Datum, scalar.Scalar, error) {
	cast, err := compute.CastDatum(ctx, col, compute.SafeCastOptions(arrow.PrimitiveTypes.Int8))
	if err != nil {
		return nil, nil, err
	}
	b, ok := val.(*scalar.Boolean)
	if !ok {
		cast.Release()
		return nil, nil, fmt.Errorf("boolean column compared with a %s value", val.DataType())
	}
	var v int8
	if b.Value {
		v = 1
	}
	return cast, scalar.NewInt8Scalar(v), nil
}

// releaseDatums releases every datum that is set.
func releaseDatums(ds ...compute.Datum) {
	for _, d := range ds {
		if d != nil {
			d.Release()
		}
	}
}

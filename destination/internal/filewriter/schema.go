package filewriter

import (
	"fmt"
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

const (
	// FieldIDKey is the Arrow field metadata key that carries a column's Iceberg field ID.
	FieldIDKey = "PARQUET:field_id"
	// JSONKey on a string field's metadata, any value, annotates its Parquet column JSON.
	JSONKey = "olake:json"

	// defaultRowGroupBytes closes a row group once it buffers this many bytes (parquet-java's
	// default too).
	defaultRowGroupBytes int64 = 128 << 20
	// defaultZstdLevel: Iceberg sets no level, so parquet-java's default of 3 applies.
	defaultZstdLevel = 3
	rootName         = "table" // the Parquet schema's root, as Iceberg names it
)

// Props are one file kind's settings. The engine sets them once per Writer; the FileWriter passes
// them to every file it opens.
type Props struct {
	Codec         compress.Compression // Iceberg: zstd. Parquet destination: Snappy
	Level         int                  // compression level; 0 = 3 for zstd, the codec's default otherwise
	RowGroupBytes int64                // a row group closes past this; 0 = 128 MB
	PageSize      int64                // data page size; 0 = arrow-go's default (1 MB)
	IntAnnotation bool                 // INT32/INT64 annotated INT(32|64, signed): the Parquet destination only
	// NoDictionary lists columns written without a dictionary: _olake_id, _olake_timestamp,
	// _cdc_timestamp. Their values are unique or nearly so.
	NoDictionary []string
	// DictionaryFallback drops a column's dictionary for plain encoding when, at its first data
	// page, dictionary plus indices are not smaller than the plain values (parquet-java's
	// fallback, which earlier versions' Iceberg writer used). arrow-go runs that check only for
	// uncompressed columns unless told to; without it a near-unique column keeps its dictionary
	// until the dictionary size limit and its files grow.
	DictionaryFallback bool
	// NoFloatStats writes float columns without min/max. The values are written as usual, NaN too.
	// Min/max leave NaN out, and Spark sorts NaN above every number: with max = 50 it skips the row
	// group for f > 100 and loses the NaN rows.
	//
	// Why not write a NaN count next to min/max, as for Iceberg, which keeps it in the table metadata:
	// Parquet only got a nan_count field in May 2026. arrow-go 18.9.0 has the field but never fills it,
	// and Spark 3.5 ships an older Parquet reader that doesn't know it, so it would still skip the rows.
	NoFloatStats bool
	// KeyValue is the footer's key-value metadata. Iceberg: delete-type and delete-field-ids on
	// equality deletes, iceberg.schema on deletes. Written in key order.
	KeyValue map[string]string
	// KeyValueFor, when set, adds the key-value metadata that depends on the file's schema
	// (Iceberg data files: iceberg.schema, which differs between files once the table evolves).
	// Its keys win over KeyValue's.
	KeyValueFor func(*arrow.Schema) (map[string]string, error)
	// Base holds the engine's other writer properties; the ones above are applied after it.
	Base []parquet.WriterProperty
}

// withDefaults fills the zero values with the defaults their comments name.
func (p Props) withDefaults() Props {
	if p.RowGroupBytes <= 0 {
		p.RowGroupBytes = defaultRowGroupBytes
	}
	if p.PageSize <= 0 {
		p.PageSize = parquet.DefaultDataPageSize
	}
	if p.Level == 0 {
		if p.Codec == compress.Codecs.Zstd {
			p.Level = defaultZstdLevel
		} else {
			p.Level = compress.DefaultCompressionLevel
		}
	}
	return p
}

func noDictionary() []string {
	return []string{constants.OlakeID, constants.OlakeTimestamp, constants.CdcTimestamp}
}

// IcebergProps is the Iceberg engine's file settings: Iceberg's defaults (TableProperties.java,
// Parquet.java) with 128 MB row groups, the dictionary off for the OLake columns and dropped where
// it does not pay off (DictionaryFallback), and integers without the INT annotation. The engine
// adds its key-value metadata and the table's write properties.
func IcebergProps() Props {
	return Props{
		Codec:              compress.Codecs.Zstd, // write.parquet.compression-codec
		Level:              defaultZstdLevel,     // write.parquet.compression-level: unset, parquet-java's 3
		RowGroupBytes:      defaultRowGroupBytes,
		PageSize:           1 << 20, // write.parquet.page-size-bytes
		NoDictionary:       noDictionary(),
		DictionaryFallback: true,
		Base: []parquet.WriterProperty{
			parquet.WithDictionaryPageSizeLimit(2 << 20), // write.parquet.dict-size-bytes
			parquet.WithDictionaryDefault(true),
			parquet.WithStats(true),
			parquet.WithVersion(parquet.V1_0), // Iceberg writes format version 1 (Parquet.java)
			// The page index lets a reader fetch the page holding one row; parquet-java writes it.
			parquet.WithPageIndexEnabled(true),
		},
	}
}

// ParquetProps is the Parquet destination's file settings: the parquet-go defaults earlier versions
// wrote with (Snappy, 256 KB pages, format and data page version 2, no dictionary, statistics, the
// page index, annotated integers), with 128 MB row groups and no statistics for float columns.
func ParquetProps() Props {
	return Props{
		Codec:         compress.Codecs.Snappy,
		RowGroupBytes: defaultRowGroupBytes,
		PageSize:      256 << 10, // parquet-go's DefaultPageBufferSize
		IntAnnotation: true,
		NoDictionary:  noDictionary(),
		NoFloatStats:  true,
		Base: []parquet.WriterProperty{
			parquet.WithVersion(parquet.V2_LATEST),
			parquet.WithDataPageVersion(parquet.DataPageV2),
			parquet.WithDictionaryDefault(false), // parquet-go only when the schema asks; OLake's never does
			parquet.WithStats(true),
			parquet.WithPageIndexEnabled(true),
		},
	}
}

// ParquetSchema is a file's Parquet schema for Arrow schema s, the same rules for both engines.
// Every choice comes from s, so an engine says what it needs in its Arrow schema:
//   - columns keep the Arrow order (the Parquet engine keeps its schema sorted by name, the order
//     earlier versions wrote), and names must be unique;
//   - a column's field ID is its FieldIDKey metadata (Iceberg), -1 without it;
//   - a nullable field is an optional column, any other a required one;
//   - INT32 and INT64 are annotated INT(32|64, signed) when intAnnotation is set (the Parquet
//     engine, as earlier versions wrote them). Iceberg's files leave them plain, as Iceberg's own
//     writer does: Iceberg's vectorized reader fails on an annotated INT32 column once the table
//     has widened it to long. pqarrow.ToParquet always annotates them, which is why this mapping
//     exists;
//   - a timestamp is UTC-adjusted when its Arrow type has a time zone;
//   - a string field with JSONKey metadata is annotated JSON (the Parquet engine's raw data column);
//   - decimals up to 9 digits are INT32, up to 18 INT64, wider ones the fewest fixed bytes;
//   - the root is named "table", as Iceberg names it (readers ignore it).
//
// Only the types OLake writes, and Iceberg's time, nanosecond timestamps and uuid, which a table can
// get outside OLake, have a mapping; any other type is an error.
func ParquetSchema(s *arrow.Schema, intAnnotation bool) (*schema.Schema, error) {
	nodes := make(schema.FieldList, 0, s.NumFields())
	seen := make(map[string]bool, s.NumFields())
	for _, f := range s.Fields() {
		if seen[f.Name] {
			return nil, fmt.Errorf("column %s appears more than once", f.Name)
		}
		seen[f.Name] = true
		id, err := fieldID(f)
		if err != nil {
			return nil, err
		}
		node, err := leafNode(f, id, intAnnotation)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	root, err := schema.NewGroupNode(rootName, parquet.Repetitions.Required, nodes, -1)
	if err != nil {
		return nil, fmt.Errorf("failed to create root group node: %w", err)
	}
	return schema.NewSchema(root), nil
}

// fieldID reads the field's Iceberg ID from its metadata: -1 when it has none. An ID that is not a
// 32-bit integer is an error.
func fieldID(f arrow.Field) (int32, error) {
	v, ok := f.Metadata.GetValue(FieldIDKey)
	if !ok {
		return -1, nil
	}
	id, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("column %s: field ID %q is not a 32-bit integer", f.Name, v)
	}
	return int32(id), nil
}

// leafNode maps one flat Arrow field to its Parquet column. Only the types OLake writes have a
// mapping; anything else (nested types, other timestamp units) is an error, because the column
// writer could not take its values.
func leafNode(f arrow.Field, id int32, intAnnotation bool) (schema.Node, error) {
	repetition := parquet.Repetitions.Required
	if f.Nullable {
		repetition = parquet.Repetitions.Optional
	}

	var (
		physical parquet.Type
		logical  schema.LogicalType
		length   int32 = -1
	)
	switch t := f.Type.(type) {
	case *arrow.BooleanType:
		physical = parquet.Types.Boolean
	case *arrow.Int32Type:
		physical = parquet.Types.Int32
		if intAnnotation {
			logical = schema.NewIntLogicalType(32, true)
		}
	case *arrow.Int64Type:
		physical = parquet.Types.Int64
		if intAnnotation {
			logical = schema.NewIntLogicalType(64, true)
		}
	case *arrow.Float32Type:
		physical = parquet.Types.Float
	case *arrow.Float64Type:
		physical = parquet.Types.Double
	case *arrow.StringType, *arrow.LargeStringType:
		physical = parquet.Types.ByteArray
		logical = schema.StringLogicalType{}
		if _, ok := f.Metadata.GetValue(JSONKey); ok {
			logical = schema.JSONLogicalType{}
		}
	case *arrow.BinaryType, *arrow.LargeBinaryType:
		physical = parquet.Types.ByteArray
	case *arrow.FixedSizeBinaryType:
		if t.ByteWidth <= 0 || t.ByteWidth > math.MaxInt32 {
			return nil, fmt.Errorf("fixed binary column %s is %d bytes wide, which parquet cannot store", f.Name, t.ByteWidth)
		}
		physical = parquet.Types.FixedLenByteArray
		length = int32(t.ByteWidth)
	case *arrow.Date32Type:
		physical = parquet.Types.Int32
		logical = schema.DateLogicalType{}
	case *arrow.TimestampType:
		// The writer copies the stored integers as they are, so the annotation must name their unit.
		unit := schema.TimeUnitMicros
		switch t.Unit {
		case arrow.Microsecond:
		case arrow.Nanosecond: // Iceberg timestamp_ns, timestamptz_ns
			unit = schema.TimeUnitNanos
		default:
			return nil, fmt.Errorf("timestamp column %s has unit %s; only micro- and nanoseconds are written", f.Name, t.Unit)
		}
		physical = parquet.Types.Int64
		logical = schema.NewTimestampLogicalType(t.TimeZone != "", unit)
	case *arrow.Time64Type: // Iceberg time
		if t.Unit != arrow.Microsecond {
			return nil, fmt.Errorf("time column %s has unit %s; only microseconds are written", f.Name, t.Unit)
		}
		physical = parquet.Types.Int64
		logical = schema.NewTimeLogicalType(false, schema.TimeUnitMicros)
	case *extensions.UUIDType: // Iceberg uuid
		physical = parquet.Types.FixedLenByteArray
		logical = schema.UUIDLogicalType{}
		length = 16
	case *arrow.Decimal128Type:
		logical = schema.NewDecimalLogicalType(t.Precision, t.Scale)
		switch {
		case t.Precision <= 9:
			physical = parquet.Types.Int32
		case t.Precision <= 18:
			physical = parquet.Types.Int64
		default:
			physical = parquet.Types.FixedLenByteArray
			length = types.DecimalBytes(t.Precision)
		}
	default:
		return nil, fmt.Errorf("column %s has Arrow type %s, which has no Parquet mapping", f.Name, f.Type)
	}

	if logical != nil {
		node, err := schema.NewPrimitiveNodeLogical(f.Name, repetition, logical, physical, int(length), id)
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", f.Name, err)
		}
		return node, nil
	}
	node, err := schema.NewPrimitiveNode(f.Name, repetition, physical, id, length)
	if err != nil {
		return nil, fmt.Errorf("column %s: %w", f.Name, err)
	}
	return node, nil
}

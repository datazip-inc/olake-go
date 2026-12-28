package parquet

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/internal/filewriter"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// blockPattern finds the {...} blocks of a partition template.
var blockPattern = regexp.MustCompile(constants.PartitionRegexParquet)

// nowColumn is the block column that stands for the row's _olake_timestamp.
const nowColumn = "now()"

// pathPartitioner computes each row's path from the template; filewriter.Split groups the rows
// by path, as for Iceberg. Paths match what earlier versions wrote, byte for byte; the template is
// parsed once, in OpenTable. Read-only after newPathPartitioner, so every Writer of the table
// shares it.
type pathPartitioner struct {
	basePath string      // <database>/<table>: the path of every row when the template is empty
	template string      // settings.PartitionRegex: the text between blocks is kept
	literals []string    // the template's text around the blocks: len(blocks)+1 pieces
	blocks   []pathBlock // each {...} block, parsed, in order
}

// pathBlock is one parsed block. Each part is TrimSpace(Trim(x, "'")), so {col, 'fallback', DD}
// keeps the quote after the space: the default is 'fallback, as earlier versions rendered it.
type pathBlock struct {
	column       string // the record column the block reads; "" → none, the default
	defaultValue string // the default; "" → "default_" + the column as written
	granularity  string
	empty        bool // fewer than three parts: the block renders as ""
}

// newPathPartitioner parses the template once. Each block reads the column the pipeline resolved
// for it, at the same position of settings.Partition: both find the blocks with constants.PartitionRegexParquet.
func newPathPartitioner(basePath string, settings destination.TableSettings) *pathPartitioner {
	result := &pathPartitioner{basePath: basePath, template: settings.PartitionRegex}
	if result.template == "" {
		return result
	}
	textStart := 0
	for blockIndex, bounds := range blockPattern.FindAllStringIndex(result.template, -1) {
		result.literals = append(result.literals, result.template[textStart:bounds[0]])
		var field destination.PartitionField
		if blockIndex < len(settings.Partition) {
			field = settings.Partition[blockIndex]
		}
		result.blocks = append(result.blocks, parseBlock(result.template[bounds[0]:bounds[1]], field))
		textStart = bounds[1]
	}
	result.literals = append(result.literals, result.template[textStart:])
	return result
}

// parseBlock parses one match the way earlier versions did, so paths don't change. field is the
// pipeline's parse of it.
func parseBlock(match string, field destination.PartitionField) pathBlock {
	trimmed := strings.Trim(match, "{}")
	regexVarBlock := strings.Split(trimmed, ",")
	if len(regexVarBlock) < 3 {
		return pathBlock{empty: true}
	}

	columnName := strings.TrimSpace(strings.Trim(regexVarBlock[0], `'`))
	defaultValue := strings.TrimSpace(strings.Trim(regexVarBlock[1], `'`))
	granularity := strings.TrimSpace(strings.Trim(regexVarBlock[2], `'`))
	if defaultValue == "" {
		defaultValue = fmt.Sprintf("default_%s", columnName)
	}
	block := pathBlock{defaultValue: defaultValue, granularity: granularity}
	switch columnName {
	case nowColumn:
		block.column = constants.OlakeTimestamp // the row's _olake_timestamp
	case field.Source:
		block.column = field.Column // the destination name, from the stream's ResolveColumnName
	}
	// Otherwise the two parses trim differently ({"col", …} or { 'col', …}): earlier versions
	// looked up the name with its quotes, found nothing and used the default; no column does the
	// same.
	return block
}

// Split groups the record's rows by their partition path (filewriter.Split): each path's rows in source
// order, paths in first-seen order. The caller releases every slice's record (filewriter.ReleaseSlices).
// A record with no rows has no slice.
func (p *pathPartitioner) Split(ctx context.Context, record arrow.RecordBatch) ([]filewriter.Slice, error) {
	if record.NumRows() == 0 {
		return nil, nil
	}
	if p.template == "" {
		record.Retain()
		return []filewriter.Slice{{Partition: filewriter.Partition{Key: p.basePath, Path: "."}, Record: record}}, nil
	}
	return filewriter.Split(ctx, record, p.newRenderer(record))
}

// join puts the blocks' text into the template, then under the table path. An empty result is the
// table path.
func (p *pathPartitioner) join(texts []string) string {
	var builder strings.Builder
	builder.WriteString(p.literals[0])
	for blockIndex, text := range texts {
		builder.WriteString(text)
		builder.WriteString(p.literals[blockIndex+1])
	}
	result := builder.String()
	if result == "" {
		// use default for invalid partitions
		return p.basePath
	}
	return filepath.Join(p.basePath, strings.TrimSuffix(result, "/"))
}

// partition names a partition path for the FileWriter: Key is the full path, Path is the folder
// relative to the table path, which is where the files go in a unit's temp folder and under the
// staging prefix.
func (p *pathPartitioner) partition(fullPath string) (filewriter.Partition, error) {
	relativeDir, err := filepath.Rel(p.basePath, fullPath)
	if err != nil {
		return filewriter.Partition{}, fmt.Errorf("failed to get relative parquet partition path: %s", err)
	}
	return filewriter.Partition{Key: fullPath, Path: relativeDir}, nil
}

// renderer renders each block of one record's rows. It remembers each block's last value and
// text, so a run of equal values renders once.
type renderer struct {
	partitioner *pathPartitioner
	columns     []arrow.Array // per block, the record column it reads; nil → none
	texts       []string      // per block, the current row's text
	lastValues  []any         // per block, the value last rendered
	known       []bool        // per block, last holds a comparable value
}

func (p *pathPartitioner) newRenderer(record arrow.RecordBatch) *renderer {
	result := &renderer{
		partitioner: p,
		columns:     make([]arrow.Array, len(p.blocks)),
		texts:       make([]string, len(p.blocks)),
		lastValues:  make([]any, len(p.blocks)),
		known:       make([]bool, len(p.blocks)),
	}
	schema := record.Schema()
	for blockIndex, block := range p.blocks {
		if found := schema.FieldIndices(block.column); block.column != "" && len(found) > 0 {
			result.columns[blockIndex] = record.Column(found[0])
		}
	}
	return result
}

// render puts row's text for every block into r.texts and reports whether all of them equal the
// previous row's.
func (r *renderer) render(row int) (same bool) {
	same = true
	for blockIndex := range r.partitioner.blocks {
		text := r.renderBlock(blockIndex, row)
		if text != r.texts[blockIndex] {
			same = false
			r.texts[blockIndex] = text
		}
	}
	return same && row > 0
}

// Key is row's partition path for filewriter.Split; same when every block renders as the previous
// row's, so the path is not built.
func (r *renderer) Key(buffer []byte, row int) ([]byte, bool) {
	if r.render(row) {
		return buffer, true
	}
	return append(buffer, r.partitioner.join(r.texts)...), false
}

// Partition names the partition of a path for the FileWriter.
func (r *renderer) Partition(_ int, path string) (filewriter.Partition, error) {
	return r.partitioner.partition(path)
}

func (r *renderer) renderBlock(blockIndex, row int) string {
	block := &r.partitioner.blocks[blockIndex]
	if block.empty {
		return ""
	}
	// A missing column or a null → the default.
	column := r.columns[blockIndex]
	if column == nil || column.IsNull(row) {
		r.known[blockIndex] = false
		return block.defaultValue
	}
	value := valueAt(column, row)
	if r.known[blockIndex] && r.lastValues[blockIndex] == value {
		return r.texts[blockIndex]
	}
	text := block.render(value)
	_, isBytes := value.([]byte) // a slice can't be compared: never remembered
	r.lastValues[blockIndex], r.known[blockIndex] = value, !isBytes
	return text
}

// render renders a value as earlier versions did: in UTC, when the value converts to a timestamp,
// HH, DD, WW (ISO week) and MM as two digits and YYYY as the year; otherwise the value as it is.
// Bytes → base64, then URL-escaped; any other value → %v.
func (b *pathBlock) render(value any) string {
	if b.granularity != "" {
		timestampInterface, err := typeutils.ReformatValue(types.Timestamp, value)
		if err == nil {
			timestamp, converted := timestampInterface.(time.Time)
			if converted {
				switch b.granularity {
				case "HH":
					value = fmt.Sprintf("%02d", timestamp.UTC().Hour())
				case "DD":
					value = fmt.Sprintf("%02d", timestamp.UTC().Day())
				case "WW":
					_, week := timestamp.UTC().ISOWeek()
					value = fmt.Sprintf("%02d", week)
				case "MM":
					value = fmt.Sprintf("%02d", int(timestamp.UTC().Month()))
				case "YYYY":
					value = timestamp.UTC().Year()
				}
			}
		} else {
			logger.Debugf("failed to convert value to timestamp: %s", err)
		}
	}
	if raw, isBytes := value.([]byte); isBytes {
		return url.QueryEscape(base64.StdEncoding.EncodeToString(raw))
	}
	return fmt.Sprintf("%v", value)
}

// valueAt is the Go value the path template renders for one row of a column of an Arrow type convert
// builds (pipeline/types.go). A timestamp is microseconds in UTC, as convert stored it; earlier
// versions kept nanoseconds and the source location, so a block without granularity prints it
// differently. A decimal is its exact text, as typeutils.Decimal's %v; never a timestamp, as a
// decimal's text never starts with YYYY-MM-DD.
func valueAt(column arrow.Array, row int) any {
	switch typed := column.(type) {
	case *array.Boolean:
		return typed.Value(row)
	case *array.Int32:
		return typed.Value(row)
	case *array.Int64:
		return typed.Value(row)
	case *array.Float32:
		return typed.Value(row)
	case *array.Float64:
		return typed.Value(row)
	case *array.String:
		return typed.Value(row)
	case *array.Binary:
		return typed.Value(row)
	case *array.FixedSizeBinary:
		return typed.Value(row)
	case *array.Timestamp:
		return typed.Value(row).ToTime(typed.DataType().(*arrow.TimestampType).Unit)
	case *array.Date32:
		return typed.Value(row).ToTime() // midnight UTC, printed as earlier versions printed a date
	case *array.Decimal128:
		return typeutils.DecimalText(typed.Value(row), typed.DataType().(*arrow.Decimal128Type).Scale)
	}
	return column.ValueStr(row)
}

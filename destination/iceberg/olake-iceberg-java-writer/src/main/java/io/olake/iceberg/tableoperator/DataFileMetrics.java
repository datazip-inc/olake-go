package io.olake.iceberg.tableoperator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.Type;

import io.olake.iceberg.tableIndex.RowReader;

/**
 * Iceberg metrics of a Parquet data file written by Go: read from its footer, plus the NaN counts Go
 * took while writing.
 *
 * <p>The footer has no NaN count and its min/max leave NaN out. Without the counts an engine takes
 * the bounds as covering every row, and a DELETE drops whole files that still hold NaN rows.
 * Iceberg's own writer counts NaN the same way, while it writes.
 *
 * <p>Also works around an Iceberg Java bug: https://github.com/apache/iceberg/issues/19236. A row
 * group with a null count but no min/max is ignored when the file's bounds are computed, so readers
 * skip the file for values it holds. Go files hit it because arrow-go leaves out a min/max over 4 KB
 * but still writes the null count. Here such a column gets no bounds; its counts are kept.
 *
 * <p>TODO: remove the bounds workaround (fieldsMissingMinMax) once we use an Iceberg release with the
 * fix (https://github.com/apache/iceberg/pull/19537). The NaN counts stay.
 */
final class DataFileMetrics {

  private DataFileMetrics() {
  }

  /** nanCounts: NaN values per float and double column, by field ID. */
  static Metrics read(InputFile file, MetricsConfig config, Map<Integer, Long> nanCounts) throws IOException {
    try (ParquetFileReader reader = ParquetFileReader.open(new RowReader.ParquetInput(file),
        ParquetReadOptions.builder().build())) {
      return fromFooter(reader.getFooter(), config, nanCounts);
    }
  }

  static Metrics fromFooter(ParquetMetadata footer, MetricsConfig config, Map<Integer, Long> nanCounts) {
    Metrics metrics = ParquetUtil.footerMetrics(footer, Stream.empty(), config);
    Map<Integer, Long> nans = new HashMap<>(nanCounts);
    nans.keySet().retainAll(metrics.valueCounts().keySet()); // only columns the table keeps counts for
    Set<Integer> unbounded = fieldsMissingMinMax(footer);
    return new Metrics(metrics.recordCount(), metrics.columnSizes(), metrics.valueCounts(),
        metrics.nullValueCounts(), nans,
        without(metrics.lowerBounds(), unbounded), without(metrics.upperBounds(), unbounded));
  }

  /** Field IDs of the columns with a row group that holds values but has no min/max. */
  private static Set<Integer> fieldsMissingMinMax(ParquetMetadata footer) {
    Set<Integer> fields = new HashSet<>();
    for (BlockMetaData rowGroup : footer.getBlocks()) {
      for (ColumnChunkMetaData column : rowGroup.getColumns()) {
        Statistics<?> stats = column.getStatistics();
        boolean allNull = stats != null && stats.getNumNulls() == column.getValueCount();
        Type.ID id = column.getPrimitiveType().getId();
        if (id != null && !allNull && (stats == null || !stats.hasNonNullValue())) {
          fields.add(id.intValue());
        }
      }
    }
    return fields;
  }

  private static Map<Integer, ByteBuffer> without(Map<Integer, ByteBuffer> bounds, Set<Integer> fields) {
    if (bounds == null) {
      return null;
    }
    Map<Integer, ByteBuffer> kept = new HashMap<>(bounds);
    kept.keySet().removeAll(fields);
    return kept;
  }
}

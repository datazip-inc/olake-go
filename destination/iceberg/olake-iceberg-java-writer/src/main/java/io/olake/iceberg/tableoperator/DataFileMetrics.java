package io.olake.iceberg.tableoperator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.Type;

import com.google.protobuf.ByteString;

/**
 * Iceberg metrics of a Parquet file written by Go: read from the footer Go sends, plus, for a data
 * file, the NaN counts Go took while writing.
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
public final class DataFileMetrics {

  private DataFileMetrics() {
  }

  /**
   * The metrics in a footer as Go wrote it (thrift FileMetaData), without NaN counts. A position
   * delete file, known by its file_path field ID, keeps full file_path bounds: when both name the
   * same data file, the delete covers only that file. Without them it covers the whole partition.
   */
  public static Metrics parse(ByteString footer, Table table) throws IOException {
    ParquetMetadata meta = new ParquetMetadataConverter()
        .readParquetMetadata(footer.newInput(), ParquetMetadataConverter.NO_FILTER);
    MetricsConfig config = isPositionDelete(meta)
        ? MetricsConfig.forPositionDelete(table)
        : everyColumn(table);
    return fromFooter(meta, config, Map.of());
  }

  /**
   * Iceberg's config for the table, for every column. By default Iceberg keeps metrics for the first
   * 100 columns only, so a filter on a later one opens every file. A limit set on the table is kept.
   */
  private static MetricsConfig everyColumn(Table table) {
    if (table.properties().containsKey(TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS)) {
      return MetricsConfig.forTable(table);
    }
    Map<String, String> properties = new HashMap<>(table.properties());
    properties.put(TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS, String.valueOf(Integer.MAX_VALUE));
    return MetricsConfig.forTable(new BaseTable(((HasTableOperations) table).operations(), table.name()) {
      @Override
      public Map<String, String> properties() {
        return properties;
      }
    });
  }

  static Metrics fromFooter(ParquetMetadata footer, MetricsConfig config, Map<Integer, Long> nanCounts) {
    Metrics metrics = ParquetUtil.footerMetrics(footer, Stream.empty(), config);
    Set<Integer> unbounded = fieldsMissingMinMax(footer);
    return withNaNCounts(new Metrics(metrics.recordCount(), metrics.columnSizes(), metrics.valueCounts(),
        metrics.nullValueCounts(), metrics.nanValueCounts(),
        without(metrics.lowerBounds(), unbounded), without(metrics.upperBounds(), unbounded)), nanCounts);
  }

  /** metrics with nanCounts, the NaN values per float and double column, by field ID. */
  public static Metrics withNaNCounts(Metrics metrics, Map<Integer, Long> nanCounts) {
    Map<Integer, Long> nans = new HashMap<>(nanCounts);
    nans.keySet().retainAll(metrics.valueCounts().keySet()); // only columns the table keeps counts for
    return new Metrics(metrics.recordCount(), metrics.columnSizes(), metrics.valueCounts(),
        metrics.nullValueCounts(), nans, metrics.lowerBounds(), metrics.upperBounds());
  }

  private static boolean isPositionDelete(ParquetMetadata footer) {
    Type.ID filePath = new Type.ID(MetadataColumns.DELETE_FILE_PATH.fieldId());
    return footer.getFileMetaData().getSchema().getFields().stream()
        .anyMatch(field -> filePath.equals(field.getId()));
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

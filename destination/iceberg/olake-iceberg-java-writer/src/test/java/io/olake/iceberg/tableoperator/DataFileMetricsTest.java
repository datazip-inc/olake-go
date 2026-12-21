package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.StrictMetricsEvaluator;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types.MessageTypeBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** File bounds must cover every row group, or readers skip files that hold matching rows. */
class DataFileMetricsTest {

    private static final int DOC = 1;
    private static final int NAME = 2;
    private static final long ROWS = 10;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(DOC, "doc", Types.StringType.get()),
            Types.NestedField.optional(NAME, "name", Types.StringType.get()));

    @Test
    @DisplayName("a row group with values but no min/max drops that column's bounds only")
    void dropsBoundsOfColumnMissingMinMax() {
        // The second row group is what arrow-go writes when doc's min or max is over 4 KB.
        Metrics metrics = metrics(
                rowGroup(stats("doc", 0, "b", "c"), stats("name", 0, "a", "f")),
                rowGroup(stats("doc", 0, null, null), stats("name", 0, "g", "z")));

        assertFalse(metrics.lowerBounds().containsKey(DOC));
        assertFalse(metrics.upperBounds().containsKey(DOC));
        assertEquals(2 * ROWS, metrics.valueCounts().get(DOC));
        assertEquals(0L, metrics.nullValueCounts().get(DOC));
        assertEquals("a", bound(metrics.lowerBounds(), NAME));
        assertEquals("z", bound(metrics.upperBounds(), NAME));
        assertTrue(mayHold(metrics, "doc", "zz"), "the file must be read: row group 2 may hold zz");
    }

    @Test
    @DisplayName("an all-null row group keeps the bounds of the others")
    void keepsBoundsWithAllNullRowGroup() {
        Metrics metrics = metrics(
                rowGroup(stats("doc", 0, "b", "c"), stats("name", 0, "a", "f")),
                rowGroup(stats("doc", ROWS, null, null), stats("name", 0, "g", "z")));

        assertEquals("b", bound(metrics.lowerBounds(), DOC));
        assertEquals("c", bound(metrics.upperBounds(), DOC));
        assertEquals(ROWS, metrics.nullValueCounts().get(DOC));
        assertFalse(mayHold(metrics, "doc", "zz"));
    }

    // The footer of a column holding 1 to 99 and some NaN: min/max leave NaN out, nothing counts it.
    @Test
    @DisplayName("NaN counts stop a delete from dropping a file that also holds NaN rows")
    void nanCountsKeepFileFromWholeDelete() {
        PrimitiveType type = org.apache.parquet.schema.Types.optional(PrimitiveTypeName.DOUBLE).id(1).named("f");
        Statistics<?> stats = Statistics.getBuilderForReading(type).withNumNulls(0)
                .withMin(BytesUtils.longToBytes(Double.doubleToLongBits(1)))
                .withMax(BytesUtils.longToBytes(Double.doubleToLongBits(99))).build();
        ParquetMetadata footer = new ParquetMetadata(
                new FileMetaData(new MessageType("table", type), Map.of(), "test"),
                List.of(rowGroup(ColumnChunkMetaData.get(ColumnPath.get("f"), type, CompressionCodecName.ZSTD, null,
                        Set.of(Encoding.PLAIN), stats, 4, 0, ROWS, 100, 100))));

        // Field 9 is a column the footer does not have: its count is not registered.
        Metrics counted = DataFileMetrics.fromFooter(footer, MetricsConfig.getDefault(), Map.of(1, 2L, 9, 0L));
        assertEquals(Map.of(1, 2L), counted.nanValueCounts());
        assertTrue(counted.upperBounds().containsKey(1), "the bounds stay");
        assertFalse(dropsWholeFile(counted), "the NaN rows don't match f < 1000");

        Metrics noNaN = DataFileMetrics.fromFooter(footer, MetricsConfig.getDefault(), Map.of(1, 0L));
        assertTrue(dropsWholeFile(noNaN), "every row matches");
    }

    /** Whether DELETE WHERE f < 1000 may remove the file without reading it. */
    private static boolean dropsWholeFile(Metrics metrics) {
        Schema schema = new Schema(Types.NestedField.optional(1, "f", Types.DoubleType.get()));
        return new StrictMetricsEvaluator(schema, Expressions.lessThan("f", 1000.0)).eval(dataFile(metrics));
    }

    private static Metrics metrics(BlockMetaData... rowGroups) {
        MessageTypeBuilder schema = org.apache.parquet.schema.Types.buildMessage();
        MessageType type = schema.addFields(column("doc"), column("name")).named("table");
        return DataFileMetrics.fromFooter(
                new ParquetMetadata(new FileMetaData(type, Map.of(), "test"), List.of(rowGroups)),
                MetricsConfig.getDefault(), Map.of());
    }

    private static PrimitiveType column(String name) {
        return org.apache.parquet.schema.Types.optional(PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType()).id(name.equals("doc") ? DOC : NAME).named(name);
    }

    private static BlockMetaData rowGroup(ColumnChunkMetaData... columns) {
        BlockMetaData rowGroup = new BlockMetaData();
        rowGroup.setRowCount(ROWS);
        for (ColumnChunkMetaData column : columns) {
            rowGroup.addColumn(column);
        }
        return rowGroup;
    }

    /** A column chunk of ROWS values; null min and max: the statistics hold the null count only. */
    private static ColumnChunkMetaData stats(String name, long nulls, String min, String max) {
        PrimitiveType type = column(name);
        Statistics.Builder stats = Statistics.getBuilderForReading(type).withNumNulls(nulls);
        if (min != null) {
            stats.withMin(min.getBytes()).withMax(max.getBytes());
        }
        return ColumnChunkMetaData.get(ColumnPath.get(name), type, CompressionCodecName.ZSTD, null,
                Set.of(Encoding.PLAIN), stats.build(), 4, 0, ROWS, 100, 100);
    }

    private static String bound(Map<Integer, java.nio.ByteBuffer> bounds, int field) {
        return Conversions.fromByteBuffer(Types.StringType.get(), bounds.get(field)).toString();
    }

    private static boolean mayHold(Metrics metrics, String column, String value) {
        return new InclusiveMetricsEvaluator(SCHEMA, Expressions.equal(column, value)).eval(dataFile(metrics));
    }

    private static DataFile dataFile(Metrics metrics) {
        return DataFiles.builder(PartitionSpec.unpartitioned()).withPath("file.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withMetrics(metrics).build();
    }
}

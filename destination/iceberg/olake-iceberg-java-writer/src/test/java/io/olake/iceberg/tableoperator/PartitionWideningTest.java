package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload.FileMetadata.PartitionValue;

/**
 * A file opened before its partition column was widened carries the narrower value Go
 * computed (int32, float32); the commit must accept it against the widened spec.
 */
class PartitionWideningTest {

    private static final IcebergTableOperator OPERATOR = new IcebergTableOperator(false);

    /** A table partitioned by identity on n and f, created narrow and then widened. */
    private static Table widenedTable() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("db"));
        Schema schema = new Schema(
                Types.NestedField.optional(1, "n", Types.IntegerType.get()),
                Types.NestedField.optional(2, "f", Types.FloatType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("n").identity("f").build();
        Table table = catalog.createTable(TableIdentifier.of("db", "widen"), schema, spec);
        table.updateSchema()
                .updateColumn("n", Types.LongType.get())
                .updateColumn("f", Types.DoubleType.get())
                .commit();
        table.refresh();
        return table;
    }

    @Test
    @DisplayName("int and float values are widened to the spec's long and double")
    void widensNarrowValues() {
        Table table = widenedTable();
        PartitionData data = OPERATOR.partitionDataFromTypedValues(table.spec(), List.of(
                PartitionValue.newBuilder().setIntValue(5).build(),
                PartitionValue.newBuilder().setFloatValue(1.5f).build()));

        assertEquals(5L, data.get(0, Long.class));
        assertEquals(1.5d, data.get(1, Double.class));

        // The check that refused the commit before the fix: DataFiles copies the partition
        // against the spec's types.
        DataFile file = DataFiles.builder(table.spec())
                .withPath("s3://bucket/db/widen/data/f1.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .withPartition(data)
                .build();
        table.newAppend().appendFile(file).commit();
        assertEquals("1", table.currentSnapshot().summary().get("added-data-files"));
    }

    @Test
    @DisplayName("values already of the spec's type, and nulls, pass unchanged")
    void keepsMatchingValues() {
        Table table = widenedTable();
        PartitionData data = OPERATOR.partitionDataFromTypedValues(table.spec(), List.of(
                PartitionValue.newBuilder().setLongValue(5_000_000_000L).build(),
                PartitionValue.newBuilder().build()));

        assertEquals(5_000_000_000L, data.get(0, Long.class));
        assertNull(data.get(1, Double.class));
    }

    @Test
    @DisplayName("only int to long and float to double are converted")
    void convertsOnlyIcebergWidenings() {
        assertEquals(7, IcebergTableOperator.widenToFieldType(7, Types.IntegerType.get()));
        assertEquals(7L, IcebergTableOperator.widenToFieldType(7, Types.LongType.get()));
        assertEquals(2.5d, IcebergTableOperator.widenToFieldType(2.5f, Types.DoubleType.get()));
        assertEquals("7", IcebergTableOperator.widenToFieldType("7", Types.LongType.get()));
    }
}

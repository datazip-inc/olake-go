package io.olake.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Types;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload;
import io.olake.iceberg.tableoperator.IcebergTableOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * IcebergUtil.evolvePartitionSpec and the spec comparison it relies on.
 */
class PartitionEvolutionTest {
    private static final Schema SCHEMA = new Schema(List.of(
            Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
            Types.NestedField.optional(2, "id", Types.LongType.get()),
            Types.NestedField.optional(3, "created_at", Types.TimestampType.withZone())), Set.of(1));

    @TempDir
    Path dir;

    private Table createTable(PartitionSpec spec) {
        return new HadoopTables(new Configuration()).create(SCHEMA, spec, Map.of("format-version", "2"),
                dir.resolve("t").toString());
    }

    private static List<Map<String, String>> fields(String... fieldTransformPairs) {
        List<Map<String, String>> out = new ArrayList<>();
        for (int i = 0; i < fieldTransformPairs.length; i += 2) {
            out.add(Map.of("field", fieldTransformPairs[i], "transform", fieldTransformPairs[i + 1]));
        }
        return out;
    }

    @Test
    void matchingSpecIsANoOp() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").bucket("id", 8).build());

        assertFalse(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("id", "BUCKET[ 8 ]", "created_at", "day")));
        assertEquals(0, table.spec().specId());
    }

    @Test
    void changesTransformAndAddsField() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        List<Map<String, String>> desired = fields("created_at", "month", "id", "bucket[8]");

        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, desired));

        assertEquals(1, table.spec().specId());
        assertEquals(2, table.specs().size(), "the old spec stays in the table's history");
        assertTrue(IcebergUtil.specMatches(table.spec(), table.schema(), desired));
        // a second writer thread asking for the same spec finds it already evolved
        assertFalse(IcebergUtil.evolvePartitionSpec(table, SCHEMA, desired));
        assertEquals(1, table.spec().specId());
    }

    @Test
    void changesBucketCount() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).bucket("id", 16).build());
        List<Map<String, String>> desired = fields("id", "bucket[32]");

        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, desired));

        assertEquals(List.of(Map.of("field", "id", "transform", "bucket[32]")),
                IcebergUtil.partitionFields(table.spec(), table.schema()));
    }

    @Test
    void removesEveryField() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").identity("id").build());

        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields()));

        assertTrue(table.spec().isUnpartitioned());
    }

    @Test
    void addsMissingPartitionColumnFromRequestedSchema() {
        Table table = createTable(PartitionSpec.unpartitioned());
        Schema requested = new Schema(List.of(
                Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
                Types.NestedField.optional(2, "id", Types.LongType.get()),
                Types.NestedField.optional(3, "created_at", Types.TimestampType.withZone()),
                Types.NestedField.optional(4, "region", Types.StringType.get())), Set.of(1));

        assertTrue(IcebergUtil.evolvePartitionSpec(table, requested, fields("region", "identity")));

        assertNotNull(table.schema().findField("region"));
        assertEquals(List.of(Map.of("field", "region", "transform", "identity")),
                IcebergUtil.partitionFields(table.spec(), table.schema()));
    }

    @Test
    void refusesTableWithDeleteFiles() {
        Table table = createTable(PartitionSpec.unpartitioned());
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath(dir.resolve("deletes.parquet").toString())
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build()).commit();

        assertThrows(UnsupportedOperationException.class,
                () -> IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("id", "identity")));
        assertTrue(table.spec().isUnpartitioned());
    }

    @Test
    void recordsAppliedSpecId() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());

        assertFalse(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "day")));
        assertEquals("0", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));

        // partition_regex changed in OLake: evolves and records the new spec id
        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "month")));
        assertEquals("1", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void rejectsSpecChangedOutsideOlake() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        List<Map<String, String>> desired = fields("created_at", "day");
        IcebergUtil.evolvePartitionSpec(table, SCHEMA, desired);

        // another engine repartitions the table
        table.updateSpec().removeField("created_at_day").addField("id").commit();

        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> IcebergUtil.evolvePartitionSpec(table, SCHEMA, desired));
        assertTrue(e.getMessage().contains("changed outside OLake"), e.getMessage());
        table.refresh();
        assertEquals(1, table.spec().specId(), "the external spec is left in place");
        assertEquals("0", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void adoptsExternalSpecMatchingTheRegex() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "day"));
        table.updateSpec().addField("id").commit();

        // the user set partition_regex to the table's new partitioning
        assertFalse(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "day", "id", "identity")));
        assertEquals("1", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void evolvesTableWithoutRecordedSpecId() {
        // a table written by an OLake that did not record the spec id
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());

        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "month")));
        assertEquals("1", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void concurrentWriterThreadsEvolveOnce() throws Exception {
        createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        List<Map<String, String>> desired = fields("created_at", "month", "id", "bucket[8]");
        int threads = 4;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<Boolean>> results = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                // each writer thread loads its own handle, as each GET_OR_CREATE_TABLE does
                Table handle = new HadoopTables(new Configuration()).load(dir.resolve("t").toString());
                Callable<Boolean> evolve = () -> {
                    start.await();
                    return IcebergUtil.evolvePartitionSpec(handle, SCHEMA, desired);
                };
                results.add(pool.submit(evolve));
            }
            start.countDown();
            int committed = 0;
            for (Future<Boolean> result : results) {
                committed += result.get() ? 1 : 0;
            }
            assertEquals(1, committed, "exactly one thread commits the new spec");
        } finally {
            pool.shutdownNow();
        }

        Table table = new HadoopTables(new Configuration()).load(dir.resolve("t").toString());
        assertEquals(2, table.specs().size());
        assertTrue(IcebergUtil.specMatches(table.spec(), table.schema(), desired));
        assertEquals(String.valueOf(table.spec().specId()), table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void evolvingBackReusesTheOldSpecId() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "day"));
        IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "month"));

        IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "day"));

        // an engine that changes the spec and changes it back leaves nothing for OLake to detect
        assertEquals(0, table.spec().specId());
        assertEquals("0", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void ignoresInvalidRecordedSpecId() {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).day("created_at").build());
        table.updateProperties().set(IcebergUtil.PARTITION_SPEC_ID_PROP, "not-a-number").commit();

        assertTrue(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("created_at", "month")));
        assertEquals("1", table.properties().get(IcebergUtil.PARTITION_SPEC_ID_PROP));
    }

    @Test
    void matchingSpecIsAcceptedOnTableWithDeleteFiles() {
        Table table = createTable(PartitionSpec.unpartitioned());
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath(dir.resolve("deletes.parquet").toString())
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build()).commit();

        // a stream switched to append-only keeps writing when its regex already matches the table
        assertFalse(IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields()));
    }

    @Test
    void registersFileUnderTheSpecItWasWrittenFor() throws Exception {
        Table table = createTable(PartitionSpec.builderFor(SCHEMA).identity("id").build());
        PartitionSpec oldSpec = table.spec();
        // a file written for spec 0, registered after another thread evolved the table (2PC resume)
        String path = writeDataFile(table, oldSpec, 7L);
        IcebergUtil.evolvePartitionSpec(table, SCHEMA, fields("id", "bucket[8]"));
        assertEquals(1, table.spec().specId());

        IcebergTableOperator operator = new IcebergTableOperator(false);
        operator.registerDataFiles("t1", table, path, oldSpec.specId(),
                List.of(ArrowPayload.FileMetadata.PartitionValue.newBuilder().setLongValue(7L).build()));
        operator.commitThread("t1", "", table, null);

        table.refresh();
        List<DataFile> added = new ArrayList<>();
        table.currentSnapshot().addedDataFiles(table.io()).forEach(added::add);
        assertEquals(1, added.size());
        assertEquals(0, added.get(0).specId(), "the file keeps the spec its partition values were computed for");
        assertEquals(7L, (Long) added.get(0).partition().get(0, Long.class));
    }

    @Test
    void partitionValuesSkipVoidFieldsOfAFormatV1Spec() {
        Table table = new HadoopTables(new Configuration()).create(SCHEMA,
                PartitionSpec.builderFor(SCHEMA).identity("id").month("created_at").build(),
                Map.of("format-version", "1"), dir.resolve("v1").toString());
        // format v1 keeps a removed field in the spec as void(id)
        table.updateSpec().removeField("id").commit();
        PartitionSpec spec = table.spec();
        assertTrue(spec.fields().get(0).transform().isVoid());

        PartitionData data = new IcebergTableOperator(false).partitionDataFromTypedValues(spec,
                List.of(ArrowPayload.FileMetadata.PartitionValue.newBuilder().setIntValue(650).build()));

        assertNull(data.get(0, Object.class), "the void field takes no value");
        assertEquals(650, data.get(1, Integer.class), "the value goes to the first non-void field");
    }

    private String writeDataFile(Table table, PartitionSpec spec, long id) throws Exception {
        String path = dir.resolve("data-" + id + ".parquet").toString();
        Record record = GenericRecord.create(table.schema());
        record.setField("_olake_id", String.valueOf(id));
        record.setField("id", id);
        try (FileAppender<Record> appender = new GenericAppenderFactory(table.schema(), spec)
                .newAppender(table.io().newOutputFile(path), FileFormat.PARQUET)) {
            appender.add(record);
        }
        return path;
    }

    @Test
    void specMatchesIgnoresOrder() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("id", 8).month("created_at").build();

        assertTrue(IcebergUtil.specMatches(spec, SCHEMA, fields("created_at", "month", "id", "bucket[8]")));
        assertFalse(IcebergUtil.specMatches(spec, SCHEMA, fields("created_at", "day", "id", "bucket[8]")));
        assertFalse(IcebergUtil.specMatches(spec, SCHEMA, fields("created_at", "month")));
    }

    @Test
    void rejectsInvalidTransform() {
        assertThrows(IllegalArgumentException.class, () -> IcebergUtil.toTerm("id", "bucket[x]"));
        assertThrows(IllegalArgumentException.class, () -> IcebergUtil.toTerm("id", "bucket[0]"));
        assertThrows(IllegalArgumentException.class, () -> IcebergUtil.toTerm("id", "weekly"));
    }
}

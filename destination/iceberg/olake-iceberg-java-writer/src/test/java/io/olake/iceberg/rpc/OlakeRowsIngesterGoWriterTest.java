package io.olake.iceberg.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload;
import io.olake.iceberg.rpc.RecordIngest.IcebergField;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload;
import io.olake.iceberg.rpc.RecordIngest.PartitionSpecField;
import io.olake.iceberg.rpc.RecordIngest.RecordIngestResponse;
import io.olake.iceberg.rpc.RecordIngest.TableDescription;

/** GET_OR_CREATE_TABLE, EVOLVE_SCHEMA and CLOSE_SESSION as the Go writer sends them. */
class OlakeRowsIngesterGoWriterTest {
    private static final String THREAD = "unit-1";
    private static final IcebergPayload.DeleteMode EQ = IcebergPayload.DeleteMode.DELETE_MODE_EQUALITY;
    private static final IcebergPayload.DeleteMode POS = IcebergPayload.DeleteMode.DELETE_MODE_POSITION;
    private static final IcebergPayload.DeleteMode DV = IcebergPayload.DeleteMode.DELETE_MODE_DELETION_VECTOR;

    @TempDir
    File dir;

    private FakeGoWriter goWriter;

    @BeforeEach
    void setUp() {
        goWriter = new FakeGoWriter(dir);
    }

    private static int formatVersion(Table table) {
        return ((HasTableOperations) table).operations().current().formatVersion();
    }

    private static IcebergField field(List<IcebergField> fields, String name) {
        return fields.stream().filter(f -> f.getName().equals(name)).findFirst().orElseThrow();
    }

    private RecordIngestResponse evolve(String threadId, IcebergPayload.SchemaField... fields) {
        return goWriter.send(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.EVOLVE_SCHEMA)
                .setMetadata(IcebergPayload.Metadata.newBuilder()
                        .setThreadId(threadId)
                        .setSchemaOnly(true)
                        .addAllSchema(List.of(fields)))
                .build());
    }

    @Test
    @DisplayName("describe_table answers with the schema's field IDs, the spec, the write properties and the version")
    void describesTheTable() {
        goWriter.getOrCreateTable("setup", EQ, FakeGoWriter.fields("region", "string", "ts", "timestamptz"),
                FakeGoWriter.partition("region", "identity"), FakeGoWriter.partition("ts", "day"));
        goWriter.table().updateProperties()
                .set(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1048576")
                .set(TableProperties.PARQUET_COMPRESSION, "zstd")
                .set(TableProperties.PARQUET_COMPRESSION_LEVEL, "3")
                .commit();

        RecordIngestResponse response = goWriter.getOrCreateTable(THREAD, EQ,
                FakeGoWriter.fields("region", "string", "ts", "timestamptz"));

        Table table = goWriter.table();
        Schema schema = table.schema();
        assertEquals(schema.schemaId(), response.getTableSchema().getSchemaId());
        assertEquals(Set.copyOf(schema.identifierFieldIds()),
                Set.copyOf(response.getTableSchema().getIdentifierFieldIdsList()));
        IcebergField olakeId = field(response.getTableSchema().getFieldsList(), "_olake_id");
        assertEquals(schema.findField("_olake_id").fieldId(), olakeId.getId());
        assertEquals("string", olakeId.getType());
        assertTrue(olakeId.getRequired(), "an identifier field is required");
        assertEquals("timestamptz", field(response.getTableSchema().getFieldsList(), "ts").getType());

        TableDescription description = response.getTableDescription();
        assertEquals(2, description.getFormatVersion());
        assertTrue(description.getHasIdentifierFields());
        assertEquals(table.spec().specId(), description.getPartitionSpecId());
        List<PartitionSpecField> spec = description.getPartitionFieldsList();
        assertEquals(2, spec.size());
        assertEquals("region", spec.get(0).getSourceColumn());
        assertEquals(schema.findField("region").fieldId(), spec.get(0).getSourceId());
        assertEquals("identity", spec.get(0).getTransform());
        assertEquals("region", spec.get(0).getName());
        assertEquals("ts", spec.get(1).getSourceColumn());
        assertEquals("day", spec.get(1).getTransform());
        assertEquals("ts_day", spec.get(1).getName());
        assertEquals(table.spec().fields().get(1).fieldId(), spec.get(1).getFieldId());

        var properties = description.getWriteProperties();
        assertEquals(1048576, properties.getTargetFileSizeBytes());
        assertFalse(properties.hasDeleteTargetFileSizeBytes(), "a property the table leaves unset stays unset");
        assertEquals("zstd", properties.getParquetCompressionCodec());
        assertEquals(3, properties.getParquetCompressionLevel());
    }

    @Test
    @DisplayName("a new table is created at its mode's format version: v3 for deletion vectors, v2 otherwise")
    void createsAtTheModesFormatVersion() {
        goWriter.getOrCreateTable(THREAD, DV, FakeGoWriter.fields("name", "string"));
        assertEquals(3, formatVersion(goWriter.table()));

        FakeGoWriter other = new FakeGoWriter(dir);
        TableDescription description = other.getOrCreateTable(THREAD, POS, FakeGoWriter.fields("name", "string"))
                .getTableDescription();
        assertEquals(2, formatVersion(other.table()));
        assertEquals(2, description.getFormatVersion());
    }

    @Test
    @DisplayName("an existing v2 table opened under deletion vectors is upgraded to v3")
    void upgradesToV3ForDeletionVectors() {
        goWriter.getOrCreateTable("setup", EQ, FakeGoWriter.fields("name", "string"));

        TableDescription description = goWriter.getOrCreateTable(THREAD, DV, FakeGoWriter.fields("name", "string"))
                .getTableDescription();

        assertEquals(3, formatVersion(goWriter.table()));
        assertEquals(3, description.getFormatVersion());
    }

    @Test
    @DisplayName("equality or position mode on a v3 table is refused")
    void refusesPositionDeleteFilesOnV3() {
        goWriter.getOrCreateTable("setup", DV, FakeGoWriter.fields("name", "string"));

        for (IcebergPayload.DeleteMode mode : List.of(EQ, POS)) {
            String error = goWriter.sendExpectingAny(IcebergPayload.newBuilder()
                    .setType(IcebergPayload.PayloadType.GET_OR_CREATE_TABLE)
                    .setMetadata(FakeGoWriter.tableMetadata(THREAD, goWriter.tableName, mode,
                            FakeGoWriter.fields("name", "string")).setDescribeTable(true))
                    .build()).errorMessage();
            assertTrue(error.contains("forbids positional delete files"), error);
        }
    }

    @Test
    @DisplayName("schema_only adds new columns and widens narrower ones, and returns the schema with field IDs")
    void evolvesTheSchemaOnly() {
        goWriter.getOrCreateTable(THREAD, POS, FakeGoWriter.fields("name", "string", "age", "int", "score", "float"));
        Schema before = goWriter.table().schema();

        RecordIngestResponse response = evolve(THREAD,
                FakeGoWriter.field("email", "string"),
                FakeGoWriter.field("age", "long"),
                FakeGoWriter.field("score", "double"));

        Schema after = goWriter.table().schema();
        Types.NestedField email = after.findField("email");
        assertNotNull(email);
        assertTrue(email.isOptional(), "a new column is optional");
        assertEquals(Types.LongType.get(), after.findField("age").type());
        assertEquals(before.findField("age").fieldId(), after.findField("age").fieldId(), "a widened column keeps its ID");
        assertEquals(Types.DoubleType.get(), after.findField("score").type());
        assertEquals(before.identifierFieldIds(), after.identifierFieldIds(), "the table's key is kept");
        assertTrue(after.findField("_olake_id").isRequired());

        assertEquals(after.toString(), response.getResult());
        assertEquals(after.schemaId(), response.getTableSchema().getSchemaId());
        assertEquals(email.fieldId(), field(response.getTableSchema().getFieldsList(), "email").getId());
        assertEquals("long", field(response.getTableSchema().getFieldsList(), "age").getType());
        assertEquals(List.copyOf(after.identifierFieldIds()), response.getTableSchema().getIdentifierFieldIdsList());
    }

    // Go proposes only new or wider columns: setting identifier fields from that list would clear the key
    @Test
    @DisplayName("schema_only leaves identifier fields alone when the proposal lacks them")
    void keepsIdentifierFields() {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        Set<Integer> key = goWriter.table().schema().identifierFieldIds();

        evolve(THREAD, FakeGoWriter.field("email", "string"), FakeGoWriter.field("_olake_id", "string"));

        assertEquals(key, goWriter.table().schema().identifierFieldIds());
    }

    @Test
    @DisplayName("schema_only commits nothing when the table already holds the proposed columns")
    void skipsAChangeAlreadyApplied() {
        goWriter.getOrCreateTable(THREAD, POS, FakeGoWriter.fields("name", "string", "age", "long"));
        String before = ((HasTableOperations) goWriter.table()).operations().current().metadataFileLocation();

        RecordIngestResponse response = evolve(THREAD, FakeGoWriter.field("name", "string"), FakeGoWriter.field("age", "int"));

        assertEquals(before, ((HasTableOperations) goWriter.table()).operations().current().metadataFileLocation());
        assertEquals("long", field(response.getTableSchema().getFieldsList(), "age").getType());
    }

    @Test
    @DisplayName("schema_only refuses a change Iceberg does not allow")
    void refusesAnIncompatibleChange() {
        goWriter.getOrCreateTable(THREAD, POS, FakeGoWriter.fields("age", "long"));

        String error = goWriter.sendExpectingAny(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.EVOLVE_SCHEMA)
                .setMetadata(IcebergPayload.Metadata.newBuilder().setThreadId(THREAD).setSchemaOnly(true)
                        .addSchema(FakeGoWriter.field("age", "string")))
                .build()).errorMessage();

        assertTrue(error.contains("Cannot change column type"), error);
        assertEquals(Types.LongType.get(), goWriter.table().schema().findField("age").type());
    }

    @Test
    @DisplayName("a position delete file of one data file covers that file, not its whole partition")
    void positionDeleteFileCoversItsDataFile() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        String data = goWriter.uploadNew(THREAD, "data", goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x")));
        GenericRecord firstRow = GenericRecord.create(DeleteSchemaUtil.pathPosSchema());
        firstRow.setField("file_path", data);
        firstRow.setField("pos", 0L);
        String delete = goWriter.uploadNew(THREAD, "positionalDelete",
                goWriter.parquet(firstRow.struct().asSchema(), List.of(firstRow), 4096));
        goWriter.arrow(FakeGoWriter.commit(THREAD, "{}", null,
                file("data", data, 3), file("positionalDelete", delete, 1)));

        Table table = goWriter.table();
        DeleteFile committed = table.currentSnapshot().addedDeleteFiles(table.io()).iterator().next();
        assertEquals(data, ContentFileUtil.referencedDataFileLocation(committed));
    }

    @Test
    @DisplayName("the NaN counts sent with a data file reach the table's metadata")
    void registersNanCounts() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("price", "double"));
        String data = goWriter.uploadNew(THREAD, "data", goWriter.dataFile(goWriter.table(), 3, Map.of("price", Double.NaN)));
        int price = goWriter.table().schema().findField("price").fieldId();
        goWriter.arrow(FakeGoWriter.commit(THREAD, "{}", null,
                file("data", data, 3).toBuilder().putNanValueCounts(price, 3).build()));

        Table table = goWriter.table();
        DataFile committed = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
        assertEquals(Map.of(price, 3L), committed.nanValueCounts());
    }

    private static ArrowPayload.FileMetadata file(String type, String path, long rows) {
        return ArrowPayload.FileMetadata.newBuilder().setFileType(type).setFilePath(path).setRecordCount(rows).build();
    }

    @Test
    @DisplayName("CLOSE_SESSION removes the session; a later call on it fails")
    void closeSessionRemovesTheSession() throws Exception {
        goWriter.getOrCreateTable(THREAD, POS, FakeGoWriter.fields("name", "string"));
        String path = goWriter.uploadNew(THREAD, "data", goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x")));

        RecordIngestResponse closed = goWriter.send(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.CLOSE_SESSION)
                .setMetadata(IcebergPayload.Metadata.newBuilder().setThreadId(THREAD))
                .build());

        assertTrue(closed.getResult().contains("closed session " + THREAD));
        assertNull(goWriter.sessions.get(THREAD));
        assertTrue(goWriter.exists(path), "an uploaded file is never deleted on close");
        String error = goWriter.arrowExpectingAny(FakeGoWriter.commit(THREAD, "", null)).errorMessage();
        assertTrue(error.contains("No active arrow session"), error);
    }
}

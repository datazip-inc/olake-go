package io.olake.iceberg.rpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.protobuf.ByteString;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload;
import io.olake.iceberg.rpc.RecordIngest.IcebergField;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload;
import io.olake.iceberg.rpc.RecordIngest.PartitionSpecField;
import io.olake.iceberg.rpc.RecordIngest.RecordIngestResponse;
import io.olake.iceberg.rpc.RecordIngest.TableDescription;

/** GET_OR_CREATE_TABLE, EVOLVE_SCHEMA, UPLOAD_FILE and CLOSE_SESSION as the Go writer sends them. */
class OlakeRowsIngesterGoWriterTest {
    private static final String THREAD = "unit-1";
    private static final IcebergPayload.DeleteMode EQ = IcebergPayload.DeleteMode.DELETE_MODE_EQUALITY;
    private static final IcebergPayload.DeleteMode POS = IcebergPayload.DeleteMode.DELETE_MODE_POSITION;
    private static final IcebergPayload.DeleteMode DV = IcebergPayload.DeleteMode.DELETE_MODE_DELETION_VECTOR;

    @TempDir
    File dir;

    private final int uploadFilesBefore = uploadFiles();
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
    @DisplayName("an equality delete file is planned only for data files whose key range it touches")
    void equalityDeleteFileCoversItsKeyRange() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        String data = goWriter.uploadNew(THREAD, "data", goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x")));
        goWriter.arrow(FakeGoWriter.commit(THREAD, "{}", null, file("data", data, 3))); // keys id-0 to id-2
        commitEqualityDelete("other-1", "other-2");
        String touching = commitEqualityDelete("id-1", "other-3");

        Table table = goWriter.table();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            FileScanTask task = tasks.iterator().next();
            assertEquals(data, task.file().location());
            assertEquals(List.of(touching), task.deletes().stream().map(DeleteFile::location).toList());
        }
    }

    private String commitEqualityDelete(String... keys) throws Exception {
        Schema schema = goWriter.table().schema().select("_olake_id");
        List<Record> rows = new ArrayList<>();
        for (String key : keys) {
            GenericRecord row = GenericRecord.create(schema);
            row.setField("_olake_id", key);
            rows.add(row);
        }
        String path = goWriter.uploadNew(THREAD, "equalityDelete", goWriter.parquet(schema, rows, 4096));
        goWriter.arrow(FakeGoWriter.commit(THREAD, "{}", null, file("equalityDelete", path, keys.length)));
        return path;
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

    @Test
    @DisplayName("UPLOAD_FILE stores the file with its last part; the commit reads nothing back")
    void storesAFileWithItsLastPart() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        byte[] file = goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x"));
        String path = goWriter.filePath(THREAD);

        goWriter.arrow(FakeGoWriter.part(THREAD, path, ByteString.copyFrom(file, 0, 100), 0, ByteString.EMPTY));
        assertFalse(goWriter.exists(path));
        goWriter.arrow(FakeGoWriter.lastPart(THREAD, path, ByteString.copyFrom(file, 100, file.length - 100), file));

        InputFile stored = goWriter.table().io().newInputFile(path);
        try (InputStream in = stored.newStream()) {
            assertArrayEquals(file, in.readAllBytes());
        }
        Metrics want = ParquetUtil.fileMetrics(stored, MetricsConfig.forTable(goWriter.table()));
        goWriter.table().io().deleteFile(path); // a commit that opens the file would fail now
        goWriter.arrow(FakeGoWriter.commit(THREAD, "", null, ArrowPayload.FileMetadata.newBuilder()
                .setFileType("data").setFilePath(path).setRecordCount(3).build()));
        DataFile committed = goWriter.table().currentSnapshot().addedDataFiles(goWriter.table().io()).iterator().next();
        assertEquals(file.length, committed.fileSizeInBytes());
        assertEquals(want.recordCount(), committed.recordCount());
        assertEquals(want.valueCounts(), committed.valueCounts());
        assertEquals(want.nullValueCounts(), committed.nullValueCounts());
        assertEquals(want.lowerBounds(), committed.lowerBounds());
        assertEquals(want.upperBounds(), committed.upperBounds());
        goWriter.closeSession(THREAD);
    }

    @Test
    @DisplayName("A large file goes to the warehouse while it is written, and arrives unchanged")
    void storesALargeFile() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        byte[] footer = goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x"));
        String path = goWriter.filePath(THREAD);
        Random bytes = new Random(1);
        MessageDigest sent = MessageDigest.getInstance("SHA-256");
        byte[] part = new byte[1_000_000];
        for (int i = 0; i < 60; i++) {
            bytes.nextBytes(part);
            sent.update(part);
            goWriter.arrow(FakeGoWriter.part(THREAD, path, ByteString.copyFrom(part), 0, ByteString.EMPTY));
            assertEquals((i + 1) * 1_000_000 < FileUpload.LOCAL_BYTES ? 1 : 0, localFiles(), "part " + i);
        }
        ArrowPayload last = FakeGoWriter.lastPart(THREAD, path, ByteString.EMPTY, footer);
        goWriter.arrow(FakeGoWriter.part(THREAD, path, ByteString.EMPTY, 60_000_000,
                last.getMetadata().getFileUpload().getFooter()));

        MessageDigest stored = MessageDigest.getInstance("SHA-256");
        try (InputStream in = new DigestInputStream(goWriter.table().io().newInputFile(path).newStream(), stored)) {
            assertEquals(60_000_000, in.transferTo(OutputStream.nullOutputStream()));
        }
        assertArrayEquals(sent.digest(), stored.digest());
        assertEquals(0, localFiles());
        goWriter.closeSession(THREAD);
        assertTrue(goWriter.exists(path));
    }

    @Test
    @DisplayName("CLOSE_SESSION leaves nothing of the files that have no last part, and keeps the stored ones")
    void closeSessionDropsUnfinishedFiles() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        String stored = goWriter.uploadNew(THREAD, "data", goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x")));
        String small = goWriter.filePath(THREAD);
        goWriter.arrow(FakeGoWriter.part(THREAD, small, ByteString.copyFromUtf8("ab"), 0, ByteString.EMPTY));
        String large = goWriter.filePath(THREAD);
        for (int i = 0; i < 2; i++) {
            goWriter.arrow(FakeGoWriter.part(THREAD, large,
                    ByteString.copyFrom(new byte[(int) FileUpload.LOCAL_BYTES - 1]), 0, ByteString.EMPTY));
        }
        assertEquals(1, localFiles()); // small: large outgrew the local disk

        goWriter.closeSession(THREAD);

        assertFalse(goWriter.exists(small));
        assertFalse(goWriter.exists(large));
        assertTrue(goWriter.exists(stored));
        assertEquals(0, localFiles());
    }

    @Test
    @DisplayName("A last part that arrives twice is refused and the stored file stays")
    void refusesTheLastPartTwice() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        byte[] file = goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x"));
        String path = goWriter.filePath(THREAD);
        ArrowPayload last = FakeGoWriter.lastPart(THREAD, path, ByteString.copyFrom(file), file);
        goWriter.arrow(last);
        String error = goWriter.arrowExpectingAny(last).errorMessage();
        assertTrue(error.contains("The upload of " + path + " is closed"), error);
        goWriter.closeSession(THREAD);
        assertTrue(goWriter.exists(path));
    }

    /** How many files FileUpload holds on local disk, without those an earlier run left. */
    private int localFiles() {
        return uploadFiles() - uploadFilesBefore;
    }

    private static int uploadFiles() {
        return new File(System.getProperty("java.io.tmpdir"))
                .list((dir, name) -> name.startsWith("olake-upload-")).length;
    }

    @Test
    @DisplayName("UPLOAD_FILE refuses a file that misses bytes; it can't be committed and nothing of it stays")
    void refusesAFileOfAnotherSize() throws Exception {
        goWriter.getOrCreateTable(THREAD, EQ, FakeGoWriter.fields("name", "string"));
        byte[] file = goWriter.dataFile(goWriter.table(), 3, Map.of("name", "x"));
        String path = goWriter.filePath(THREAD);

        String error = goWriter.arrowExpectingAny(FakeGoWriter.lastPart(
                THREAD, path, ByteString.copyFrom(file, 10, file.length - 10), file)).errorMessage();
        assertTrue(error.contains(String.format("Received %d of the %d bytes of %s",
                file.length - 10, file.length, path)), error);

        error = goWriter.arrowExpectingAny(FakeGoWriter.commit(THREAD, "", null, ArrowPayload.FileMetadata.newBuilder()
                .setFileType("data").setFilePath(path).setRecordCount(3).build())).errorMessage();
        assertTrue(error.contains("never finished"), error);
        goWriter.closeSession(THREAD);
        assertFalse(goWriter.exists(path));
        assertEquals(0, localFiles());
    }
}

package io.olake.iceberg.rpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileAppender;

import com.google.protobuf.ByteString;

import io.grpc.stub.StreamObserver;
import io.olake.iceberg.rpc.RecordIngest.ArrowIngestResponse;
import io.olake.iceberg.rpc.RecordIngest.ArrowPayload;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload;
import io.olake.iceberg.rpc.RecordIngest.RecordIngestResponse;

/**
 * Plays the Go writer against the real row and Arrow services: one sessions map, an in-memory
 * catalog, requests built the way Go builds them, and real Parquet files to upload and commit.
 */
final class FakeGoWriter {
    static final String NAMESPACE = "db";

    final InMemoryCatalog catalog = new InMemoryCatalog();
    final ConcurrentMap<String, IcebergSession> sessions = new ConcurrentHashMap<>();
    final OlakeRowsIngester rows;
    final OlakeArrowIngester arrow;
    final String tableName = "t_" + UUID.randomUUID().toString().replace("-", "");
    private final File scratch;

    FakeGoWriter(File scratch) {
        this.scratch = scratch;
        catalog.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "/warehouse-" + UUID.randomUUID()));
        rows = new OlakeRowsIngester(catalog, sessions);
        arrow = new OlakeArrowIngester(sessions);
    }

    Table table() {
        return catalog.loadTable(TableIdentifier.of(NAMESPACE, tableName));
    }

    /** Whether a file is in the warehouse; the in-memory FileIO throws on opening a missing file. */
    boolean exists(String path) {
        return ((InMemoryFileIO) table().io()).fileExists(path);
    }

    /** The schema a stream starts with: _olake_id, _op_type, plus the given columns. */
    static List<IcebergPayload.SchemaField> fields(String... nameTypePairs) {
        List<IcebergPayload.SchemaField> fields = new ArrayList<>();
        fields.add(field("_olake_id", "string"));
        fields.add(field("_op_type", "string"));
        for (int i = 0; i < nameTypePairs.length; i += 2) {
            fields.add(field(nameTypePairs[i], nameTypePairs[i + 1]));
        }
        return fields;
    }

    static IcebergPayload.SchemaField field(String name, String type) {
        return IcebergPayload.SchemaField.newBuilder().setKey(name).setIceType(type).build();
    }

    static IcebergPayload.Metadata.Builder tableMetadata(String threadId, String table,
            IcebergPayload.DeleteMode mode, List<IcebergPayload.SchemaField> schema) {
        return IcebergPayload.Metadata.newBuilder()
                .setThreadId(threadId)
                .setDestTableName(table)
                .setNamespace(NAMESPACE)
                .setIdentifierField("_olake_id")
                .setDeclareIdentifierFields(true)
                .setDeleteMode(mode)
                .addAllSchema(schema);
    }

    RecordIngestResponse getOrCreateTable(String threadId, IcebergPayload.DeleteMode mode,
            List<IcebergPayload.SchemaField> schema, IcebergPayload.PartitionField... partitionFields) {
        return send(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.GET_OR_CREATE_TABLE)
                .setMetadata(tableMetadata(threadId, tableName, mode, schema)
                        .setDescribeTable(true)
                        .addAllPartitionFields(Arrays.asList(partitionFields)))
                .build());
    }

    static IcebergPayload.PartitionField partition(String field, String transform) {
        return IcebergPayload.PartitionField.newBuilder().setField(field).setTransform(transform).build();
    }

    RecordIngestResponse send(IcebergPayload request) {
        Responses<RecordIngestResponse> responses = new Responses<>();
        rows.sendRecords(request, responses);
        return responses.single();
    }

    Responses<RecordIngestResponse> sendExpectingAny(IcebergPayload request) {
        Responses<RecordIngestResponse> responses = new Responses<>();
        rows.sendRecords(request, responses);
        return responses;
    }

    ArrowIngestResponse arrow(ArrowPayload request) {
        Responses<ArrowIngestResponse> responses = new Responses<>();
        arrow.icebergAPI(request, responses);
        return responses.single();
    }

    Responses<ArrowIngestResponse> arrowExpectingAny(ArrowPayload request) {
        Responses<ArrowIngestResponse> responses = new Responses<>();
        arrow.icebergAPI(request, responses);
        return responses;
    }

    /** FILEPATH: a path Java names for the next file. */
    String filePath(String threadId) {
        return arrow(ArrowPayload.newBuilder()
                .setType(ArrowPayload.PayloadType.FILEPATH)
                .setMetadata(ArrowPayload.Metadata.newBuilder().setThreadId(threadId))
                .build()).getResult();
    }

    /** UPLOAD_FILE: a Parquet file in two parts, as the Go writer sends it. Returns the path. */
    String upload(String threadId, String path, byte[] file) {
        int half = file.length / 2;
        arrow(part(threadId, path, ByteString.copyFrom(file, 0, half), 0, ByteString.EMPTY));
        return arrow(lastPart(threadId, path, ByteString.copyFrom(file, half, file.length - half), file)).getResult();
    }

    /** The UPLOAD_FILE request that ends a Parquet file: its size and footer go with the data. */
    static ArrowPayload lastPart(String threadId, String path, ByteString data, byte[] file) {
        int end = file.length - 8; // the footer, its length (4 bytes) and "PAR1" end the file
        int footer = ByteBuffer.wrap(file, end, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        return part(threadId, path, data, file.length, ByteString.copyFrom(file, end - footer, footer));
    }

    /** One UPLOAD_FILE request. The last part carries the whole file's size and its footer. */
    static ArrowPayload part(String threadId, String path, ByteString data, long fileSize, ByteString footer) {
        return ArrowPayload.newBuilder()
                .setType(ArrowPayload.PayloadType.UPLOAD_FILE)
                .setMetadata(ArrowPayload.Metadata.newBuilder()
                        .setThreadId(threadId)
                        .setFileUpload(ArrowPayload.FileUploadRequest.newBuilder()
                                .setFileData(data).setFilePath(path).setFileSize(fileSize).setFooter(footer)))
                .build();
    }

    void closeSession(String threadId) {
        send(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.CLOSE_SESSION)
                .setMetadata(IcebergPayload.Metadata.newBuilder().setThreadId(threadId))
                .build());
    }

    /**
     * Asks FILEPATH for a path and uploads the file there. fileType is what the commit registers it
     * as; the upload itself doesn't need it.
     */
    String uploadNew(String threadId, String fileType, byte[] bytes) {
        String path = filePath(threadId);
        assertEquals(path, upload(threadId, path, bytes));
        return path;
    }

    /** A Parquet data file of the table's schema, written locally the way Iceberg writes one. */
    byte[] dataFile(Table table, int rows, Map<String, Object> constants) throws Exception {
        Schema schema = table.schema();
        List<Record> records = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            GenericRecord record = GenericRecord.create(schema);
            record.setField("_olake_id", "id-" + i);
            record.setField("_op_type", "r");
            constants.forEach(record::setField);
            records.add(record);
        }
        return parquet(schema, records, 4096);
    }

    /** Writes records to a local Parquet file and returns its bytes. */
    byte[] parquet(Schema schema, List<Record> records, int rowGroupBytes) throws Exception {
        File file = new File(scratch, UUID.randomUUID() + ".parquet");
        try (FileAppender<Record> appender = new GenericAppenderFactory(schema)
                .set("write.parquet.row-group-size-bytes", String.valueOf(rowGroupBytes))
                .newAppender(org.apache.iceberg.Files.localOutput(file), FileFormat.PARQUET)) {
            appender.addAll(records);
        }
        return Files.readAllBytes(file.toPath());
    }

    /** REGISTER_AND_COMMIT as the Go writer sends it. */
    static ArrowPayload commit(String threadId, String payload, Long baseSnapshotId,
            ArrowPayload.FileMetadata... files) {
        ArrowPayload.Metadata.Builder metadata = ArrowPayload.Metadata.newBuilder()
                .setThreadId(threadId)
                .setPayload(payload)
                .addAllFileMetadata(Arrays.asList(files));
        if (baseSnapshotId != null) {
            metadata.setBaseSnapshotId(baseSnapshotId);
        }
        return ArrowPayload.newBuilder().setType(ArrowPayload.PayloadType.REGISTER_AND_COMMIT)
                .setMetadata(metadata).build();
    }

    /** Collects what a call answered and how it ended. */
    static final class Responses<T> implements StreamObserver<T> {
        final List<T> values = new ArrayList<>();
        Throwable error;
        boolean completed;

        @Override
        public void onNext(T value) {
            values.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }

        T single() {
            assertNull(error, () -> "the call failed: " + error);
            assertTrue(completed, "the call completed");
            assertEquals(1, values.size());
            return values.get(0);
        }

        String errorMessage() {
            assertNotNull(error, "the call failed");
            assertTrue(values.isEmpty() && !completed, "a failed call answers nothing");
            return error.getMessage();
        }
    }
}

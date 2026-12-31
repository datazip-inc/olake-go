package io.olake.iceberg.rpc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.grpc.stub.StreamObserver;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload;
import io.olake.iceberg.rpc.RecordIngest.RecordIngestResponse;
import io.olake.iceberg.tableoperator.DeleteMode;

/**
 * Sends WRITE_TEST_FILE as Check does, against a table on the local filesystem.
 */
class OlakeRowsIngesterTest {
    private static final String THREAD = "thread";

    @TempDir
    Path dir;

    private Table table;
    private OlakeRowsIngester ingester;

    @BeforeEach
    void createTable() {
        Schema schema = new Schema(Types.NestedField.required(1, "_olake_id", Types.StringType.get()));
        table = new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(), Map.of(),
                dir.resolve("table").toString());
        ConcurrentMap<String, IcebergSession> sessions = new ConcurrentHashMap<>();
        sessions.put(THREAD, new IcebergSession(table, true, "_olake_id", DeleteMode.POSITION));
        ingester = new OlakeRowsIngester(null, sessions);
    }

    /** Keeps the response or the error the call ended with. */
    private static final class Collected implements StreamObserver<RecordIngestResponse> {
        RecordIngestResponse response;
        Throwable error;

        @Override
        public void onNext(RecordIngestResponse value) {
            response = value;
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
        }
    }

    private Collected writeTestFile() {
        Collected collected = new Collected();
        ingester.sendRecords(IcebergPayload.newBuilder()
                .setType(IcebergPayload.PayloadType.WRITE_TEST_FILE)
                .setMetadata(IcebergPayload.Metadata.newBuilder().setThreadId(THREAD))
                .build(), collected);
        return collected;
    }

    @Test
    @DisplayName("the test file is written in the table's data folder and deleted")
    void writesAndDeletesTheTestFile() {
        Collected collected = writeTestFile();

        assertNull(collected.error);
        String testFile = collected.response.getResult();
        assertTrue(testFile.startsWith(table.location() + "/data/"), testFile);
        assertFalse(table.io().newInputFile(testFile).exists(), "the test file is deleted");
    }

    // a file where the data folder belongs stands in for keys that can't write
    @Test
    @DisplayName("storage the table can't write to fails the call")
    void failsWhenTheDataFolderCantBeWritten() throws Exception {
        Files.writeString(dir.resolve("table").resolve("data"), "not a folder");

        Collected collected = writeTestFile();

        assertNotNull(collected.error);
        assertNull(collected.response);
    }
}

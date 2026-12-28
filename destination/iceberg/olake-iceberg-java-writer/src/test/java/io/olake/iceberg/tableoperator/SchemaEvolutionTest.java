package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.function.IntConsumer;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.olake.iceberg.rpc.RecordIngest.IcebergPayload;

/**
 * The Go writer's schema change, against a catalog where another writer commits in between.
 */
class SchemaEvolutionTest {
    private static final TableIdentifier ID = TableIdentifier.of("db", "stream");

    private InMemoryCatalog catalog;

    @BeforeEach
    void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("db"));
        Schema schema = new Schema(
                List.of(Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
                        Types.NestedField.optional(2, "age", Types.IntegerType.get())),
                java.util.Set.of(1));
        catalog.createTable(ID, schema);
    }

    private static IcebergPayload.SchemaField field(String name, String type) {
        return IcebergPayload.SchemaField.newBuilder().setKey(name).setIceType(type).build();
    }

    /** The table, through operations that run hook with the attempt number before each commit. */
    private Table tableWithHook(CountingOps[] holder, IntConsumer hook) {
        Table loaded = catalog.loadTable(ID);
        CountingOps ops = new CountingOps(((BaseTable) loaded).operations(), hook);
        holder[0] = ops;
        return new BaseTable(ops, loaded.name());
    }

    // on Glue, Hive and JDBC catalogs a data commit landing between the refresh and the schema
    // commit fails the schema commit; the retry refreshes and applies it on top
    @Test
    @DisplayName("a schema commit that loses to a concurrent commit is retried on the refreshed table")
    void retriesAfterAConcurrentCommit() {
        CountingOps[] ops = new CountingOps[1];
        Table table = tableWithHook(ops, attempt -> {
            if (attempt == 1) {
                catalog.loadTable(ID).updateProperties().set("written-by", "another writer").commit();
            }
        });

        Schema evolved = IcebergTableOperator.evolveSchema(table,
                List.of(field("email", "string"), field("age", "long")));

        assertEquals(2, ops[0].commits, "one lost commit, one retry");
        Table stored = catalog.loadTable(ID);
        assertNotNull(stored.schema().findField("email"));
        assertEquals(Types.LongType.get(), stored.schema().findField("age").type());
        assertEquals("another writer", stored.properties().get("written-by"), "the concurrent commit stays");
        assertEquals(stored.schema().asStruct(), evolved.asStruct());
        assertEquals(java.util.Set.of(1), stored.schema().identifierFieldIds());
    }

    // the concurrent commit was the same change: the retry finds it applied and commits nothing
    @Test
    @DisplayName("a retry that finds the change already applied commits nothing")
    void retryFindsTheChangeApplied() {
        CountingOps[] ops = new CountingOps[1];
        Table table = tableWithHook(ops, attempt -> {
            if (attempt == 1) {
                catalog.loadTable(ID).updateSchema().addColumn("email", Types.StringType.get()).commit();
            }
        });

        IcebergTableOperator.evolveSchema(table, List.of(field("email", "string")));

        assertEquals(1, ops[0].commits, "the retry made no commit");
        assertNotNull(catalog.loadTable(ID).schema().findField("email"));
    }

    @Test
    @DisplayName("a schema commit that keeps losing fails after five retries")
    void givesUpAfterFiveRetries() {
        CountingOps[] ops = new CountingOps[1];
        Table table = tableWithHook(ops, attempt -> {
            throw new CommitFailedException("concurrent commit %d", attempt);
        });

        assertThrows(CommitFailedException.class,
                () -> IcebergTableOperator.evolveSchema(table, List.of(field("email", "string"))));

        assertEquals(1 + IcebergTableOperator.SCHEMA_UPDATE_RETRIES, ops[0].commits);
        assertNull(catalog.loadTable(ID).schema().findField("email"));
    }

    @Test
    @DisplayName("a change Iceberg refuses fails at once, without retries")
    void refusedChangeIsNotRetried() {
        CountingOps[] ops = new CountingOps[1];
        Table table = tableWithHook(ops, attempt -> { });

        assertThrows(IllegalArgumentException.class,
                () -> IcebergTableOperator.evolveSchema(table, List.of(field("age", "string"))));
        assertThrows(IllegalArgumentException.class,
                () -> IcebergTableOperator.evolveSchema(table, List.of(field("note", "no-such-type"))));
        assertThrows(IllegalArgumentException.class,
                () -> IcebergTableOperator.evolveSchema(table, List.of(field("_olake_id", "long"))));

        assertEquals(0, ops[0].commits);
    }

    /** Operations that count commits and run a hook before each, then commit for real. */
    private static final class CountingOps implements TableOperations {
        private final TableOperations delegate;
        private final IntConsumer beforeCommit;
        int commits;

        CountingOps(TableOperations delegate, IntConsumer beforeCommit) {
            this.delegate = delegate;
            this.beforeCommit = beforeCommit;
        }

        @Override
        public TableMetadata current() {
            return delegate.current();
        }

        @Override
        public TableMetadata refresh() {
            return delegate.refresh();
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            commits++;
            beforeCommit.accept(commits);
            delegate.commit(base, metadata);
        }

        @Override
        public FileIO io() {
            return delegate.io();
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }

        @Override
        public long newSnapshotId() {
            return delegate.newSnapshotId();
        }
    }
}

package io.olake.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.jdbc.UncheckedSQLException;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Two streams opening tables in the same new namespace race on createNamespace. The JDBC
 * catalog reports the loser as UncheckedSQLException (unique key on iceberg_namespace_properties),
 * not AlreadyExistsException; the loser must still create its table.
 */
class EnsureNamespaceTest {

  private static final Schema SCHEMA = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));

  /** Answers the first namespaceExists with false, then behaves like a catalog that lost the race. */
  private static final class RacingCatalog extends InMemoryCatalog {
    private final RuntimeException failure;
    private final boolean winnerCreates;
    final AtomicInteger createCalls = new AtomicInteger();
    private boolean firstCheck = true;

    RacingCatalog(RuntimeException failure, boolean winnerCreates) {
      this.failure = failure;
      this.winnerCreates = winnerCreates;
    }

    @Override
    public boolean namespaceExists(Namespace namespace) {
      if (firstCheck) {
        firstCheck = false;
        return false;
      }
      return super.namespaceExists(namespace);
    }

    @Override
    public void createNamespace(Namespace namespace, Map<String, String> metadata) {
      createCalls.incrementAndGet();
      if (winnerCreates) {
        // The other thread's insert landed first.
        super.createNamespace(namespace, metadata);
      }
      throw failure;
    }
  }

  private static RacingCatalog catalog(Path dir, RuntimeException failure, boolean winnerCreates) {
    RacingCatalog c = new RacingCatalog(failure, winnerCreates);
    c.initialize("race", Map.of(CatalogProperties.WAREHOUSE_LOCATION, dir.toString()));
    return c;
  }

  @Test
  void jdbcUniqueViolationAfterAnotherThreadCreatedTheNamespaceIsIgnored(@TempDir Path dir) {
    UncheckedSQLException lost = new UncheckedSQLException(
        new SQLException("duplicate key value violates unique constraint \"iceberg_namespace_properties_pkey\""),
        "Failed to execute: INSERT INTO iceberg_namespace_properties");
    RacingCatalog c = catalog(dir, lost, true);
    TableIdentifier id = TableIdentifier.of("ns", "t");

    IcebergUtil.createIcebergTable(c, id, SCHEMA);

    assertEquals(1, c.createCalls.get());
    assertTrue(c.tableExists(id));
  }

  @Test
  void failureWhenTheNamespaceStillDoesNotExistIsRaised(@TempDir Path dir) {
    UncheckedSQLException down = new UncheckedSQLException(new SQLException("connection refused"), "catalog down");
    RacingCatalog c = catalog(dir, down, false);
    TableIdentifier id = TableIdentifier.of("ns", "t");

    RuntimeException thrown = assertThrows(RuntimeException.class, () -> IcebergUtil.createIcebergTable(c, id, SCHEMA));

    assertSame(down, thrown);
    assertTrue(!c.tableExists(id));
  }
}

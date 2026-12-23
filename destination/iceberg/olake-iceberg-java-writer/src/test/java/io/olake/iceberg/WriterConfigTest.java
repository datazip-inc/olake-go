package io.olake.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Destination write_properties reach the writer config, and win over a table's own properties. */
class WriterConfigTest {
  private static final String CODEC = "write.parquet.compression-codec";
  private static final String PAGE_SIZE = "write.parquet.page-size-bytes";
  private static final String TARGET_FILE_SIZE = "write.target-file-size-bytes";

  @AfterEach
  void clearWriteProperties() {
    IcebergUtil.setWriteProperties(Map.of());
  }

  @Test
  void writePropertiesWinOverTableProperties() {
    IcebergUtil.setWriteProperties(Map.of(TARGET_FILE_SIZE, "134217728", CODEC, "snappy"));

    Map<String, String> config = IcebergUtil.writerConfig(Map.of(CODEC, "zstd", PAGE_SIZE, "1048576"));

    assertEquals("134217728", config.get(TARGET_FILE_SIZE));
    assertEquals("snappy", config.get(CODEC));
    assertEquals("1048576", config.get(PAGE_SIZE)); // only set on the table
  }

  @Test
  void codecAppliesToNewTables() throws Exception {
    try (InMemoryCatalog catalog = new InMemoryCatalog()) {
      catalog.initialize("test", Map.of());
      Table table = IcebergUtil.createIcebergTable(catalog, TableIdentifier.of("db", "t"),
          new Schema(Types.NestedField.optional(1, "data", Types.StringType.get())), "parquet");
      assertEquals("zstd", table.properties().get(CODEC)); // saved by Iceberg, not by the user

      IcebergUtil.setWriteProperties(Map.of(CODEC, "snappy"));

      assertEquals("snappy", IcebergUtil.writerConfig(table.properties()).get(CODEC));
    }
  }

  @Test
  void setWritePropertiesReplacesEarlierValues() {
    IcebergUtil.setWriteProperties(Map.of(TARGET_FILE_SIZE, "134217728"));
    IcebergUtil.setWriteProperties(Map.of(CODEC, "snappy"));

    Map<String, String> config = IcebergUtil.writerConfig(Map.of());

    assertFalse(config.containsKey(TARGET_FILE_SIZE));
    assertEquals("snappy", config.get(CODEC));
  }

  @Test
  void prefixMatchesTheGoSide() {
    // writePropertyPrefix in java_client.go; a mismatch would drop the settings without an error.
    assertEquals("olake.write-property.", IcebergUtil.WRITE_PROPERTY_PREFIX);
  }
}

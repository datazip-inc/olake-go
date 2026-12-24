package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.olake.iceberg.IcebergUtil;

/** Page and row group sizes of the Parquet data files OLake writes, read back from the files. */
class ParquetLayoutTest {
  private static final long KiB = 1024L;
  private static final long MiB = 1024L * KiB;
  private static final long PAGE_SIZE = 2 * MiB; // for tables with few text columns, like SCHEMA
  private static final Schema SCHEMA = new Schema(List.of(
      Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
      Types.NestedField.optional(2, "data", Types.StringType.get()),
      Types.NestedField.optional(3, "n", Types.LongType.get())), Set.of(1));

  @TempDir
  Path dir;

  private int tables = 0;

  @Test
  @DisplayName("Iceberg still has the private members that end a row group")
  void hookResolves() {
    assertTrue(RawSizeLimitedAppender.available());
  }

  @Test
  @DisplayName("large values after many small rows do not share a page")
  void skewedRowsKeepPagesSmall() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 5_000, 1_000);           // small rows: Parquet schedules its next check far ahead
    addRows(values, 12, 2 * (int) MiB);      // then 2 MB documents
    addRows(values, 5_000, 1_000);
    for (int i = 0; i < 60; i++) {           // rows of 20 to 32 KB
      addRows(values, 1, 20_000 + 200 * i);
    }
    addRows(values, 4, 6 * (int) MiB);       // then a few 6 MB documents
    addRows(values, 300, 100);

    File withCheck = write(table(Map.of()), values);
    assertPagesBounded(withCheck, values);

    // Iceberg's stock check counts put several large documents in one page.
    File stock = write(table(Map.of("write.parquet.row-group-check-min-record-count", "100",
        "write.parquet.row-group-check-max-record-count", "10000", "write.parquet.page-size-bytes", "1048576")), values);
    System.out.println("LAYOUT maxPage bounded=" + maxPageBytes(withCheck) + " stock=" + maxPageBytes(stock));
    assertTrue(maxPageBytes(stock) > maxPageBytes(withCheck));
  }

  @Test
  @DisplayName("row groups with large rows end at the large-row limit")
  void largeRowsEndRowGroups() throws Exception {
    long cap = 8 * MiB;
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      addRows(values, 200, 500);
      addRows(values, 1, 2 * (int) MiB);
    }
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(cap))), values);
    List<long[]> groups = rowGroupRawBytes(file, values, Long.MAX_VALUE);
    assertTrue(groups.size() >= 5, "row groups: " + groups.size());
    for (long[] group : groups) {
      // the row that crosses the limit is the only overshoot
      assertTrue(group[0] <= cap + 2 * MiB + 64, "raw bytes in a row group: " + group[0]);
    }
    assertPagesBounded(file, values);
  }

  @Test
  @DisplayName("one large row lowers the limit for its whole row group")
  void largeRowLowersTheLimitForItsRowGroup() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 6_000, 1_024);           // about 6 MiB of small rows, below the 16 MiB limit
    addRows(values, 1, 2 * (int) MiB);       // the group is already over the 4 MiB limit, so it ends here
    addRows(values, 6_000, 1_024);
    String limit = String.valueOf(16 * MiB);
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, limit,
        IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(4 * MiB))), values);
    assertEquals(List.of(6_001L, 6_000L), rowsPerGroup(file));

    File off = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, limit,
        IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, "0")), values);
    assertEquals(List.of(12_001L), rowsPerGroup(off));
  }

  @Test
  @DisplayName("a row is large from 100 KiB of text on")
  void largeRowStartsAt100KiB() throws Exception {
    Map<String, String> limits = Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(16 * MiB),
        IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(2 * MiB));
    List<String> below = new ArrayList<>();
    addRows(below, 120, 90_000);
    assertEquals(List.of(120L), rowsPerGroup(write(table(limits), below)));

    List<String> above = new ArrayList<>();
    addRows(above, 120, 110_000);            // 20 rows pass 2 MiB
    assertEquals(List.of(20L, 20L, 20L, 20L, 20L, 20L), rowsPerGroup(write(table(limits), above)));
  }

  @Test
  @DisplayName("a large-row limit above the other limit does not raise it")
  void largeRowLimitOnlyLowers() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 30, (int) MiB);          // 4 rows pass 4 MiB
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(4 * MiB),
        IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(64 * MiB))), values);
    assertEquals(List.of(4L, 4L, 4L, 4L, 4L, 4L, 4L, 2L), rowsPerGroup(file));
  }

  @Test
  @DisplayName("the destination's write_properties set the limits and win over the table's")
  void writePropertiesSetTheLimits() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 30, (int) MiB);
    Table table = table(Map.of(IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(64 * MiB)));
    IcebergUtil.setWriteProperties(Map.of(IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(4 * MiB)));
    try {
      assertEquals(List.of(4L, 4L, 4L, 4L, 4L, 4L, 4L, 2L), rowsPerGroup(write(table, values)));
    } finally {
      IcebergUtil.setWriteProperties(Map.of());
    }
  }

  @Test
  @DisplayName("raw bytes in total end a row group of highly compressible small rows")
  void uncompressedCapEndsRowGroups() throws Exception {
    long cap = 4 * MiB;
    List<String> values = new ArrayList<>();
    addRows(values, 100_000, 200);
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(cap))), values);
    List<long[]> groups = rowGroupRawBytes(file, values, Long.MAX_VALUE);
    assertTrue(groups.size() >= 5, "row groups: " + groups.size());
    for (long[] group : groups) {
      assertTrue(group[0] <= cap + 1_000, "raw bytes in a row group: " + group[0]);
    }
  }

  @Test
  @DisplayName("text that is not ASCII counts with its size in UTF-8")
  void nonAsciiTextCountsInBytes() throws Exception {
    long cap = 4 * MiB;
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      values.add(("{\"note\":\"" + "配送済み".repeat(50) + "\"}").repeat(100) + i); // 21,000 characters, 61 KB
    }
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(cap))), values);
    List<long[]> groups = rowGroupRawBytes(file, values, Long.MAX_VALUE);
    assertEquals(3, groups.size(), "12 MB of text in row groups of 4 MiB");
    for (long[] group : groups) {
      assertTrue(group[0] <= cap + cap / 20, "raw bytes in a row group: " + group[0]);
    }
  }

  @Test
  @DisplayName("write.parquet.row-group-size-bytes still ends row groups of incompressible rows")
  void compressedLimitStillApplies() throws Exception {
    long limit = 2 * MiB;
    Random random = new Random(7);
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 2_000; i++) {
      byte[] bytes = new byte[7_500];
      random.nextBytes(bytes);
      values.add(java.util.Base64.getEncoder().encodeToString(bytes)); // 10 KB, does not compress
    }
    File file = write(table(Map.of("write.parquet.row-group-size-bytes", String.valueOf(limit))), values);
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      List<BlockMetaData> blocks = reader.getRowGroups();
      assertTrue(blocks.size() >= 6, "row groups: " + blocks.size());
      for (BlockMetaData block : blocks) {
        assertTrue(block.getCompressedSize() <= limit + 64 * KiB + 64 * KiB,
            "compressed row group: " + block.getCompressedSize());
      }
    }
  }

  @Test
  @DisplayName("row groups that Iceberg's own limit ends stay exactly the same")
  void ordinaryRowGroupsStayTheSame() throws Exception {
    Random random = new Random(7);
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 6_000; i++) {
      byte[] bytes = new byte[1_500];
      random.nextBytes(bytes);
      values.add(HexFormat.of().formatHex(bytes)); // 3,000 characters that compress about 2x
    }
    // Iceberg's limit comes first: 2 MiB compressed is about 4 MiB of text, below the 6 MiB limit on raw bytes.
    String iceberg = String.valueOf(2 * MiB);
    File with = write(table(Map.of("write.parquet.row-group-size-bytes", iceberg,
        IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(6 * MiB))), values);
    File without = write(table(Map.of("write.parquet.row-group-size-bytes", iceberg,
        IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, "0")), values);
    assertTrue(rowsPerGroup(without).size() >= 4, "row groups: " + rowsPerGroup(without));
    assertEquals(rowsPerGroup(without), rowsPerGroup(with));
  }

  @Test
  @DisplayName("documents of a few KB get no more pages than with Iceberg's stock settings")
  void midSizeRowsKeepTheirSize() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 6_000, 8 * 1024);
    long[] with = pageStats(write(table(Map.of()), values));
    long[] stock = pageStats(write(table(Map.of("write.parquet.row-group-check-min-record-count", "100",
        "write.parquet.row-group-check-max-record-count", "10000", "write.parquet.page-size-bytes", "1048576")), values));
    assertTrue(with[0] <= stock[0], "pages " + with[0] + ", stock " + stock[0]);
  }

  @Test
  @DisplayName("tables with many text columns keep Iceberg's 1 MiB pages")
  void manyTextColumnsKeepIcebergsPageSize() throws Exception {
    List<Types.NestedField> columns = new ArrayList<>();
    for (int c = 1; c <= 12; c++) {
      columns.add(Types.NestedField.optional(c, "c" + c, Types.StringType.get()));
    }
    Schema wide = new Schema(columns);
    Table table = new HadoopTables(new Configuration()).create(wide, PartitionSpec.unpartitioned(),
        Map.of("write.format.default", "parquet"), dir.resolve("wide").toString());
    List<String> values = new ArrayList<>();
    addRows(values, 3_000, 1_000);
    File file = dir.resolve("wide.parquet").toFile();
    try (FileAppender<Record> appender = appender(table, file)) {
      for (String value : values) {
        GenericRecord record = GenericRecord.create(wide);
        for (int c = 0; c < columns.size(); c++) {
          record.set(c, value);
        }
        appender.add(record);
      }
    }
    assertTrue(maxPageBytes(file) <= MiB + 16 * KiB, "largest page: " + maxPageBytes(file));
  }

  @Test
  @DisplayName("rows read back unchanged and in order across many forced row groups")
  void rowsReadBackUnchanged() throws Exception {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      addRows(values, 300, 700);
      addRows(values, 1, (int) MiB);
      values.add(null);
      values.add("");
      values.add("配送済み€😀".repeat(5_000) + i);
    }
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(3 * MiB))), values);
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      assertTrue(reader.getRowGroups().size() >= 10, "row groups: " + reader.getRowGroups().size());
    }
    int row = 0;
    try (org.apache.iceberg.io.CloseableIterable<Record> rows = org.apache.iceberg.parquet.Parquet.read(Files.localInput(file))
        .project(SCHEMA)
        .createReaderFunc(type -> org.apache.iceberg.data.parquet.GenericParquetReaders.buildReader(SCHEMA, type))
        .build()) {
      for (Record record : rows) {
        assertEquals("id-" + row, record.getField("_olake_id"));
        assertEquals(values.get(row), record.getField("data"));
        assertEquals((long) row, record.getField("n"));
        row++;
      }
    }
    assertEquals(values.size(), row);
  }

  private Table table(Map<String, String> properties) {
    Map<String, String> props = new HashMap<>(properties);
    props.putIfAbsent("write.format.default", "parquet");
    return new HadoopTables(new Configuration()).create(SCHEMA, PartitionSpec.unpartitioned(), props,
        dir.resolve("t" + (tables++)).toString());
  }

  private FileAppender<Record> appender(Table table, File file) {
    return IcebergUtil.getTableAppender(table)
        .newAppender(EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(file)), FileFormat.PARQUET);
  }

  private File write(Table table, List<String> values) throws Exception {
    File file = dir.resolve("f" + (tables++) + ".parquet").toFile();
    try (FileAppender<Record> appender = appender(table, file)) {
      for (int i = 0; i < values.size(); i++) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.set(0, "id-" + i);
        record.set(1, values.get(i));
        record.set(2, (long) i);
        appender.add(record);
      }
    }
    return file;
  }

  private static void addRows(List<String> values, int count, int bytes) {
    String filler = "{\"state\":\"IN_TRANSIT\",\"hub\":\"BLR-01\"}";
    for (int i = 0; i < count; i++) {
      StringBuilder sb = new StringBuilder(bytes + 16);
      sb.append(values.size()).append(':');
      while (sb.length() < bytes) {
        sb.append(filler);
      }
      sb.setLength(bytes);
      values.add(sb.toString());
    }
  }

  private static long rawBytes(String value) {
    return value == null ? 0 : value.getBytes(StandardCharsets.UTF_8).length + 4L;
  }

  /** Every data page of the data column holds at most the page size plus ten of its largest values. */
  private static void assertPagesBounded(File file, List<String> values) throws Exception {
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      ColumnDescriptor column = reader.getFileMetaData().getSchema().getColumns().get(1);
      int row = 0;
      PageReadStore group;
      while ((group = reader.readNextRowGroup()) != null) {
        PageReader pages = group.getPageReader(column);
        DataPage page;
        while ((page = pages.readPage()) != null) {
          long largest = 0;
          for (int r = row; r < row + page.getValueCount(); r++) {
            largest = Math.max(largest, rawBytes(values.get(r)));
          }
          long bound = PAGE_SIZE + 10 * largest + 16 * KiB;
          assertTrue(page.getUncompressedSize() <= bound, String.format(
              "page at row %d: %d values, %d bytes uncompressed, bound %d", row, page.getValueCount(),
              page.getUncompressedSize(), bound));
          row += page.getValueCount();
        }
      }
      assertEquals(values.size(), row);
    }
  }

  private static long maxPageBytes(File file) throws Exception {
    return pageStats(file)[1];
  }

  /** Data pages of the data column: {count, largest uncompressed size}. */
  private static long[] pageStats(File file) throws Exception {
    long count = 0;
    long largest = 0;
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      ColumnDescriptor column = reader.getFileMetaData().getSchema().getColumns().get(1);
      PageReadStore group;
      while ((group = reader.readNextRowGroup()) != null) {
        PageReader pages = group.getPageReader(column);
        DataPage page;
        while ((page = pages.readPage()) != null) {
          count++;
          largest = Math.max(largest, page.getUncompressedSize());
        }
      }
    }
    return new long[] {count, largest};
  }

  private static List<Long> rowsPerGroup(File file) throws Exception {
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      return reader.getRowGroups().stream().map(BlockMetaData::getRowCount).toList();
    }
  }

  /** Per row group: {raw bytes of all rows, raw bytes of rows of at least largeRow bytes}. */
  private static List<long[]> rowGroupRawBytes(File file, List<String> values, long largeRow) throws Exception {
    List<long[]> groups = new ArrayList<>();
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      int row = 0;
      for (BlockMetaData block : reader.getRowGroups()) {
        long total = 0;
        long large = 0;
        for (int r = row; r < row + block.getRowCount(); r++) {
          // as the appender counts it: the text columns only
          long bytes = rawBytes("id-" + r) + rawBytes(values.get(r));
          total += bytes;
          if (bytes >= largeRow) {
            large += bytes;
          }
        }
        groups.add(new long[] {total, large});
        row += block.getRowCount();
      }
    }
    return groups;
  }
}

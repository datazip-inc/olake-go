package io.olake.iceberg.tableoperator;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.IntStream;

import org.apache.iceberg.Metrics;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ends a Parquet row group once its text and binary values held {@code maxRawBytes} before compression, or
 * {@code maxLargeRowRawBytes} once it holds a row of more than {@code largeRowBytes}. Iceberg's own limit counts
 * finished pages at their compressed size, so text that compresses well can put several GiB into one row group.
 * Iceberg has no public call to end a row group, hence the two private members used here.
 *
 * <p>Other columns do not count: they hold at most 8 bytes per row, and Iceberg's limit is enough for them. A value
 * counts 4 bytes plus its length, as in Parquet's plain encoding.
 */
public final class RawSizeLimitedAppender implements FileAppender<Record> {
  private static final Logger LOGGER = LoggerFactory.getLogger(RawSizeLimitedAppender.class);
  private static final MethodHandle ROWS_IN_GROUP;
  private static final MethodHandle END_ROW_GROUP;

  static {
    MethodHandle rowsInGroup = null;
    MethodHandle endRowGroup = null;
    try {
      Class<?> writer = Class.forName("org.apache.iceberg.parquet.ParquetWriter");
      MethodHandles.Lookup lookup = MethodHandles.privateLookupIn(writer, MethodHandles.lookup());
      rowsInGroup = lookup.findGetter(writer, "recordCount", long.class);
      endRowGroup = lookup.findVirtual(writer, "flushRowGroup", MethodType.methodType(void.class, boolean.class));
    } catch (ReflectiveOperationException | RuntimeException e) {
      LOGGER.warn("Iceberg's ParquetWriter changed; row groups follow write.parquet.row-group-size-bytes only", e);
    }
    ROWS_IN_GROUP = rowsInGroup;
    END_ROW_GROUP = endRowGroup;
  }

  private final FileAppender<Record> delegate;
  private final long maxRawBytes;
  private final long maxLargeRowRawBytes;
  private final long largeRowBytes;
  private final int[] textColumns;
  private long rawBytes;
  private boolean hasLargeRow;

  private RawSizeLimitedAppender(FileAppender<Record> delegate, Schema schema, long maxRawBytes,
      long maxLargeRowRawBytes, long largeRowBytes) {
    this.delegate = delegate;
    this.maxRawBytes = maxRawBytes;
    this.maxLargeRowRawBytes = maxLargeRowRawBytes;
    this.largeRowBytes = largeRowBytes;
    this.textColumns = textColumns(schema);
  }

  /** Positions of the string and binary columns. */
  public static int[] textColumns(Schema schema) {
    List<Types.NestedField> columns = schema.columns();
    return IntStream.range(0, columns.size())
        .filter(i -> columns.get(i).type().typeId() == TypeID.STRING || columns.get(i).type().typeId() == TypeID.BINARY)
        .toArray();
  }

  /** The appender with the limit, or unchanged when the limit is off or Iceberg no longer has the private members. */
  /** A limit of 0 or less is off. A large row only lowers the limit, so its limit is the lower of the two. */
  public static FileAppender<Record> wrap(FileAppender<Record> parquetAppender, Schema schema, long maxRawBytes,
      long maxLargeRowRawBytes, long largeRowBytes) {
    long limit = maxRawBytes > 0 ? maxRawBytes : Long.MAX_VALUE;
    long largeRowLimit = maxLargeRowRawBytes > 0 ? Math.min(limit, maxLargeRowRawBytes) : limit;
    return largeRowLimit == Long.MAX_VALUE || !available()
        ? parquetAppender
        : new RawSizeLimitedAppender(parquetAppender, schema, limit, largeRowLimit, largeRowBytes);
  }

  static boolean available() {
    return END_ROW_GROUP != null;
  }

  @Override
  public void add(Record record) {
    long rowBytes = 0;
    for (int column : textColumns) {
      Object value = record.get(column);
      if (value instanceof CharSequence) {
        rowBytes += 4 + utf8Size((CharSequence) value);
      } else if (value instanceof ByteBuffer) {
        rowBytes += 4 + ((ByteBuffer) value).remaining();
      }
    }
    rawBytes += rowBytes;
    hasLargeRow |= rowBytes > largeRowBytes;
    delegate.add(record);
    try {
      if ((long) ROWS_IN_GROUP.invoke(delegate) == 0) {
        rawBytes = 0; // Iceberg's own limit just ended the row group
        hasLargeRow = false;
      } else if (rawBytes >= (hasLargeRow ? maxLargeRowRawBytes : maxRawBytes)) {
        END_ROW_GROUP.invoke(delegate, false);
        rawBytes = 0;
        hasLargeRow = false;
      }
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable e) {
      throw new IllegalStateException("Failed to end the Parquet row group", e);
    }
  }

  /** Bytes of a text in UTF-8, judged by at most 64 of its characters: exact for ASCII, close for other text. */
  private static long utf8Size(CharSequence text) {
    int length = text.length();
    int step = Math.max(17, length / 64 + 1); // 17 and + 1, so that repeated text is not always hit at the same place
    long size = length;
    for (int i = 0; i < length; i += step) {
      char c = text.charAt(i);
      if (c >= 0x80) {
        size += (c < 0x800 ? 1L : 2L) * Math.min(step, length - i);
      }
    }
    return size;
  }

  @Override
  public Metrics metrics() {
    return delegate.metrics();
  }

  @Override
  public long length() {
    return delegate.length();
  }

  @Override
  public List<Long> splitOffsets() {
    return delegate.splitOffsets();
  }

  @Override
  public void close() throws IOException {
    delegate.close();
  }
}

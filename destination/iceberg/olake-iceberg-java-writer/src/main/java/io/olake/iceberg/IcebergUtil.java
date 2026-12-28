/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.olake.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Ints;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.PropertyUtil;
import io.olake.iceberg.tableoperator.RawSizeLimitedAppender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;


/**
 * @author Ismail Simsek
 */
public class IcebergUtil {
  protected static final Logger LOGGER = LoggerFactory.getLogger(IcebergUtil.class);
  protected static final ObjectMapper jsonObjectMapper = new ObjectMapper();
  protected static final DateTimeFormatter dtFormater = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);


  /** Creates the namespace if it does not already exist, ignoring transient catalog conflicts. */
  static void ensureNamespace(Catalog icebergCatalog, TableIdentifier tableIdentifier) {
    SupportsNamespaces namespaces = (SupportsNamespaces) icebergCatalog;
    if (namespaces.namespaceExists(tableIdentifier.namespace())) {
      return;
    }
    // multiple threads can try to create the namespace concurrently;
    // AlreadyExists means another thread won the race, which is fine.
    try {
      namespaces.createNamespace(tableIdentifier.namespace());
      LOGGER.warn("Created namespace:'{}'", tableIdentifier.namespace());
    } catch (AlreadyExistsException e) {
      LOGGER.debug("Namespace '{}' already exists", tableIdentifier.namespace());
    } catch (software.amazon.awssdk.services.glue.model.ConcurrentModificationException e) {
      LOGGER.debug("Namespace '{}' is being created concurrently, proceeding", tableIdentifier.namespace());
    } catch (RuntimeException e) {
      // Catalogs report a lost race in their own way: the JDBC catalog throws
      // UncheckedSQLException for the unique key on iceberg_namespace_properties.
      // The race is lost, not the work, when the namespace exists now.
      if (!namespaces.namespaceExists(tableIdentifier.namespace())) {
        throw e;
      }
      LOGGER.debug("Namespace '{}' was created concurrently ({}), proceeding",
          tableIdentifier.namespace(), e.getMessage());
    }
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier, Schema schema) {
    ensureNamespace(icebergCatalog, tableIdentifier);
    return icebergCatalog.createTable(tableIdentifier, schema);
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat) {
    return createIcebergTable(icebergCatalog, tableIdentifier, schema, writeFormat, Collections.emptyList());
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat, List<Map<String, String>> partitionTransforms) {
    return createIcebergTable(icebergCatalog, tableIdentifier, schema, writeFormat, partitionTransforms, 2);
  }

  /**
   * @param formatVersion table format version to create at. Deletion vectors need 3;
   *                      every other delete mode works on 2. Callers derive this from
   *                      {@code DeleteMode.minimumFormatVersion()} - see
   *                      {@code OlakeRowsIngester.loadOrCreateTable}.
   */
  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat, List<Map<String, String>> partitionTransforms,
                                         int formatVersion) {

    LOGGER.warn("Creating table:'{}'\nschema:{}\nrowIdentifier:{}\nformatVersion:{}", tableIdentifier, schema,
        schema.identifierFieldNames(), formatVersion);

    ensureNamespace(icebergCatalog, tableIdentifier);

    // If we have partition transforms, create a PartitionSpec
    if (partitionTransforms.isEmpty()) {
      // No partitioning - create a table as before
      return icebergCatalog.buildTable(tableIdentifier, schema)
              .withProperty(FORMAT_VERSION, String.valueOf(formatVersion))
              .withProperty(DEFAULT_FILE_FORMAT, writeFormat.toLowerCase(Locale.ENGLISH))
              .withSortOrder(IcebergUtil.getIdentifierFieldsAsSortOrder(schema))
              .create();
    } else {
      // Create a table with partitioning
      LOGGER.info("Creating table with partitioning: {}", partitionTransforms);
      
      // Start building the table
      PartitionSpec.Builder specBuilder = PartitionSpec.builderFor(schema);
      
      // Apply each partition transform in order
      for (Map<String, String> partitionDef : partitionTransforms) {
        String field = partitionDef.get("field");
        String transform = partitionDef.get("transform").toLowerCase(Locale.ENGLISH);
        
        // Apply the appropriate transform based on the specified type
        switch (transform) {
          case "identity":
            specBuilder.identity(field);
            break;
          case "year":
            specBuilder.year(field);
            break;
          case "month":
            specBuilder.month(field);
            break;
          case "day":
            specBuilder.day(field);
            break;
          case "hour":
            specBuilder.hour(field);
            break;
          default:
            // Handle more complex transforms like bucket[N] or truncate[N]
            if (transform.startsWith("bucket[") && transform.endsWith("]")) {
              try {
                int numBuckets = Integer.parseInt(transform.substring(7, transform.length() - 1));
                specBuilder.bucket(field, numBuckets);
              } catch (NumberFormatException e) {
                LOGGER.warn("Invalid bucket transform: {}. Using identity transform instead.", transform);
                specBuilder.identity(field);
              }
            } else if (transform.startsWith("truncate[") && transform.endsWith("]")) {
              try {
                int width = Integer.parseInt(transform.substring(9, transform.length() - 1));
                specBuilder.truncate(field, width);
              } catch (NumberFormatException e) {
                LOGGER.warn("Invalid truncate transform: {}. Using identity transform instead.", transform);
                specBuilder.identity(field);
              }
            } else {
              LOGGER.warn("Unknown transform: {}. Using identity transform instead.", transform);
              specBuilder.identity(field);
            }
        }
      }
      
      // Create the table with the partition spec
      return icebergCatalog.buildTable(tableIdentifier, schema)
              .withProperty(FORMAT_VERSION, String.valueOf(formatVersion))
              .withProperty(DEFAULT_FILE_FORMAT, writeFormat.toLowerCase(Locale.ENGLISH))
              .withPartitionSpec(specBuilder.build())
              .withSortOrder(IcebergUtil.getIdentifierFieldsAsSortOrder(schema))
              .create();
    }
  }

  private static SortOrder getIdentifierFieldsAsSortOrder(Schema schema) {
    SortOrder.Builder sob = SortOrder.builderFor(schema);
    for (String fieldName : schema.identifierFieldNames()) {
      sob = sob.asc(fieldName);
    }

    return sob.build();
  }

  public static Optional<Table> loadIcebergTable(Catalog icebergCatalog, TableIdentifier tableId) {
    try {
      Table table = icebergCatalog.loadTable(tableId);
      return Optional.of(table);
    } catch (NoSuchTableException e) {
      LOGGER.debug("Table not found: {}", tableId.toString());
      return Optional.empty();
    }
  }

  public static FileFormat getTableFileFormat(Table icebergTable) {
    String formatAsString = icebergTable.properties().getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT);
    return FileFormat.valueOf(formatAsString.toUpperCase(Locale.ROOT));
  }

  /** A row group ends once its text and binary values held this many bytes before compression; 0 or less turns it off. */
  public static final String ROW_GROUP_MAX_UNCOMPRESSED_BYTES = "olake.write.parquet.row-group-max-uncompressed-bytes";
  public static final long ROW_GROUP_MAX_UNCOMPRESSED_BYTES_DEFAULT = 1024L * 1024 * 1024;

  /** A row is large once its text and binary values hold more than this many bytes. */
  public static final String LARGE_ROW_BYTES = "olake.write.parquet.large-row-bytes";
  public static final long LARGE_ROW_BYTES_DEFAULT = 100L * 1024;

  /**
   * Lower limit for a row group that holds a large row; 0 or less turns it off. Readers load such a row group in one
   * batch, and BigQuery external Parquet tables failed on 2 to 8 MB documents from 256 MiB on.
   */
  public static final String ROW_GROUP_MAX_LARGE_ROW_BYTES = "olake.write.parquet.row-group-max-large-row-bytes";
  public static final long ROW_GROUP_MAX_LARGE_ROW_BYTES_DEFAULT = 192L * 1024 * 1024;

  /**
   * These counts also decide how often Parquet checks page sizes; at the stock 100 to 10,000 rows, a run of large
   * values shares one page.
   */
  private static final Map<String, String> LAYOUT_DEFAULTS = Map.of(
      "write.parquet.row-group-check-min-record-count", "1",
      "write.parquet.row-group-check-max-record-count", "10");

  /**
   * Page size for unpartitioned tables with few text columns, such as documents, which compress up to 7% better than
   * in Iceberg's 1 MiB pages. Other tables keep 1 MiB: every column buffers a page of its own and tries a dictionary on
   * the first one, so with 60 text columns 2 MiB pages cost the writer a third more CPU. Partitioned tables keep a file
   * open per partition, and each open file reserves a buffer of one page.
   */
  private static final String PAGE_SIZE_FEW_TEXT_COLUMNS = String.valueOf(2L * 1024 * 1024);
  private static final int FEW_TEXT_COLUMNS = 10;

  /** Server config keys with this prefix are the destination's write_properties. */
  public static final String WRITE_PROPERTY_PREFIX = "olake.write-property.";

  private static final Map<String, String> WRITE_PROPERTIES = new ConcurrentHashMap<>();

  public static void setWriteProperties(Map<String, String> properties) {
    WRITE_PROPERTIES.clear();
    WRITE_PROPERTIES.putAll(properties);
  }

  /**
   * Writer config for a table: layout defaults, then the table's own properties, then the destination's
   * write_properties. The destination wins because Iceberg saves a compression codec on each table it creates,
   * which would hide the one the user set.
   */
  public static Map<String, String> writerConfig(Map<String, String> tableProperties) {
    Map<String, String> config = new HashMap<>(LAYOUT_DEFAULTS);
    config.putAll(tableProperties);
    config.putAll(WRITE_PROPERTIES);
    config.put("write.metadata.metrics.column.file_path", "full");
    return config;
  }

  public static GenericAppenderFactory getTableAppender(Table icebergTable) {
    final Set<Integer> identifierFieldIds = icebergTable.schema().identifierFieldIds();
    final boolean hasIdentifiers = identifierFieldIds != null && !identifierFieldIds.isEmpty();
    final int[] equalityFieldIds = hasIdentifiers ? Ints.toArray(identifierFieldIds) : null;
    final Schema eqDeleteRowSchema = hasIdentifiers
        ? TypeUtil.select(icebergTable.schema(), Sets.newHashSet(identifierFieldIds))
        : null;
    Map<String, String> config = writerConfig(icebergTable.properties());
    if (icebergTable.spec().isUnpartitioned()
        && RawSizeLimitedAppender.textColumns(icebergTable.schema()).length <= FEW_TEXT_COLUMNS) {
      config.putIfAbsent("write.parquet.page-size-bytes", PAGE_SIZE_FEW_TEXT_COLUMNS);
    }
    long maxRawBytes = PropertyUtil.propertyAsLong(config, ROW_GROUP_MAX_UNCOMPRESSED_BYTES,
        ROW_GROUP_MAX_UNCOMPRESSED_BYTES_DEFAULT);
    long maxLargeRowRawBytes = PropertyUtil.propertyAsLong(config, ROW_GROUP_MAX_LARGE_ROW_BYTES,
        ROW_GROUP_MAX_LARGE_ROW_BYTES_DEFAULT);
    long largeRowBytes = PropertyUtil.propertyAsLong(config, LARGE_ROW_BYTES, LARGE_ROW_BYTES_DEFAULT);
    return new GenericAppenderFactory(icebergTable.schema(), icebergTable.spec(), equalityFieldIds, eqDeleteRowSchema, null) {
      @Override
      public FileAppender<Record> newAppender(EncryptedOutputFile file, FileFormat format) {
        FileAppender<Record> appender = super.newAppender(file, format);
        return format == FileFormat.PARQUET
            ? RawSizeLimitedAppender.wrap(appender, icebergTable.schema(), maxRawBytes, maxLargeRowRawBytes,
                largeRowBytes)
            : appender;
      }
    }.setAll(config);
  }

  public static OutputFileFactory getTableOutputFileFactory(Table icebergTable, FileFormat format) {
    return OutputFileFactory.builderFor(icebergTable,
            IcebergUtil.partitionId(), 1L)
        .defaultSpec(icebergTable.spec())
        .operationId(UUID.randomUUID().toString())
        .format(format)
        .build();
  }

  public static int partitionId() {
    return Integer.parseInt(dtFormater.format(Instant.now()));
  }

  public static boolean dropIcebergTable(String namespace, String tableName, Catalog icebergCatalog) {
    try{
      TableIdentifier tableID = TableIdentifier.of(namespace, tableName);
      // Check if table exists
      if (!icebergCatalog.tableExists(tableID)) {
        LOGGER.warn("Table not found: {}", tableID.toString());
        return false;
      }
      return icebergCatalog.dropTable(tableID, false);
    } catch(Exception e){
      LOGGER.error("Failed to drop table {}.{}: {}", namespace, tableName, e.getMessage());
      throw new RuntimeException("Failed to drop table: " + namespace + "." + tableName, e);
    }
  }

}

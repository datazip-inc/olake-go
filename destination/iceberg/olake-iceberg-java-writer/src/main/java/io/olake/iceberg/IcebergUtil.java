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
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import io.olake.iceberg.tableoperator.RawSizeLimitedAppender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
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

  private static final String BUCKET_PREFIX = "bucket[";
  private static final String TRUNCATE_PREFIX = "truncate[";
  // a partition spec commit only races other writer threads of the same stream, which all
  // ask for the same spec, so a retry almost always finds the spec already evolved
  private static final int PARTITION_SPEC_COMMIT_ATTEMPTS = 5;
  // table property holding the id of the partition spec OLake last applied, to tell a spec
  // changed outside OLake apart from a partition_regex changed in OLake
  public static final String PARTITION_SPEC_ID_PROP = "olake.partition-spec-id";


  /** Creates the namespace if it does not already exist, ignoring transient catalog conflicts. */
  private static void ensureNamespace(Catalog icebergCatalog, TableIdentifier tableIdentifier) {
    if (((SupportsNamespaces) icebergCatalog).namespaceExists(tableIdentifier.namespace())) {
      return;
    }
    // multiple threads can try to create the namespace concurrently;
    // AlreadyExists means another thread won the race, which is fine.
    try {
      ((SupportsNamespaces) icebergCatalog).createNamespace(tableIdentifier.namespace());
      LOGGER.warn("Created namespace:'{}'", tableIdentifier.namespace());
    } catch (AlreadyExistsException e) {
      LOGGER.debug("Namespace '{}' already exists", tableIdentifier.namespace());
    } catch (software.amazon.awssdk.services.glue.model.ConcurrentModificationException e) {
      LOGGER.debug("Namespace '{}' is being created concurrently, proceeding", tableIdentifier.namespace());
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
        String transform = normalizeTransform(partitionDef.get("transform"));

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
            // bucket[N] or truncate[N]; anything else is rejected by transformWidth
            if (transform.startsWith(BUCKET_PREFIX)) {
              specBuilder.bucket(field, transformWidth(field, transform, BUCKET_PREFIX));
            } else {
              specBuilder.truncate(field, transformWidth(field, transform, TRUNCATE_PREFIX));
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

  /** Lower-cases a partition_regex transform and strips spaces, e.g. "Bucket[ 16 ]" -> "bucket[16]". */
  private static String normalizeTransform(String transform) {
    return transform == null ? "" : transform.replaceAll("\\s", "").toLowerCase(Locale.ENGLISH);
  }

  /**
   * Parses the N of a normalized bucket[N] or truncate[N] transform. An unknown or malformed
   * transform is an error rather than an identity partition: the table's spec follows the stream
   * config, so a silent substitute would be evolved into and out of the table on every edit.
   */
  private static int transformWidth(String field, String transform, String prefix) {
    if (transform.startsWith(prefix) && transform.endsWith("]")) {
      try {
        int width = Integer.parseInt(transform.substring(prefix.length(), transform.length() - 1));
        if (width > 0) {
          return width;
        }
      } catch (NumberFormatException e) {
        // reported below
      }
    }
    throw new IllegalArgumentException(String.format(
        "invalid partition transform '%s' for column '%s'; expected identity, year, month, day, hour, bucket[N] or truncate[N]",
        transform, field));
  }

  /** The partition term for a partition_regex transform, as {@link UpdatePartitionSpec} takes it. */
  public static Term toTerm(String field, String transform) {
    String normalized = normalizeTransform(transform);
    switch (normalized) {
      case "identity":
        return Expressions.ref(field);
      case "year":
        return Expressions.year(field);
      case "month":
        return Expressions.month(field);
      case "day":
        return Expressions.day(field);
      case "hour":
        return Expressions.hour(field);
      default:
        if (normalized.startsWith(BUCKET_PREFIX)) {
          return Expressions.bucket(field, transformWidth(field, normalized, BUCKET_PREFIX));
        }
        return Expressions.truncate(field, transformWidth(field, normalized, TRUNCATE_PREFIX));
    }
  }

  /**
   * The fields of a partition spec in spec order, as {field: source column, transform}, the shape
   * partition_regex arrives in. Void fields are skipped: they are what a format v1 table keeps of a
   * removed partition field, and partition nothing.
   */
  public static List<Map<String, String>> partitionFields(PartitionSpec spec, Schema schema) {
    List<Map<String, String>> fields = new ArrayList<>(spec.fields().size());
    for (PartitionField field : spec.fields()) {
      String transform = field.transform().toString();
      if ("void".equals(transform)) {
        continue;
      }
      Map<String, String> entry = new HashMap<>(2);
      entry.put("field", schema.findColumnName(field.sourceId()));
      entry.put("transform", transform);
      fields.add(entry);
    }
    return fields;
  }

  /** Identity of one partition field, independent of spec position: "column|transform". */
  private static Set<String> partitionKeys(List<Map<String, String>> fields) {
    Set<String> keys = new LinkedHashSet<>(fields.size());
    for (Map<String, String> field : fields) {
      keys.add(partitionKey(field));
    }
    return keys;
  }

  private static String partitionKey(Map<String, String> field) {
    return field.get("field") + "|" + normalizeTransform(field.get("transform"));
  }

  /**
   * Whether the spec partitions by exactly the desired fields. Order is ignored: Iceberg appends
   * fields an evolution adds, so an evolved spec can hold the desired fields in another order, and
   * the writer sends partition values in the order the spec reports back.
   */
  public static boolean specMatches(PartitionSpec spec, Schema schema, List<Map<String, String>> desired) {
    return partitionKeys(partitionFields(spec, schema)).equals(partitionKeys(desired));
  }

  /** Whether the table's current snapshot carries delete files of any kind, deletion vectors included. */
  public static boolean hasDeleteFiles(Table table) {
    Snapshot current = table.currentSnapshot();
    if (current == null || current.summary() == null) {
      return false;
    }
    String total = current.summary().get(SnapshotSummary.TOTAL_DELETE_FILES_PROP);
    return total != null && Long.parseLong(total) > 0;
  }

  /**
   * Evolves the table's default partition spec to the desired fields in place, a metadata-only
   * commit: files already written keep the spec they were written with, and only new files use the
   * new one. Changing a field's transform is a remove plus an add. A desired column the table lacks
   * is first added from the requested schema, since a spec can only reference table columns.
   *
   * <p>Only for tables that hold no delete files. A delete file applies to data files of its own
   * spec only, so one written under the new spec would miss rows still in old-spec files.
   *
   * <p>Several writer threads of a stream call this at once with the same desired fields. The first
   * commit wins; the others fail with {@link CommitFailedException}, refresh, and find the spec
   * already matching.
   *
   * <p>OLake owns the spec: the id it last applied is kept in {@link #PARTITION_SPEC_ID_PROP}. A table
   * whose spec id moved past it and no longer matches the desired fields was repartitioned outside
   * OLake, and is rejected instead of being evolved back. A moved spec id that matches the desired
   * fields is adopted: the user aligned partition_regex with it, or a sync stopped between the spec
   * commit and the property commit. A table without the property (created by an older OLake) is
   * evolved as before.
   *
   * @return whether this call committed a new spec
   */
  public static boolean evolvePartitionSpec(Table table, Schema requestedSchema, List<Map<String, String>> desired) {
    for (int attempt = 1; ; attempt++) {
      table.refresh();
      PartitionSpec current = table.spec();
      if (specMatches(current, table.schema(), desired)) {
        recordPartitionSpecId(table);
        return false;
      }
      Integer applied = appliedPartitionSpecId(table);
      if (applied != null && applied != current.specId()) {
        throw new IllegalStateException(externalSpecChangeMessage(table, applied, desired));
      }
      if (hasDeleteFiles(table)) {
        throw new UnsupportedOperationException(String.format(
            "cannot change the partitioning of %s in place: it has delete files, and partition evolution needs an append-only table",
            table.name()));
      }

      try {
        addMissingPartitionColumns(table, requestedSchema, desired);

        List<Map<String, String>> currentFields = partitionFields(current, table.schema());
        Set<String> currentKeys = partitionKeys(currentFields);
        Set<String> desiredKeys = partitionKeys(desired);

        UpdatePartitionSpec update = table.updateSpec();
        // removals first: re-adding a source column under a new transform checks them
        for (Map<String, String> field : currentFields) {
          if (!desiredKeys.contains(partitionKey(field))) {
            update.removeField(toTerm(field.get("field"), field.get("transform")));
          }
        }
        for (Map<String, String> field : desired) {
          if (!currentKeys.contains(partitionKey(field))) {
            update.addField(toTerm(field.get("field"), field.get("transform")));
          }
        }
        update.commit();
        table.refresh();

        LOGGER.warn("Evolved partition spec of {} from {} (id {}) to {} (id {}); existing files keep their spec",
            table.name(), currentFields, current.specId(), partitionFields(table.spec(), table.schema()),
            table.spec().specId());
        recordPartitionSpecId(table);
        return true;
      } catch (CommitFailedException e) {
        if (attempt >= PARTITION_SPEC_COMMIT_ATTEMPTS) {
          throw e;
        }
        LOGGER.info("Partition spec commit on {} conflicted (attempt {}), refreshing: {}", table.name(), attempt,
            e.getMessage());
      }
    }
  }

  /** Records the table's current spec id as the one OLake applied, unless it already is. */
  public static void recordPartitionSpecId(Table table) {
    String specId = String.valueOf(table.spec().specId());
    if (specId.equals(table.properties().get(PARTITION_SPEC_ID_PROP))) {
      return;
    }
    table.updateProperties().set(PARTITION_SPEC_ID_PROP, specId).commit();
    table.refresh();
  }

  /** The spec id OLake last applied to the table, or null when it never recorded one. */
  private static Integer appliedPartitionSpecId(Table table) {
    String value = table.properties().get(PARTITION_SPEC_ID_PROP);
    if (value == null) {
      return null;
    }
    try {
      return Integer.valueOf(value);
    } catch (NumberFormatException e) {
      LOGGER.warn("Ignoring invalid {}={} on {}", PARTITION_SPEC_ID_PROP, value, table.name());
      return null;
    }
  }

  private static String externalSpecChangeMessage(Table table, int applied, List<Map<String, String>> desired) {
    PartitionSpec appliedSpec = table.specs().get(applied);
    return String.format(
        "partition spec of %s was changed outside OLake: OLake last applied spec id %d %s, the table now has spec id %d %s, "
            + "which does not match the stream's partition_regex %s. OLake manages this table's partitioning through "
            + "partition_regex, so it does not overwrite the external change. Either revert the change in the engine that "
            + "made it, or set partition_regex to match the table's partitioning, then re-run the sync",
        table.name(), applied, appliedSpec == null ? "(unknown)" : partitionFields(appliedSpec, table.schema()),
        table.spec().specId(), partitionFields(table.spec(), table.schema()), desired);
  }

  /** Adds desired partition source columns the table does not have yet, typed as the requested schema has them. */
  private static void addMissingPartitionColumns(Table table, Schema requestedSchema, List<Map<String, String>> desired) {
    UpdateSchema update = null;
    Set<String> added = new LinkedHashSet<>();
    for (Map<String, String> field : desired) {
      String column = field.get("field");
      if (table.schema().findField(column) != null || added.contains(column)) {
        continue;
      }
      Types.NestedField requested = requestedSchema.findField(column);
      if (requested == null) {
        throw new IllegalArgumentException(String.format(
            "partition column '%s' is in neither table %s nor the stream schema", column, table.name()));
      }
      if (update == null) {
        update = table.updateSchema();
      }
      update.addColumn(column, requested.type(), requested.doc());
      added.add(column);
    }
    if (update != null) {
      update.commit();
      table.refresh();
      LOGGER.warn("Added partition source columns {} to {}", added, table.name());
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

package io.olake.iceberg.rpc;

import java.util.Locale;
import java.util.Map;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;

import io.olake.iceberg.rpc.RecordIngest.IcebergField;
import io.olake.iceberg.rpc.RecordIngest.IcebergSchema;
import io.olake.iceberg.rpc.RecordIngest.PartitionSpecField;
import io.olake.iceberg.rpc.RecordIngest.TableDescription;
import io.olake.iceberg.rpc.RecordIngest.TableWriteProperties;

/**
 * Describes a table to a caller that writes its files (the Go writer): the schema with its field
 * IDs, the partition spec, the write properties and the format version, read from the table as
 * Iceberg's own writers read them.
 */
final class TableDescriptions {

  private TableDescriptions() {
  }

  static IcebergSchema schema(Schema schema) {
    IcebergSchema.Builder builder = IcebergSchema.newBuilder()
        .setSchemaId(schema.schemaId())
        .addAllIdentifierFieldIds(schema.identifierFieldIds());
    for (Types.NestedField field : schema.columns()) {
      builder.addFields(field(field));
    }
    return builder.build();
  }

  private static IcebergField field(Types.NestedField field) {
    Type type = field.type();
    IcebergField.Builder builder = IcebergField.newBuilder()
        .setId(field.fieldId())
        .setName(field.name())
        .setRequired(field.isRequired());
    if (field.doc() != null) {
      builder.setDoc(field.doc());
    }
    if (!type.isNestedType()) {
      return builder.setType(type.toString()).build();
    }
    // a struct's fields, a list's element, a map's key then value
    builder.setType(type.typeId().name().toLowerCase(Locale.ROOT));
    for (Types.NestedField child : type.asNestedType().fields()) {
      builder.addFields(field(child));
    }
    return builder.build();
  }

  static TableDescription describe(Table table) {
    Schema schema = table.schema();
    PartitionSpec spec = table.spec();
    TableDescription.Builder builder = TableDescription.newBuilder()
        .setFormatVersion(((HasTableOperations) table).operations().current().formatVersion())
        .setHasIdentifierFields(!schema.identifierFieldIds().isEmpty())
        .setPartitionSpecId(spec.specId())
        .setWriteProperties(writeProperties(table));
    for (PartitionField field : spec.fields()) {
      String sourceColumn = schema.findColumnName(field.sourceId());
      builder.addPartitionFields(PartitionSpecField.newBuilder()
          .setSourceColumn(sourceColumn == null ? "" : sourceColumn)
          .setSourceId(field.sourceId())
          .setTransform(field.transform().toString())
          .setFieldId(field.fieldId())
          .setName(field.name()));
    }
    return builder.build();
  }

  /** The write properties the table sets; a property it leaves unset stays unset here. */
  private static TableWriteProperties writeProperties(Table table) {
    Map<String, String> properties = table.properties();
    TableWriteProperties.Builder builder = TableWriteProperties.newBuilder();

    Long targetFileSize = PropertyUtil.propertyAsNullableLong(properties, TableProperties.WRITE_TARGET_FILE_SIZE_BYTES);
    if (targetFileSize != null) {
      builder.setTargetFileSizeBytes(targetFileSize);
    }
    Long deleteTargetFileSize =
        PropertyUtil.propertyAsNullableLong(properties, TableProperties.DELETE_TARGET_FILE_SIZE_BYTES);
    if (deleteTargetFileSize != null) {
      builder.setDeleteTargetFileSizeBytes(deleteTargetFileSize);
    }
    String codec = properties.get(TableProperties.PARQUET_COMPRESSION);
    if (codec != null) {
      builder.setParquetCompressionCodec(codec);
    }
    Integer level = PropertyUtil.propertyAsNullableInt(properties, TableProperties.PARQUET_COMPRESSION_LEVEL);
    if (level != null) {
      builder.setParquetCompressionLevel(level);
    }
    String deleteCodec = properties.get(TableProperties.DELETE_PARQUET_COMPRESSION);
    if (deleteCodec != null) {
      builder.setDeleteParquetCompressionCodec(deleteCodec);
    }
    Integer deleteLevel =
        PropertyUtil.propertyAsNullableInt(properties, TableProperties.DELETE_PARQUET_COMPRESSION_LEVEL);
    if (deleteLevel != null) {
      builder.setDeleteParquetCompressionLevel(deleteLevel);
    }
    Long rowGroupSize = PropertyUtil.propertyAsNullableLong(properties, TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES);
    if (rowGroupSize != null) {
      builder.setParquetRowGroupSizeBytes(rowGroupSize);
    }
    Long deleteRowGroupSize =
        PropertyUtil.propertyAsNullableLong(properties, TableProperties.DELETE_PARQUET_ROW_GROUP_SIZE_BYTES);
    if (deleteRowGroupSize != null) {
      builder.setDeleteParquetRowGroupSizeBytes(deleteRowGroupSize);
    }
    Long pageSize = PropertyUtil.propertyAsNullableLong(properties, TableProperties.PARQUET_PAGE_SIZE_BYTES);
    if (pageSize != null) {
      builder.setParquetPageSizeBytes(pageSize);
    }
    Integer pageRowLimit = PropertyUtil.propertyAsNullableInt(properties, TableProperties.PARQUET_PAGE_ROW_LIMIT);
    if (pageRowLimit != null) {
      builder.setParquetPageRowLimit(pageRowLimit);
    }
    Long dictSize = PropertyUtil.propertyAsNullableLong(properties, TableProperties.PARQUET_DICT_SIZE_BYTES);
    if (dictSize != null) {
      builder.setParquetDictSizeBytes(dictSize);
    }
    return builder.build();
  }
}

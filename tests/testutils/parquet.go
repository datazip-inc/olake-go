package testutils

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

const ParquetTestBucket = "warehouse"

// MinIOClient is the client for the MinIO instance backing the parquet destination in tests. It is created on
// first use and every caller gets that same one: it holds no state of a test and is safe to use from parallel tests.
var MinIOClient = sync.OnceValues(func() (*minio.Client, error) {
	client, err := minio.New("localhost:9000", &minio.Options{
		Creds:  credentials.NewStaticV4("admin", "password", ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create MinIO client: %s", err)
	}
	return client, nil
})

// ListParquetObjects lists a table's .parquet data files in MinIO: the ones in the table folder and the ones in
// its partition folders. What is staged under _olake_2pc is not a data file and is left out.
func ListParquetObjects(ctx context.Context, client *minio.Client, parquetDB, tableName string) ([]minio.ObjectInfo, error) {
	prefix := parquetTablePath(parquetDB, tableName)
	objects := []minio.ObjectInfo{}
	for object := range client.ListObjects(ctx, ParquetTestBucket, minio.ListObjectsOptions{
		Prefix:    prefix,
		Recursive: true,
	}) {
		if object.Err != nil {
			return nil, fmt.Errorf("error listing objects: %s", object.Err)
		}
		// a data file is a .parquet object that is not staged under _olake_2pc
		if strings.HasSuffix(object.Key, ".parquet") && !strings.HasPrefix(strings.TrimPrefix(object.Key, prefix), parquetStagingPrefix) {
			objects = append(objects, object)
		}
	}
	return objects, nil
}

// ParquetColumnKinds reads the footer of every parquet data file of a table, partition folders included, and
// returns, per file, each column's physical type: BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY(16), INT64
// and so on. Spark reports every byte column as binary, so a fixed width can only be asserted
// here.
func ParquetColumnKinds(ctx context.Context, client *minio.Client, parquetDB, tableName string) (map[string]map[string]string, error) {
	objects, err := ListParquetObjects(ctx, client, parquetDB, tableName)
	if err != nil {
		return nil, err
	}
	kinds := make(map[string]map[string]string, len(objects))
	for _, object := range objects {
		data, err := ReadParquetTableObject(ctx, client, parquetDB, tableName, strings.TrimPrefix(object.Key, parquetTablePath(parquetDB, tableName)))
		if err != nil {
			return nil, err
		}
		file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return nil, fmt.Errorf("failed to open %s: %s", object.Key, err)
		}
		columns := map[string]string{}
		for _, path := range file.Schema().Columns() {
			leaf, _ := file.Schema().Lookup(path...)
			columns[strings.Join(path, ".")] = parquetKind(leaf.Node)
		}
		kinds[object.Key] = columns
	}
	return kinds, nil
}

// parquetKind is a leaf column's physical type, with the width of a FIXED_LEN_BYTE_ARRAY.
func parquetKind(node parquet.Node) string {
	kind := node.Type().Kind().String()
	if node.Type().Kind() == parquet.FixedLenByteArray {
		kind = fmt.Sprintf("%s(%d)", kind, node.Type().Length())
	}
	return kind
}

// parquetTablePath is the MinIO key prefix a stream's parquet files are written under.
func parquetTablePath(parquetDB, tableName string) string {
	return fmt.Sprintf("%s/%s/", parquetDB, tableName)
}

// The parquet writer's 2PC layout, relative to the table folder (destination/parquet/parquet_2pc.go).
const (
	parquetMetadataKey   = "metadata.json"
	parquetStagingPrefix = "_olake_2pc/"
)

// CreateParquetView stands a temp view over a table's parquet data files, dropped when the test ends. The files
// are read from the table folder and from every partition folder under it: a partitioned table keeps none in
// the table folder itself. Spark skips _olake_2pc, as it does any folder whose name starts with "_".
//
// The error is returned as is. A table with no data files returns a PATH_NOT_FOUND error, which some callers
// expect: that is a sync that wrote no rows.
func CreateParquetView(ctx context.Context, t *testing.T, spark sql.SparkSession, view, parquetDB, tableName string) error {
	t.Helper()
	client, err := MinIOClient()
	if err != nil {
		return err
	}
	objects, err := ListParquetObjects(ctx, client, parquetDB, tableName)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("s3a://%s/%s", ParquetTestBucket, parquetTablePath(parquetDB, tableName))
	if len(objects) == 0 {
		return fmt.Errorf("[PATH_NOT_FOUND] no parquet data files under %s", path)
	}
	// recursiveFileLookup reads the partition folders as plain folders; the writer does not name them column=value.
	query := fmt.Sprintf("CREATE OR REPLACE TEMPORARY VIEW %s USING parquet OPTIONS (path '%s', recursiveFileLookup 'true', pathGlobFilter '*.parquet', datetimeRebaseMode 'CORRECTED', int96RebaseMode 'CORRECTED')", view, path)
	if _, err := spark.Sql(ctx, query); err != nil {
		return err
	}
	// t.Context() is canceled before cleanups run, so the drop needs a context that outlives it.
	dropCtx := context.WithoutCancel(ctx)
	t.Cleanup(func() { _, _ = spark.Sql(dropCtx, "DROP VIEW IF EXISTS "+view) })
	return nil
}

// DeleteParquetFiles deletes a table's .parquet data files in MinIO, partition folders included. It keeps
// metadata.json and what is staged under _olake_2pc, so the next sync resumes from the table's state.
func DeleteParquetFiles(t *testing.T, parquetDB, tableName string) error {
	t.Helper()
	parquetPath := parquetTablePath(parquetDB, tableName)

	t.Logf("Cleaning up .parquet data files under: s3a://%s/%s", ParquetTestBucket, parquetPath)

	minioClient, err := MinIOClient()
	if err != nil {
		return err
	}

	ctx := t.Context()

	objects, err := ListParquetObjects(ctx, minioClient, parquetDB, tableName)
	if err != nil {
		return err
	}

	for _, object := range objects {
		t.Logf("Deleting: %s", strings.TrimPrefix(object.Key, parquetPath))

		if err := minioClient.RemoveObject(ctx, ParquetTestBucket, object.Key, minio.RemoveObjectOptions{}); err != nil {
			return fmt.Errorf("failed to delete %s: %s", object.Key, err)
		}
	}

	t.Logf("--- Cleanup Complete: Deleted %d files ---", len(objects))
	return nil
}

// DeleteParquetTable wipes a table's prefix recursively, unlike DeleteParquetFiles: it takes the
// destination metadata with it, so the next sync starts as a genuinely initial one.
func DeleteParquetTable(t *testing.T, parquetDB, tableName string) error {
	t.Helper()
	parquetPath := parquetTablePath(parquetDB, tableName)

	minioClient, err := MinIOClient()
	if err != nil {
		return err
	}

	ctx := context.Background()
	deletedCount := 0
	for object := range minioClient.ListObjects(ctx, ParquetTestBucket, minio.ListObjectsOptions{
		Prefix:    parquetPath,
		Recursive: true,
	}) {
		if object.Err != nil {
			return fmt.Errorf("error listing objects: %s", object.Err)
		}
		if err := minioClient.RemoveObject(ctx, ParquetTestBucket, object.Key, minio.RemoveObjectOptions{}); err != nil {
			return fmt.Errorf("failed to delete %s: %s", object.Key, err)
		}
		deletedCount++
	}

	t.Logf("--- Parquet Table Cleanup Complete: Deleted %d objects ---", deletedCount)
	return nil
}

// ParquetTableObjects lists every object under a table's folder in MinIO, recursively: the data
// files in the table folder and its partition folders, metadata.json and any _olake_2pc staging.
// Keys are returned relative to the table folder.
func ParquetTableObjects(ctx context.Context, client *minio.Client, parquetDB, tableName string) ([]string, error) {
	prefix := parquetTablePath(parquetDB, tableName)
	var keys []string
	for object := range client.ListObjects(ctx, ParquetTestBucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if object.Err != nil {
			return nil, fmt.Errorf("error listing objects: %s", object.Err)
		}
		keys = append(keys, strings.TrimPrefix(object.Key, prefix))
	}
	return keys, nil
}

// ReadParquetTableObject reads one object of a table's folder, by its key relative to that folder.
func ReadParquetTableObject(ctx context.Context, client *minio.Client, parquetDB, tableName, key string) ([]byte, error) {
	reader, err := client.GetObject(ctx, ParquetTestBucket, parquetTablePath(parquetDB, tableName)+key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch %s: %s", key, err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %s", key, err)
	}
	return data, nil
}

// ReadParquetRows reads every row of every data file of a table, in the table folder and its partition
// folders, each row as column -> value. A null, and a column the row's file does not have, is absent from
// the row, so files written under different schemas read side by side. A table with no data file has no rows.
func ReadParquetRows(ctx context.Context, t *testing.T, parquetDB, tableName string) []map[string]any {
	t.Helper()
	client, err := MinIOClient()
	require.NoError(t, err, "failed to create the MinIO client")
	keys, err := ParquetTableObjects(ctx, client, parquetDB, tableName)
	require.NoErrorf(t, err, "failed to list the objects of %s/%s", parquetDB, tableName)

	var rows []map[string]any
	for _, key := range keys {
		if !strings.HasSuffix(key, ".parquet") || strings.HasPrefix(key, parquetStagingPrefix) {
			continue
		}
		data, err := ReadParquetTableObject(ctx, client, parquetDB, tableName, key)
		require.NoErrorf(t, err, "failed to read %s/%s/%s", parquetDB, tableName, key)
		fileRows, err := parquetFileRows(data)
		require.NoErrorf(t, err, "failed to read the rows of %s/%s/%s", parquetDB, tableName, key)
		rows = append(rows, fileRows...)
	}
	return rows
}

// parquetFileRows is the pure half of ReadParquetRows: the rows of one parquet file with a flat schema.
// Byte arrays are returned as strings.
func parquetFileRows(data []byte) ([]map[string]any, error) {
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	columns := file.Schema().Columns()
	var rows []map[string]any
	for _, rowGroup := range file.RowGroups() {
		reader := rowGroup.Rows()
		buffer := make([]parquet.Row, 128)
		for {
			n, err := reader.ReadRows(buffer)
			for _, row := range buffer[:n] {
				values := map[string]any{}
				for _, value := range row {
					if value.IsNull() {
						continue
					}
					column := strings.Join(columns[value.Column()], ".")
					switch value.Kind() {
					case parquet.Boolean:
						values[column] = value.Boolean()
					case parquet.Int32:
						values[column] = value.Int32()
					case parquet.Int64:
						values[column] = value.Int64()
					case parquet.Float:
						values[column] = value.Float()
					case parquet.Double:
						values[column] = value.Double()
					default:
						values[column] = string(value.Bytes())
					}
				}
				rows = append(rows, values)
			}
			if err != nil {
				_ = reader.Close()
				if errors.Is(err, io.EOF) {
					break
				}
				return nil, err
			}
		}
	}
	return rows, nil
}

// parquetObject is one object of a parquet table's folder, by its key relative to that folder.
type parquetObject struct {
	key  string
	data []byte
}

// ReadParquetMetadata reads and normalizes a parquet table folder: metadata.json, what is left under
// _olake_2pc, and the footer of every data file.
func ReadParquetMetadata(ctx context.Context, t *testing.T, parquetDB, tableName string) DestinationMetadata {
	t.Helper()
	client, err := MinIOClient()
	require.NoError(t, err, "failed to create the MinIO client")
	keys, err := ParquetTableObjects(ctx, client, parquetDB, tableName)
	require.NoErrorf(t, err, "failed to list the objects of %s/%s", parquetDB, tableName)

	objects := make([]parquetObject, 0, len(keys))
	for _, key := range keys {
		object := parquetObject{key: key}
		// Staging is counted, not read: after a committed sync nothing should be left there.
		if key == parquetMetadataKey || (strings.HasSuffix(key, ".parquet") && !strings.HasPrefix(key, parquetStagingPrefix)) {
			object.data, err = ReadParquetTableObject(ctx, client, parquetDB, tableName, key)
			require.NoErrorf(t, err, "failed to read %s/%s/%s", parquetDB, tableName, key)
		}
		objects = append(objects, object)
	}
	metadata, err := normalizeParquetMetadata(objects)
	require.NoErrorf(t, err, "failed to normalize the metadata of %s/%s", parquetDB, tableName)
	return metadata
}

// normalizeParquetMetadata is the pure half of ReadParquetMetadata, kept apart so it is unit-testable.
// A data file is grouped by its folder, which is its partition.
func normalizeParquetMetadata(objects []parquetObject) (DestinationMetadata, error) {
	m := newDestinationMetadata()
	m.set(MetaStaging, "objects", "0")

	schemas := map[string]map[string]bool{} // column -> its type in each file
	codecs := map[string]map[string]bool{}  // column -> its codec in each row group
	for _, object := range objects {
		switch {
		case strings.HasPrefix(object.key, parquetStagingPrefix):
			m.add(MetaStaging, "objects", 1)
		case object.key == parquetMetadataKey:
			normalizeOlake2PC(m, string(object.data))
		case strings.HasSuffix(object.key, ".parquet"):
			partition := path.Dir(object.key)
			if partition == "." {
				partition = "(unpartitioned)"
			}
			file, err := parquet.OpenFile(bytes.NewReader(object.data), int64(len(object.data)))
			if err != nil {
				return DestinationMetadata{}, fmt.Errorf("failed to open %s: %s", object.key, err)
			}
			m.addPartition(MetaFiles, partition, "data %p", 1)
			m.addPartition(MetaDataRecords, partition, "%p", file.NumRows())

			for _, columnPath := range file.Schema().Columns() {
				leaf, _ := file.Schema().Lookup(columnPath...)
				column := strings.Join(columnPath, ".")
				if schemas[column] == nil {
					schemas[column] = map[string]bool{}
				}
				schemas[column][parquetColumnType(leaf.Node)] = true
			}
			for _, rowGroup := range file.Metadata().RowGroups {
				for _, chunk := range rowGroup.Columns {
					column := strings.Join(chunk.MetaData.PathInSchema, ".")
					m.add(MetaColumnStats, column+".null_count", chunk.MetaData.Statistics.NullCount)
					if codecs[column] == nil {
						codecs[column] = map[string]bool{}
					}
					codecs[column][chunk.MetaData.Codec.String()] = true
				}
			}
		}
	}
	for column, types := range schemas {
		m.set(MetaFileSchema, column, strings.Join(slices.Sorted(maps.Keys(types)), " | "))
	}
	for column, columnCodecs := range codecs {
		m.set(MetaProperties, "codec."+column, strings.Join(slices.Sorted(maps.Keys(columnCodecs)), " | "))
	}
	return m, nil
}

// parquetColumnType is a leaf column's physical type with its width, logical type and repetition:
// the parts a reader decodes by, which Spark's schema folds together (INT96 and INT64 timestamps both
// read as timestamp).
func parquetColumnType(node parquet.Node) string {
	logical := "-"
	if lt := node.Type().LogicalType(); lt != nil {
		logical = lt.String()
	}
	repetition := "required"
	switch {
	case node.Repeated():
		repetition = "repeated"
	case node.Optional():
		repetition = "optional"
	}
	return fmt.Sprintf("%s %s %s", parquetKind(node), logical, repetition)
}

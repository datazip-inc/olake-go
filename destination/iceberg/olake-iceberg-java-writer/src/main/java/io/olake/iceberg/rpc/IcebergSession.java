package io.olake.iceberg.rpc;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;

import io.olake.iceberg.IcebergUtil;
import io.olake.iceberg.tableoperator.ArrowDeletionVectorWriter;
import io.olake.iceberg.tableoperator.DeleteMode;
import io.olake.iceberg.tableoperator.IcebergTableOperator;

public class IcebergSession {
    public final Table icebergTable;
    public final IcebergTableOperator op;
    public final OutputFileFactory fileFactory;
    public final String identifierField;
    public final boolean upsert;
    public final DeleteMode deleteMode;
    /**
     * Built lazily by the arrow path on the first DELETION_VECTORS batch and closed at
     * REGISTER_AND_COMMIT. Null in every other mode, and until the first batch arrives.
     */
    public ArrowDeletionVectorWriter dvWriter;
    /** The files Go sends, by path. */
    final ConcurrentMap<String, FileUpload> uploads = new ConcurrentHashMap<>();

    public IcebergSession(Table icebergTable, boolean upsert, String identifierField, DeleteMode deleteMode) {
        this.icebergTable = icebergTable;
        this.op = new IcebergTableOperator(upsert, deleteMode, identifierField);
        this.identifierField = identifierField;
        this.upsert = upsert;
        this.deleteMode = deleteMode;

        FileFormat fileFormat = IcebergUtil.getTableFileFormat(icebergTable);
        this.fileFactory = IcebergUtil.getTableOutputFileFactory(icebergTable, fileFormat);
    }

    /** Whether the table declares identifier fields; read from the table, since a catalog may refuse the declaration. */
    public boolean createIdentifierFields() {
        return !icebergTable.schema().identifierFieldIds().isEmpty();
    }

    /** Drops the files that are not stored: their unit failed. */
    void abortUploads() {
        Tasks.foreach(uploads.values()).executeWith(ThreadPools.getWorkerPool()).run(FileUpload::abort);
    }
}

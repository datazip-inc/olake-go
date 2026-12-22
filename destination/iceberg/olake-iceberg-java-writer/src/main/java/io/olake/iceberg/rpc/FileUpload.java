package io.olake.iceberg.rpc;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;

import org.apache.iceberg.Metrics;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.protobuf.ByteString;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload.FileUploadRequest;
import io.olake.iceberg.tableoperator.DataFileMetrics;

/**
 * One file Go sends part by part (UPLOAD_FILE). It starts on local disk and moves to the table's
 * FileIO once it is complete or has {@link #LOCAL_BYTES}. So thousands of open files need no memory,
 * and a small file that never completes leaves nothing in the warehouse.
 */
final class FileUpload {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileUpload.class);
    /**
     * Same as Iceberg's S3 writer: it keeps a file on local disk up to 48 MB (1.5 x its 32 MB part size).
     * We do it for every store, because the GCS writer holds 16 MB in memory per open file.
     */
    static final long LOCAL_BYTES = 48L << 20;

    private final Table table;
    private final String path;
    private final File local;
    private OutputStream out; // null once the file is stored or dropped: it can hold a 16 MB buffer (GCS)
    private boolean moved; // out is the file in the FileIO, not the local one
    private long size;
    private Metrics metrics; // set when the file is stored

    FileUpload(Table table, String path) {
        this.table = table;
        this.path = path;
        try {
            this.local = File.createTempFile("olake-upload-", ".parquet");
            this.out = new FileOutputStream(local); // Files.newOutputStream would keep the last part in memory
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Appends a part. The last one brings the file's size and footer: the file is checked and stored. */
    synchronized void append(FileUploadRequest part) throws IOException {
        if (out == null) { // the part came twice, or after CLOSE_SESSION
            throw new IOException("The upload of " + path + " is closed");
        }
        ByteString data = part.getFileData();
        if (!moved && size + data.size() >= LOCAL_BYTES) {
            move();
        }
        data.writeTo(out);
        size += data.size();
        if (part.getFileSize() > 0) {
            store(part);
        }
    }

    private void store(FileUploadRequest last) throws IOException {
        if (size != last.getFileSize()) {
            throw new IOException(String.format("Received %d of the %d bytes of %s", size, last.getFileSize(), path));
        }
        Metrics parsed = DataFileMetrics.parse(last.getFooter(), table);
        if (!moved) {
            move();
        }
        out.close();
        out = null;
        metrics = parsed;
        LOGGER.info("Successfully uploaded file to: {}", path);
    }

    private void move() throws IOException {
        out.close();
        out = table.io().newOutputFile(path).createOrOverwrite(); // the path is new: no need to look
        moved = true;
        Files.copy(local.toPath(), out);
        Files.delete(local.toPath());
    }

    /** Drops the file, unless it is stored. FileIO has no abort: closing stores what arrived, so that is deleted. */
    synchronized void abort() {
        if (out == null) {
            return;
        }
        try {
            out.close();
            if (moved) {
                table.io().deleteFile(path);
            }
            Files.deleteIfExists(local.toPath());
        } catch (Exception e) {
            LOGGER.warn("Failed to drop the unfinished file {}", path, e);
        }
        out = null;
    }

    synchronized long size() {
        return size;
    }

    /** Null until the file is stored. */
    synchronized Metrics metrics() {
        return metrics;
    }
}

package xenny;

import java.io.Closeable;

/** Reads one landing file as records, in file order. */
public interface RecordReader<R> extends Closeable {

    /** Thrown when the file can't be read as this pipeline's format. */
    final class BadFileException extends Exception {
        public BadFileException(Throwable cause) {
            super(cause.getMessage(), cause);
        }
    }

    /** Returns the next record, or null at the end of the file. */
    R next() throws BadFileException;
}

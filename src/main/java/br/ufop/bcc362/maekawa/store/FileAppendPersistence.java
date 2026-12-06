package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.Json;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** Uma linha JSON por entrada, com fsync antes de voltar: e o arquivo append-only do contrato. */
public final class FileAppendPersistence implements Persistence, AutoCloseable {
    private final FileOutputStream raw;
    private final Writer out;

    public FileAppendPersistence(Path file) {
        try {
            if (file.getParent() != null) java.nio.file.Files.createDirectories(file.getParent());
            this.raw = new FileOutputStream(file.toFile(), true);
            this.out = new OutputStreamWriter(raw, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void append(ReplicationLog.Entry entry) {
        try {
            out.write(Json.line(entry));
            out.write('\n');
            out.flush();
            raw.getFD().sync();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            out.close();
        } catch (IOException ignored) {
        }
    }
}

package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.Json;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;

/**
 * Uma linha JSON por entrada, com fsync antes de voltar: e o arquivo do contrato. Reconciliar com
 * o lider reescreve o arquivo inteiro de forma atomica (arquivo temporario + rename).
 */
public final class FileAppendPersistence implements Persistence, AutoCloseable {
    private final Path file;
    private FileOutputStream raw;
    private Writer out;

    public FileAppendPersistence(Path file) {
        this.file = file;
        try {
            if (file.getParent() != null) Files.createDirectories(file.getParent());
            open();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void open() throws IOException {
        this.raw = new FileOutputStream(file.toFile(), true);
        this.out = new OutputStreamWriter(raw, StandardCharsets.UTF_8);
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
    public synchronized void rewrite(List<ReplicationLog.Entry> entries) {
        try {
            out.close();
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            try (FileOutputStream f = new FileOutputStream(tmp.toFile(), false);
                 Writer w = new OutputStreamWriter(f, StandardCharsets.UTF_8)) {
                for (ReplicationLog.Entry e : entries) {
                    w.write(Json.line(e));
                    w.write('\n');
                }
                w.flush();
                f.getFD().sync();
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            open();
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

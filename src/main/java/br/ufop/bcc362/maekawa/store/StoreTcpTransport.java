package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.Json;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Transporte TCP do Cluster Store, mesma estrutura do TcpTransport do Sync (uma mensagem
 * JSON por linha, conexao de saida persistente por destino conhecido, reconexao com espera
 * fixa) mas falando StoreMessage em vez de Message: os dois protocolos nao se misturam no fio.
 */
public final class StoreTcpTransport implements StoreTransport {
    private static final long RECONNECT_MS = 500;

    private final String self;
    private final int listenPort;
    private final Function<String, InetSocketAddress> resolver;
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
    private final LinkedBlockingQueue<StoreMessage> inbox = new LinkedBlockingQueue<>();
    private final Map<String, Outbound> outbound = new ConcurrentHashMap<>();
    private final Map<String, BufferedWriter> replyChannels = new ConcurrentHashMap<>();
    private volatile boolean running;
    private ServerSocket server;

    public StoreTcpTransport(String self, int listenPort, Function<String, InetSocketAddress> resolver) {
        this.self = self;
        this.listenPort = listenPort;
        this.resolver = resolver;
    }

    @Override
    public String self() {
        return self;
    }

    @Override
    public void send(StoreMessage m) {
        InetSocketAddress addr = resolver.apply(m.to());
        if (addr != null) {
            outbound.computeIfAbsent(m.to(), to -> new Outbound(to, addr)).queue.add(m);
            return;
        }
        BufferedWriter reply = replyChannels.get(m.to());
        if (reply == null) throw new IllegalStateException(self + ": sem rota para " + m.to());
        pool.submit(() -> {
            try {
                writeLine(reply, m);
            } catch (IOException e) {
                System.err.println(self + ": falha ao responder a " + m.to() + ": " + e.getMessage());
            }
        });
    }

    @Override
    public void start(Consumer<StoreMessage> handler) {
        running = true;
        if (listenPort > 0) {
            try {
                server = new ServerSocket(listenPort);
            } catch (IOException e) {
                throw new IllegalStateException("nao consegui ouvir em " + listenPort, e);
            }
            pool.submit(this::acceptLoop);
        }
        pool.submit(() -> {
            while (running) {
                try {
                    handler.accept(inbox.take());
                } catch (InterruptedException e) {
                    return;
                } catch (RuntimeException e) {
                    System.err.println(self + ": erro no handler: " + e);
                    e.printStackTrace(System.err);
                }
            }
        });
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                s.setTcpNoDelay(true);
                pool.submit(() -> readLoop(s));
            } catch (IOException e) {
                if (running) System.err.println(self + ": accept falhou: " + e.getMessage());
            }
        }
    }

    private void readLoop(Socket s) {
        try (s;
             BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter out = new BufferedWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8))) {
            String line;
            while (running && (line = in.readLine()) != null) {
                if (line.isBlank()) continue;
                StoreMessage m = Json.MAPPER.readValue(line, StoreMessage.class);
                replyChannels.put(m.from(), out);
                inbox.add(m);
            }
        } catch (IOException e) {
            // par fechou; nada a fazer alem de encerrar esta conexao
        }
    }

    private static void writeLine(BufferedWriter out, StoreMessage m) throws IOException {
        synchronized (out) {
            out.write(Json.line(m));
            out.write('\n');
            out.flush();
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            if (server != null) server.close();
        } catch (IOException ignored) {
        }
        outbound.values().forEach(Outbound::close);
        pool.shutdownNow();
    }

    private final class Outbound {
        final String to;
        final InetSocketAddress addr;
        final LinkedBlockingQueue<StoreMessage> queue = new LinkedBlockingQueue<>();
        volatile Socket socket;

        Outbound(String to, InetSocketAddress addr) {
            this.to = to;
            this.addr = addr;
            pool.submit(this::writeLoop);
        }

        void writeLoop() {
            BufferedWriter out = null;
            StoreMessage pending = null;
            while (running) {
                try {
                    if (out == null) {
                        socket = new Socket();
                        socket.connect(new InetSocketAddress(addr.getHostString(), addr.getPort()), 2000);
                        socket.setTcpNoDelay(true);
                        out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                        Socket s = socket;
                        pool.submit(() -> readLoop(s));
                    }
                    if (pending == null) pending = queue.take();
                    writeLine(out, pending);
                    pending = null;
                } catch (InterruptedException e) {
                    return;
                } catch (IOException e) {
                    out = null;
                    closeSocket();
                    try {
                        Thread.sleep(RECONNECT_MS);
                    } catch (InterruptedException ie) {
                        return;
                    }
                }
            }
        }

        void closeSocket() {
            try {
                if (socket != null) socket.close();
            } catch (IOException ignored) {
            }
        }

        void close() {
            closeSocket();
        }
    }
}

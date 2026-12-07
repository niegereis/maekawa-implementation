package br.ufop.bcc362.maekawa.store;

import br.ufop.bcc362.maekawa.common.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * API HTTP de um membro do Cluster Store, para o painel ao vivo controlar e observar os
 * experimentos da familia de falha F2. So JDK (com.sun.net.httpserver), mesmo padrao do
 * ObserverHttp.
 *
 * GET  /status   epoca, se e primario, contador de R, chance de queda configurada, se esta
 *                caido e por que, tamanho do log, quorum, modo de confirmacao e se esta sincronizando
 * GET  /read     leitura LOCAL de R neste membro (contador, seq, epoca): nao consulta quorum
 * GET  /log      entradas do log deste membro (seq, epoca, request_id, op, committed)
 * GET  /events   eventos recentes deste membro (STORE_CRASH, STORE_PROMOTED, STORE_COMMIT...)
 * POST /fault     {"point": "idle"|"received_unconfirmed"|"during_propagation"}
 *                 "idle" cai agora; os outros dois armam para o proximo WRITE que este no
 *                 processar como primario (os 3 momentos da familia F2 do enunciado)
 * POST /crash     cai agora, qualquer que seja o motivo (equivalente a ?point=idle)
 * POST /revive    volta a responder (simula o restart do processo)
 * POST /chance    {"value": 0.0..1.0} chance de cair a cada WRITE recebido como primario
 * GET  /healthz   "ok"
 *
 * Todas as respostas levam Access-Control-Allow-Origin (HTTP_CORS_ORIGIN, padrao "*").
 */
public final class StoreHttp implements AutoCloseable {
    private final StoreNode node;
    private final HttpServer server;
    private final String corsOrigin;

    public StoreHttp(StoreNode node, int port, String corsOrigin) throws IOException {
        this.node = node;
        this.corsOrigin = corsOrigin;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/status", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("GET")) {
                send(ex, 405, Map.of("error", "use GET"));
                return;
            }
            send(ex, 200, node.status());
        });
        server.createContext("/fault", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("POST")) {
                send(ex, 405, Map.of("error", "use POST"));
                return;
            }
            String raw = field(ex, "point");
            StoreFaultPoint point;
            try {
                point = raw == null ? null : StoreFaultPoint.valueOf(raw.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                point = null;
            }
            if (point == null) {
                send(ex, 400, Map.of("error", "point deve ser idle, received_unconfirmed ou during_propagation"));
                return;
            }
            node.armFault(point);
            send(ex, 200, node.status());
        });
        server.createContext("/crash", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("POST")) {
                send(ex, 405, Map.of("error", "use POST"));
                return;
            }
            node.crashNow("manual via /crash");
            send(ex, 200, node.status());
        });
        server.createContext("/revive", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("POST")) {
                send(ex, 405, Map.of("error", "use POST"));
                return;
            }
            node.revive();
            send(ex, 200, node.status());
        });
        server.createContext("/chance", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("POST")) {
                send(ex, 405, Map.of("error", "use POST"));
                return;
            }
            String raw = field(ex, "value");
            Double value = null;
            try {
                if (raw != null) value = Double.parseDouble(raw.trim());
            } catch (NumberFormatException ignored) {
                // tratado abaixo como ausente/invalido
            }
            if (value == null || value < 0 || value > 1) {
                send(ex, 400, Map.of("error", "value deve ser um numero entre 0 e 1"));
                return;
            }
            node.setCrashChance(value);
            send(ex, 200, node.status());
        });
        server.createContext("/read", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("GET")) {
                send(ex, 405, Map.of("error", "use GET"));
                return;
            }
            send(ex, 200, node.read());
        });
        server.createContext("/log", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("GET")) {
                send(ex, 405, Map.of("error", "use GET"));
                return;
            }
            send(ex, 200, Map.of("member", node.status().get("name"), "entries", node.history()));
        });
        server.createContext("/events", ex -> {
            if (preflight(ex)) return;
            if (!ex.getRequestMethod().equals("GET")) {
                send(ex, 405, Map.of("error", "use GET"));
                return;
            }
            send(ex, 200, Map.of("member", node.status().get("name"), "events", node.events()));
        });
        server.createContext("/healthz", ex -> {
            if (preflight(ex)) return;
            send(ex, 200, Map.of("status", "ok"));
        });
    }

    public void start() {
        server.start();
    }

    /** Porta efetiva (util com port 0 nos testes). */
    public int port() {
        return server.getAddress().getPort();
    }

    /** Le o campo da query (?point=idle) ou do corpo JSON ({"point": "idle"}); query tem precedencia. */
    private static String field(HttpExchange ex, String name) throws IOException {
        String raw = ex.getRequestURI().getRawQuery();
        if (raw != null) {
            for (String kv : raw.split("&")) {
                int i = kv.indexOf('=');
                if (i >= 0 && kv.substring(0, i).equals(name)) return kv.substring(i + 1);
            }
        }
        byte[] bytes;
        try (InputStream in = ex.getRequestBody()) {
            bytes = in.readNBytes(4096);
        }
        if (bytes.length == 0) return null;
        try {
            JsonNode body = Json.MAPPER.readTree(bytes);
            if (body != null && body.has(name) && !body.get(name).isNull()) return body.get(name).asText();
        } catch (IOException ignored) {
            // corpo nao e JSON: trata como campo ausente
        }
        return null;
    }

    private boolean preflight(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", corsOrigin);
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
        if (!ex.getRequestMethod().equals("OPTIONS")) return false;
        ex.sendResponseHeaders(204, -1);
        ex.close();
        return true;
    }

    private static void send(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = Json.line(body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

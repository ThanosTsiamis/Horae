package io.github.thanostsiamis.horae.extensions.lock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/** In-process Coordination Lease API stub with optimistic-concurrency checks. */
final class FakeKubernetesServer implements AutoCloseable {

    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpServer server;
    private final AtomicInteger versions = new AtomicInteger();
    private String lease;
    private volatile boolean failNextPut;
    private volatile int forcedGetStatus;
    private volatile String forcedGetBody;
    private volatile String lastAuthorization;

    FakeKubernetesServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    String holder() throws IOException {
        if (lease == null) {
            return null;
        }
        JsonNode node = mapper.readTree(lease);
        JsonNode holder = node.path("spec").get("holderIdentity");
        return holder == null ? null : holder.asText();
    }

    String lastAuthorization() {
        return lastAuthorization;
    }

    void failNextPut() {
        failNextPut = true;
    }

    void failNextGet(int status, String body) {
        forcedGetStatus = status;
        forcedGetBody = body;
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            lastAuthorization = exchange.getRequestHeaders().getFirst("Authorization");
            String path = exchange.getRequestURI().getPath();
            boolean resource = path.endsWith("/leases") == false;
            switch (exchange.getRequestMethod()) {
                case "GET" -> {
                    if (forcedGetStatus != 0) {
                        int status = forcedGetStatus;
                        String body = forcedGetBody;
                        forcedGetStatus = 0;
                        forcedGetBody = null;
                        respond(exchange, status, body == null ? "" : body);
                    } else if (lease == null || !resource) {
                        respond(exchange, 404, "");
                    } else {
                        respond(exchange, 200, lease);
                    }
                }
                case "POST" -> {
                    if (lease != null) {
                        respond(exchange, 409, "AlreadyExists");
                        return;
                    }
                    JsonNode node = mapper.readTree(exchange.getRequestBody().readAllBytes());
                    ObjectNode stored = ((ObjectNode) node).deepCopy();
                    stored.withObject("metadata").put("resourceVersion", Integer.toString(versions.incrementAndGet()));
                    lease = mapper.writeValueAsString(stored);
                    respond(exchange, 201, lease);
                }
                case "PUT" -> {
                    if (failNextPut) {
                        failNextPut = false;
                        respond(exchange, 409, "Conflict (injected)");
                        return;
                    }
                    JsonNode request = mapper.readTree(exchange.getRequestBody().readAllBytes());
                    String expected = request.path("metadata").path("resourceVersion").asText(null);
                    String current = currentVersion();
                    if (expected == null || !expected.equals(current)) {
                        respond(exchange, 409, "Conflict");
                        return;
                    }
                    ObjectNode stored = ((ObjectNode) request).deepCopy();
                    stored.withObject("metadata").put("resourceVersion", Integer.toString(versions.incrementAndGet()));
                    lease = mapper.writeValueAsString(stored);
                    respond(exchange, 200, lease);
                }
                case "DELETE" -> {
                    JsonNode options = mapper.readTree(exchange.getRequestBody().readAllBytes());
                    String expected = options.path("preconditions").path("resourceVersion").asText(null);
                    if (lease == null) {
                        respond(exchange, 404, "");
                    } else if (expected == null || !expected.equals(currentVersion())) {
                        respond(exchange, 409, "Conflict");
                    } else {
                        lease = null;
                        respond(exchange, 200, "");
                    }
                }
                default -> respond(exchange, 405, "MethodNotAllowed");
            }
        }
    }

    private String currentVersion() throws IOException {
        return lease == null ? null : mapper.readTree(lease).path("metadata").path("resourceVersion").asText(null);
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

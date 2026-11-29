package io.github.thanostsiamis.horae.extensions.lock;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** HTTP stub implementing only the S3 GET/PUT/DELETE conditional-write behaviour used here. */
final class FakeS3Server implements AutoCloseable {

    private record Stored(String body, String etag) {
    }

    private static final String BUCKET_PREFIX = "/test-bucket/";

    private final HttpServer server;
    private final Map<String, Stored> objects = new ConcurrentHashMap<>();
    private final AtomicInteger etags = new AtomicInteger();

    FakeS3Server() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    boolean exists(String key) {
        return objects.containsKey(key);
    }

    /** Injects a corrupt lock object so error handling can be exercised. */
    void putRaw(String key, String body) {
        objects.put(key, new Stored(body, "\"" + etags.incrementAndGet() + "\""));
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            if (!path.startsWith(BUCKET_PREFIX)) {
                respond(exchange, 404, error("NoSuchKey"));
                return;
            }
            String key = path.substring(BUCKET_PREFIX.length());
            switch (exchange.getRequestMethod()) {
                case "GET" -> {
                    Stored stored = objects.get(key);
                    if (stored == null) {
                        respond(exchange, 404, error("NoSuchKey"));
                    } else {
                        exchange.getResponseHeaders().add("ETag", stored.etag());
                        exchange.getResponseHeaders().add("Content-Type", "text/plain");
                        respond(exchange, 200, stored.body());
                    }
                }
                case "PUT" -> {
                    String ifNoneMatch = exchange.getRequestHeaders().getFirst("If-None-Match");
                    String ifMatch = exchange.getRequestHeaders().getFirst("If-Match");
                    Stored current = objects.get(key);
                    if ("*".equals(ifNoneMatch) && current != null) {
                        respond(exchange, 412, error("PreconditionFailed"));
                        return;
                    }
                    if (ifMatch != null && (current == null || !ifMatch.equals(current.etag()))) {
                        respond(exchange, 412, error("PreconditionFailed"));
                        return;
                    }
                    String body = decode(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                    String etag = "\"" + etags.incrementAndGet() + "\"";
                    objects.put(key, new Stored(body, etag));
                    exchange.getResponseHeaders().add("ETag", etag);
                    respond(exchange, 200, "");
                }
                case "DELETE" -> {
                    String ifMatch = exchange.getRequestHeaders().getFirst("If-Match");
                    Stored current = objects.get(key);
                    if (current == null) {
                        respond(exchange, 404, error("NoSuchKey"));
                    } else if (ifMatch != null && !ifMatch.equals(current.etag())) {
                        respond(exchange, 412, error("PreconditionFailed"));
                    } else {
                        objects.remove(key);
                        exchange.sendResponseHeaders(204, -1);
                    }
                }
                default -> respond(exchange, 405, error("MethodNotAllowed"));
            }
        }
    }

    /** AWS SDK v2 may send aws-chunked bodies even with checksums "when required". */
    private static String decode(String body) {
        if (!body.matches("(?s)^[0-9a-fA-F]+;chunk-signature=.*")) {
            return body;
        }
        StringBuilder decoded = new StringBuilder();
        int pos = 0;
        while (pos < body.length()) {
            int endOfLine = body.indexOf('\n', pos);
            if (endOfLine < 0) {
                break;
            }
            String sizeField = body.substring(pos, endOfLine).trim();
            int size = Integer.parseInt(sizeField.split(";", 2)[0], 16);
            pos = endOfLine + 1;
            if (size == 0) {
                break;
            }
            decoded.append(body, pos, Math.min(pos + size, body.length()));
            pos += size;
            while (pos < body.length() && (body.charAt(pos) == '\r' || body.charAt(pos) == '\n')) {
                pos++;
            }
        }
        return decoded.toString();
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static String error(String code) {
        return "<Error><Code>" + code + "</Code><Message>stub</Message></Error>";
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

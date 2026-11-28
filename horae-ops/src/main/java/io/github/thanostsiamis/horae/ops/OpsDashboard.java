package io.github.thanostsiamis.horae.ops;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.api.failure.ReplayResult;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.ManagementApi;
import io.github.thanostsiamis.horae.ops.json.Json;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Small embedded operations dashboard built only on the JDK's
 * {@code com.sun.net.httpserver}. No servlet container, no framework, no templates.
 *
 * <p>Endpoints: {@code GET /health}, {@code GET /api/schedules},
 * {@code GET /api/dead-letters}, {@code POST /api/dead-letters/{id}/replay} and
 * {@code GET /} for a self-contained HTML page. Port 0 selects a free port; call
 * {@link #port()} after {@link #start()} to discover it.</p>
 */
public final class OpsDashboard implements AutoCloseable {

    private static final int MAX_ROWS = 1000;

    private static final Pattern REPLAY_PATH =
            Pattern.compile("^/api/dead-letters/([^/]+)/replay$");
    private static final String JSON = "application/json; charset=utf-8";
    private static final String HTML = "text/html; charset=utf-8";

    private final OpsService service;
    private final String host;
    private final int configuredPort;
    private final String token;
    private final java.util.function.Function<String, Actor> actorResolver;
    private ExecutorService executor;
    private HttpServer server;
    private volatile int boundPort = -1;

    /** Primary constructor: the controller depends on a service, never on a store. */
    public OpsDashboard(OpsService service, String host, int port, String token) {
        this(service, host, port, token, ignored -> Actor.system());
    }

    /** Maps the bearer token to an Actor so RBAC and audit can attribute each request. */
    public OpsDashboard(OpsService service, String host, int port, String token,
                        java.util.function.Function<String, Actor> actorResolver) {
        this.service = Objects.requireNonNull(service, "service");
        this.host = Objects.requireNonNull(host, "host");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port must be between 0 and 65535");
        }
        if (!isLoopback(host) && (token == null || token.isBlank())) {
            throw new IllegalArgumentException("a non-loopback dashboard requires a token");
        }
        this.configuredPort = port;
        this.token = token;
        this.actorResolver = actorResolver;
    }

    private static boolean isLoopback(String host) {
        return host.equals("127.0.0.1") || host.equals("localhost")
                || host.equals("::1") || host.equals("[::1]");
    }

    public void start() {
        if (server != null) {
            return;
        }
        try {
            if (executor == null || executor.isShutdown() || executor.isTerminated()) {
                executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory());
            }
            HttpServer http = HttpServer.create(new InetSocketAddress(host, configuredPort), 0);
            http.createContext("/", this::route);
            http.setExecutor(executor);
            http.start();
            server = http;
            boundPort = http.getAddress().getPort();
        } catch (IOException e) {
            throw new IllegalStateException("failed to start ops dashboard on " + host + ":" + configuredPort, e);
        }
    }

    /** The port actually bound, or the configured port when not started yet. */
    public int port() {
        return boundPort >= 0 ? boundPort : configuredPort;
    }

    public boolean isRunning() {
        return server != null;
    }

    public void stop() {
        HttpServer current = server;
        server = null;
        boundPort = -1;
        if (current != null) {
            current.stop(0);
        }
        ExecutorService pool = executor;
        executor = null;
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    @Override
    public void close() {
        stop();
    }

    private void route(HttpExchange exchange) throws IOException {
        String supplied = requestToken(exchange);
        if (token != null && (supplied == null || !java.security.MessageDigest.isEqual(
                token.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                supplied.getBytes(java.nio.charset.StandardCharsets.UTF_8)))) {
            byte[] body = "{\"error\":\"unauthorized\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", JSON);
            exchange.sendResponseHeaders(401, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
            return;
        }
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod();
            if (path.equals("/")) {
                if (!method.equals("GET")) {
                    methodNotAllowed(exchange, "GET");
                    return;
                }
                send(exchange, 200, HTML, page());
                return;
            }
            if (path.equals("/health")) {
                if (!method.equals("GET")) {
                    methodNotAllowed(exchange, "GET");
                    return;
                }
                send(exchange, 200, JSON, health());
                return;
            }
            if (path.equals("/api/schedules")) {
                if (!method.equals("GET")) {
                    methodNotAllowed(exchange, "GET");
                    return;
                }
                String rawQuery = exchange.getRequestURI().getRawQuery();
                io.github.thanostsiamis.horae.api.Page<ScheduleSnapshot> page =
                        service.schedules(actorFor(exchange), pageRequest(rawQuery));
                exchange.getResponseHeaders().add("X-Total-Count", String.valueOf(page.total()));
                send(exchange, 200, JSON, renderSchedules(page.items()));
                return;
            }
            if (path.equals("/api/dead-letters")) {
                if (!method.equals("GET")) {
                    methodNotAllowed(exchange, "GET");
                    return;
                }
                String rawQuery = exchange.getRequestURI().getRawQuery();
                io.github.thanostsiamis.horae.api.Page<DeadLetterEntry> page =
                        service.deadLetters(actorFor(exchange), pageRequest(rawQuery));
                exchange.getResponseHeaders().add("X-Total-Count", String.valueOf(page.total()));
                send(exchange, 200, JSON, renderDeadLetters(page.items()));
                return;
            }
            Matcher replay = REPLAY_PATH.matcher(path);
            if (replay.matches()) {
                if (!method.equals("POST")) {
                    methodNotAllowed(exchange, "POST");
                    return;
                }
                replay(exchange, replay.group(1));
                return;
            }
            send(exchange, 404, JSON, "{\"error\":\"not found\"}");
        } catch (RuntimeException e) {
            // Never echo internal exception text to an HTTP client.
            send(exchange, 500, JSON, "{\"error\":\"internal error\"}");
        }
    }

    private void replay(HttpExchange exchange, String rawId) throws IOException {
        String origin = exchange.getRequestHeaders().getFirst("Origin");
        String host = exchange.getRequestHeaders().getFirst("Host");
        if (origin != null && host != null && !sameOrigin(origin, host)) {
            send(exchange, 403, JSON, "{\"error\":\"cross-origin request rejected\"}");
            return;
        }
        String deadId = URLDecoder.decode(rawId, StandardCharsets.UTF_8);
        String notBeforeText = queryParameter(exchange.getRequestURI().getRawQuery(), "notBefore");
        Instant notBefore;
        try {
            notBefore = notBeforeText == null ? null : Instant.parse(notBeforeText);
        } catch (RuntimeException e) {
            send(exchange, 400, JSON, "{\"error\":\"invalid notBefore timestamp\"}");
            return;
        }
        ReplayResult result = service.replay(actorFor(exchange), deadId, notBefore);
        String body = "{\"deadId\":" + quote(result.deadId())
                + ",\"accepted\":" + result.accepted()
                + ",\"notBefore\":" + instant(result.notBefore())
                + ",\"message\":" + quote(result.message() == null ? "" : result.message()) + "}";
        send(exchange, result.accepted() ? 200 : 404, JSON, body);
    }

    private static String requestToken(HttpExchange exchange) {
        String header = exchange.getRequestHeaders().getFirst("X-Horae-Token");
        if (header != null && !header.isBlank()) {
            return header;
        }
        String authorization = exchange.getRequestHeaders().getFirst("Authorization");
        if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return authorization.substring(7).trim();
        }
        return null;
    }

    private Actor actorFor(HttpExchange exchange) {
        if (actorResolver == null) {
            return null;
        }
        return actorResolver.apply(requestToken(exchange));
    }

    private static boolean sameOrigin(String origin, String host) {
        try {
            java.net.URI source = java.net.URI.create(origin);
            java.net.URI target = java.net.URI.create("http://" + host);
            String originHost = source.getHost();
            return originHost != null && originHost.equalsIgnoreCase(target.getHost())
                    && ports(source) == ports(target)
                    && (source.getScheme() == null || source.getScheme().equalsIgnoreCase(target.getScheme()));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static int ports(java.net.URI uri) {
        return uri.getPort() < 0 ? ("https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80) : uri.getPort();
    }

    private io.github.thanostsiamis.horae.api.PageRequest pageRequest(String rawQuery) {
        return new io.github.thanostsiamis.horae.api.PageRequest(rowLimit(rawQuery), rowOffset(rawQuery));
    }

    private long rowOffset(String rawQuery) {
        String raw = queryParameter(rawQuery, "offset");
        if (raw == null) {
            return 0;
        }
        try {
            return Math.max(0, Long.parseLong(raw));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private int rowLimit(String rawQuery) {
        String raw = queryParameter(rawQuery, "limit");
        if (raw == null) {
            return MAX_ROWS;
        }
        try {
            return Math.max(1, Math.min(MAX_ROWS, Integer.parseInt(raw)));
        } catch (NumberFormatException e) {
            return MAX_ROWS;
        }
    }

    private String health() {
        io.github.thanostsiamis.horae.ops.model.HealthStatus status = service.health();
        String state = String.valueOf(status.state());
        String overall = "STARTED".equalsIgnoreCase(state) ? "UP" : "DOWN";
        return "{\"status\":" + quote(overall) + ",\"scheduler\":" + quote(status.state())
                + ", \"schedules\":" + status.schedules()
                + ", \"deadLetters\":" + status.deadLetters() + "}";
    }

    private String renderSchedules(List<ScheduleSnapshot> snapshots) {
        StringBuilder out = new StringBuilder("[");
        for (int i = 0; i < snapshots.size(); i++) {
            ScheduleSnapshot snapshot = snapshots.get(i);
            if (i > 0) {
                out.append(',');
            }
            out.append("{\"id\":").append(quote(String.valueOf(snapshot.id())))
                    .append(",\"jobId\":").append(quote(String.valueOf(snapshot.jobId())))
                    .append(",\"tenant\":").append(quote(snapshot.tenant() == null ? "" : snapshot.tenant()))
                    .append(",\"nextFireAt\":").append(instant(snapshot.nextFireAt()))
                    .append(",\"paused\":").append(snapshot.paused())
                    .append(",\"owner\":").append(snapshot.owner() == null ? "null" : quote(snapshot.owner()))
                    .append(",\"consecutiveFailures\":").append(snapshot.consecutiveFailures())
                    .append(",\"successfulRuns\":").append(snapshot.successfulRuns())
                    .append(",\"failedRuns\":").append(snapshot.failedRuns())
                    .append('}');
        }
        return out.append(']').toString();
    }

    private String renderDeadLetters(List<DeadLetterEntry> entries) {
        StringBuilder out = new StringBuilder("[");
        for (int i = 0; i < entries.size(); i++) {
            DeadLetterEntry entry = entries.get(i);
            if (i > 0) {
                out.append(',');
            }
            out.append("{\"deadId\":").append(quote(entry.deadId()))
                    .append(",\"jobId\":").append(quote(String.valueOf(entry.jobId())))
                    .append(",\"scheduleId\":").append(quote(String.valueOf(entry.scheduleId())))
                    .append(",\"error\":").append(quote(entry.error() == null ? "" : entry.error()))
                    .append(",\"attempts\":").append(entry.attempts())
                    .append(",\"condition\":").append(quote(entry.exhaustedCondition() == null ? "" : entry.exhaustedCondition()))
                    .append(",\"deadLetteredAt\":").append(instant(entry.deadLetteredAt()))
                    .append(",\"expiresAt\":").append(instant(entry.expiresAt()))
                    .append('}');
        }
        return out.append(']').toString();
    }

    private static String queryParameter(String rawQuery, String name) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return null;
        }
        for (String pair : rawQuery.split("&")) {
            int equals = pair.indexOf('=');
            String key = equals < 0 ? pair : pair.substring(0, equals);
            if (key.equals(name)) {
                return equals < 0 ? "" : URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static void methodNotAllowed(HttpExchange exchange, String allowed) throws IOException {
        exchange.getResponseHeaders().set("Allow", allowed);
        send(exchange, 405, JSON, "{\"error\":\"method not allowed\"}");
    }

    private static void send(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String quote(String value) {
        return "\"" + Json.escape(value) + "\"";
    }

    private static String instant(Instant value) {
        return value == null ? "null" : quote(value.toString());
    }

    private static String page() {
        return """
                <!doctype html>
                <html lang="en">
                <head>
                  <meta charset="utf-8">
                  <meta name="viewport" content="width=device-width, initial-scale=1">
                  <title>Horae Ops</title>
                  <style>
                    body { font: 14px/1.5 system-ui, sans-serif; margin: 2rem; color: #1b1f24; background: #fafbfc; }
                    h1 { font-size: 1.4rem; } h2 { font-size: 1.05rem; margin-top: 2rem; }
                    table { border-collapse: collapse; width: 100%; background: white; }
                    th, td { border: 1px solid #d8dee4; padding: .4rem .6rem; text-align: left; }
                    th { background: #f0f3f6; } button { cursor: pointer; }
                    .muted { color: #6a737d; }
                  </style>
                </head>
                <body>
                  <h1>Horae operations</h1>
                  <p><label>Token <input id="token" type="password" autocomplete="off" size="24"></label></p>
                  <p class="muted" id="health">Loading health...</p>
                  <h2>Schedules</h2>
                  <table id="schedules"><thead><tr>
                    <th>Id</th><th>Job</th><th>Next fire</th><th>Paused</th><th>Owner</th><th>OK</th><th>Failed</th>
                  </tr></thead><tbody></tbody></table>
                  <h2>Dead letters</h2>
                  <table id="dead"><thead><tr>
                    <th>Id</th><th>Job</th><th>Attempts</th><th>Error</th><th>Action</th>
                  </tr></thead><tbody></tbody></table>
                  <script>
                    const put = (td, value) => {
                      if (value instanceof Node) td.appendChild(value);
                      else td.appendChild(document.createTextNode(value == null ? '' : String(value)));
                    };
                    function rows(tableId, values) {
                      const body = document.querySelector('#' + tableId + ' tbody');
                      body.textContent = '';
                      values.forEach(value => {
                        const tr = document.createElement('tr');
                        value.forEach(v => { const td = document.createElement('td'); put(td, v); tr.appendChild(td); });
                        body.appendChild(tr);
                      });
                    }
                    const headers = () => {
                      const value = document.getElementById('token').value.trim();
                      return value ? {'X-Horae-Token': value} : {};
                    };
                    async function refresh() {
                      const health = await (await fetch('/health', {headers: headers()})).json();
                      document.getElementById('health').textContent =
                        'status ' + health.status + ' | ' + health.schedules + ' schedules | ' + health.deadLetters + ' dead letters';
                      const schedules = await (await fetch('/api/schedules', {headers: headers()})).json();
                      rows('schedules', schedules.map(s => [s.id, s.jobId, s.nextFireAt, s.paused, s.owner, s.successfulRuns, s.failedRuns]));
                      const dead = await (await fetch('/api/dead-letters', {headers: headers()})).json();
                      rows('dead', dead.map(d => {
                        const tr = [d.deadId, d.jobId, d.attempts, d.error];
                        const button = document.createElement('button');
                        button.textContent = 'Replay';
                        button.onclick = async () => {
                          const response = await fetch('/api/dead-letters/' + encodeURIComponent(d.deadId) + '/replay', {method: 'POST', headers: headers()});
                          if (response.ok) refresh(); else alert((await response.json()).error || 'replay failed');
                        };
                        return [...tr, button];
                      }));
                    }
                    document.getElementById('token').addEventListener('change', refresh);
                    refresh();
                  </script>
                </body>
                </html>
                """;
    }
}

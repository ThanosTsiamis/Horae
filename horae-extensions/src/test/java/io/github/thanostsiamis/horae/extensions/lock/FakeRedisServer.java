package io.github.thanostsiamis.horae.extensions.lock;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tiny RESP2 stub implementing exactly the commands RedisLockProvider uses.
 * EVAL is recognized by the Lua script text (renew contains PEXPIRE, release contains DEL).
 */
final class FakeRedisServer implements AutoCloseable {

    private record Value(String token, Instant expiresAt) {
    }

    private final ServerSocket server;
    private final Map<String, Value> values = new ConcurrentHashMap<>();
    private final Thread acceptor;
    private volatile boolean running = true;

    FakeRedisServer() throws IOException {
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        acceptor = Thread.ofPlatform().daemon(true).name("fake-redis-accept").start(this::acceptLoop);
    }

    int port() {
        return server.getLocalPort();
    }

    String value(String key) {
        Value current = values.get(key);
        return current == null ? null : current.token();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = server.accept();
                Thread.ofPlatform().daemon(true).name("fake-redis-client").start(() -> serve(socket));
            } catch (IOException e) {
                if (running) {
                    throw new RuntimeException(e);
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket; InputStream in = socket.getInputStream(); OutputStream out = socket.getOutputStream()) {
            while (running) {
                List<String> command = readCommand(in);
                if (command == null) {
                    return;
                }
                byte[] reply = reply(command);
                out.write(reply);
                out.flush();
            }
        } catch (IOException ignored) {
            // client disconnected
        }
    }

    private byte[] reply(List<String> command) {
        String name = command.getFirst().toUpperCase(java.util.Locale.ROOT);
        return switch (name) {
            case "PING" -> "+PONG\r\n".getBytes(StandardCharsets.UTF_8);
            case "SET" -> set(command);
            case "EVAL" -> eval(command);
            case "GET" -> bulk(values.get(command.get(1)));
            case "DEL" -> integer(values.remove(command.get(1)) == null ? 0 : 1);
            case "PTTL" -> {
                Value current = values.get(command.get(1));
                long ttl = current == null ? -2
                        : Math.max(0, current.expiresAt().toEpochMilli() - System.currentTimeMillis());
                yield integer(ttl);
            }
            default -> ("-ERR unsupported command " + name + "\r\n").getBytes(StandardCharsets.UTF_8);
        };
    }

    private byte[] set(List<String> command) {
        String key = command.get(1);
        String token = command.get(2);
        long ttl = Long.parseLong(command.get(command.size() - 1));
        boolean nx = command.stream().anyMatch(arg -> "NX".equalsIgnoreCase(arg));
        synchronized (values) {
            Value current = values.get(key);
            if (nx && current != null && current.expiresAt().isAfter(Instant.now())) {
                return "$-1\r\n".getBytes(StandardCharsets.UTF_8);
            }
            values.put(key, new Value(token, Instant.now().plusMillis(ttl)));
        }
        return "+OK\r\n".getBytes(StandardCharsets.UTF_8);
    }

    private byte[] eval(List<String> command) {
        String script = command.get(1);
        String key = command.get(3);
        String token = command.get(4);
        synchronized (values) {
            Value current = values.get(key);
            boolean owned = current != null && current.token().equals(token)
                    && current.expiresAt().isAfter(Instant.now());
            if (!owned) {
                return integer(0);
            }
            if (script.contains("PEXPIRE")) {
                long ttl = Long.parseLong(command.get(5));
                values.put(key, new Value(token, Instant.now().plusMillis(ttl)));
                return integer(1);
            }
            if (script.contains("DEL")) {
                values.remove(key);
                return integer(1);
            }
            return ("-ERR unknown script\r\n").getBytes(StandardCharsets.UTF_8);
        }
    }

    private static byte[] integer(long value) {
        return (":" + value + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bulk(Value value) {
        if (value == null || !value.expiresAt().isAfter(Instant.now())) {
            return "$-1\r\n".getBytes(StandardCharsets.UTF_8);
        }
        byte[] bytes = value.token().getBytes(StandardCharsets.UTF_8);
        byte[] prefix = ("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8);
        byte[] result = new byte[prefix.length + bytes.length + 2];
        System.arraycopy(prefix, 0, result, 0, prefix.length);
        System.arraycopy(bytes, 0, result, prefix.length, bytes.length);
        result[result.length - 2] = '\r';
        result[result.length - 1] = '\n';
        return result;
    }

    private static List<String> readCommand(InputStream in) throws IOException {
        int type = in.read();
        if (type < 0) {
            return null;
        }
        if (type != '*') {
            throw new IOException("Expected RESP array, got " + (char) type);
        }
        int count = Integer.parseInt(line(in));
        List<String> args = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            if (in.read() != '$') {
                throw new IOException("Expected bulk string");
            }
            int length = Integer.parseInt(line(in));
            byte[] bytes = in.readNBytes(length);
            line(in); // trailing CRLF
            args.add(new String(bytes, StandardCharsets.UTF_8));
        }
        return args;
    }

    private static String line(InputStream in) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        while (true) {
            int value = in.read();
            if (value < 0) {
                throw new IOException("Truncated RESP command");
            }
            if (value == '\n') {
                byte[] raw = bytes.toByteArray();
                int length = raw.length > 0 && raw[raw.length - 1] == '\r' ? raw.length - 1 : raw.length;
                return new String(raw, 0, length, StandardCharsets.UTF_8);
            }
            bytes.write(value);
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            server.close();
        } catch (IOException ignored) {
            // best effort
        }
    }
}

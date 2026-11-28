package io.github.thanostsiamis.horae.extensions.lock;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Minimal RESP2 client: just enough commands for SET NX PX, EVAL, GET and DEL.
 * One connection per provider, one command at a time; a dead connection is
 * transparently reopened and the command retried once.
 */
final class RespClient implements AutoCloseable {

    private final String host;
    private final int port;
    private final int connectTimeoutMillis;
    private final int readTimeoutMillis;
    private Socket socket;
    private InputStream in;
    private OutputStream out;
    private boolean closed;

    RespClient(String host, int port, int connectTimeoutMillis, int readTimeoutMillis) {
        this.host = host;
        this.port = port;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.readTimeoutMillis = readTimeoutMillis;
    }

    synchronized Object command(String... args) {
        return execute(args);
    }

    synchronized Object eval(String script, int keyCount, String... args) {
        String[] command = new String[3 + args.length];
        command[0] = "EVAL";
        command[1] = script;
        command[2] = Integer.toString(keyCount);
        System.arraycopy(args, 0, command, 3, args.length);
        return execute(command);
    }

    private Object execute(String[] args) {
        if (closed) {
            throw new RedisException("Redis client is closed");
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                ensureConnected();
                write(args);
                return readReply();
            } catch (IOException e) {
                disconnect();
                if (attempt == 1) {
                    throw new RedisException("Redis command failed: " + args[0], e);
                }
            }
        }
        throw new RedisException("Redis command failed: " + args[0]);
    }

    private void ensureConnected() throws IOException {
        if (socket != null && socket.isConnected() && !socket.isClosed()) {
            return;
        }
        Socket created = new Socket();
        try {
            created.connect(new InetSocketAddress(host, port), connectTimeoutMillis);
            created.setSoTimeout(readTimeoutMillis);
            created.setTcpNoDelay(true);
            socket = created;
            in = created.getInputStream();
            out = created.getOutputStream();
        } catch (IOException e) {
            created.close();
            throw e;
        }
    }

    private void write(String[] args) throws IOException {
        StringBuilder builder = new StringBuilder("*" + args.length + "\r\n");
        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            builder.append('$').append(bytes.length).append("\r\n").append(arg).append("\r\n");
        }
        out.write(builder.toString().getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private Object readReply() throws IOException {
        int type = in.read();
        if (type < 0) {
            throw new IOException("Redis connection closed");
        }
        String line = readLine();
        return switch (type) {
            case '+' -> line;
            case '-' -> throw new RedisException("Redis error: " + line);
            case ':' -> Long.parseLong(line);
            case '$' -> {
                long length = Long.parseLong(line);
                if (length < 0) {
                    yield null;
                }
                if (length > Integer.MAX_VALUE) {
                    throw new IOException("Redis bulk reply too large: " + length);
                }
                byte[] bytes = in.readNBytes((int) length);
                if (bytes.length != length || in.read() != '\r' || in.read() != '\n') {
                    throw new IOException("Truncated Redis bulk reply");
                }
                yield new String(bytes, StandardCharsets.UTF_8);
            }
            case '*' -> {
                long count = Long.parseLong(line);
                if (count < 0) {
                    yield null;
                }
                List<Object> values = new ArrayList<>();
                for (long i = 0; i < count; i++) {
                    values.add(readReply());
                }
                yield values;
            }
            default -> throw new IOException("Unexpected Redis reply type: " + (char) type);
        };
    }

    private String readLine() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        while (true) {
            int value = in.read();
            if (value < 0) {
                throw new IOException("Truncated Redis reply");
            }
            if (value == '\n') {
                byte[] raw = bytes.toByteArray();
                int length = raw.length > 0 && raw[raw.length - 1] == '\r' ? raw.length - 1 : raw.length;
                return new String(raw, 0, length, StandardCharsets.UTF_8);
            }
            bytes.write(value);
        }
    }

    private void disconnect() {
        Socket current = socket;
        socket = null;
        in = null;
        out = null;
        if (current != null) {
            try {
                current.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        disconnect();
    }
}

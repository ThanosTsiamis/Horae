package io.github.thanostsiamis.horae.extensions.event;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * RabbitMQ publisher with per-message publisher confirms and bounded retries.
 * A failed confirm closes the channel so the next attempt reconnects from a clean state.
 */
public final class RabbitMqEventPublisher implements EventPublisher {

    /** Small seam around the broker channel; also lets tests exercise confirm/retry logic. */
    interface AmqpChannel extends AutoCloseable {
        void enableConfirms() throws IOException;

        void publish(String exchange, String routingKey, AMQP.BasicProperties properties, byte[] body)
                throws IOException;

        void awaitConfirms(long timeoutMillis) throws IOException, InterruptedException, TimeoutException;

        @Override
        void close();
    }

    private final Supplier<AmqpChannel> channels;
    private final String exchange;
    private final Function<String, String> routingKey;
    private final int maxAttempts;
    private final long confirmTimeoutMillis;
    private AmqpChannel channel;

    RabbitMqEventPublisher(Supplier<AmqpChannel> channels, String exchange,
                                   Function<String, String> routingKey, int maxAttempts,
                                   Duration confirmTimeout) {
        this.channels = channels;
        this.exchange = exchange;
        this.routingKey = routingKey;
        this.maxAttempts = maxAttempts;
        this.confirmTimeoutMillis = confirmTimeout.toMillis();
    }

    public static Builder builder(String host, String exchange) {
        return new Builder(host, exchange);
    }

    @Override
    public synchronized void publish(String topic, Map<String, String> headers, String payload) {
        if (topic == null || topic.isBlank()) {
            throw HoraeException.invalidArgument("topic must not be blank");
        }
        Objects.requireNonNull(payload, "payload");
        Map<String, Object> amqpHeaders = new HashMap<>();
        if (headers != null) {
            headers.forEach((name, value) -> {
                if (name != null && value != null) {
                    amqpHeaders.put(name, value);
                }
            });
        }
        AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder()
                .contentType("text/plain")
                .contentEncoding("UTF-8")
                .deliveryMode(2)
                .headers(amqpHeaders)
                .build();
        byte[] body = payload.getBytes(StandardCharsets.UTF_8);
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                AmqpChannel current = channel();
                current.enableConfirms();
                current.publish(exchange, routingKey.apply(topic), properties, body);
                current.awaitConfirms(confirmTimeoutMillis);
                return;
            } catch (IOException | InterruptedException | TimeoutException | RuntimeException e) {
                invalidate();
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (attempt == maxAttempts) {
                    throw new HoraeException("PUBLISH_FAILED",
                            "RabbitMQ publish to " + topic + " failed after " + maxAttempts + " attempts", e);
                }
            }
        }
    }

    private AmqpChannel channel() {
        if (channel == null) {
            channel = channels.get();
        }
        return channel;
    }

    private void invalidate() {
        if (channel != null) {
            try {
                channel.close();
            } catch (RuntimeException ignored) {
                // the channel is already unusable
            }
            channel = null;
        }
    }

    @Override
    public synchronized void close() {
        invalidate();
    }

    private static final class RealChannel implements AmqpChannel {
        private final Connection connection;
        private final Channel channel;

        private RealChannel(Connection connection, Channel channel) {
            this.connection = connection;
            this.channel = channel;
        }

        @Override
        public void enableConfirms() throws IOException {
            channel.confirmSelect();
        }

        @Override
        public void publish(String exchange, String routingKey, AMQP.BasicProperties properties, byte[] body)
                throws IOException {
            channel.basicPublish(exchange, routingKey, properties, body);
        }

        @Override
        public void awaitConfirms(long timeoutMillis) throws IOException, InterruptedException, TimeoutException {
            channel.waitForConfirmsOrDie(timeoutMillis);
        }

        @Override
        public void close() {
            try {
                channel.close();
            } catch (IOException | TimeoutException ignored) {
                // best effort
            }
            try {
                connection.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    /** Explicit broker credentials and limits; no environment-based defaults. */
    public static final class Builder {
        private final String host;
        private final String exchange;
        private int port = 5672;
        private String username;
        private String password;
        private String virtualHost = "/";
        private int connectionTimeoutMillis = 5_000;
        private int maxAttempts = 3;
        private Duration confirmTimeout = Duration.ofSeconds(5);
        private Function<String, String> routingKey = topic -> topic;

        private Builder(String host, String exchange) {
            this.host = LockText.requireNotBlank(host, "host");
            this.exchange = Objects.requireNonNull(exchange, "exchange");
        }

        public Builder port(int port) {
            if (port < 1 || port > 65_535) {
                throw HoraeException.invalidArgument("invalid RabbitMQ port");
            }
            this.port = port;
            return this;
        }

        public Builder credentials(String username, String password) {
            this.username = Objects.requireNonNull(username, "username");
            this.password = Objects.requireNonNull(password, "password");
            return this;
        }

        public Builder virtualHost(String virtualHost) {
            this.virtualHost = Objects.requireNonNull(virtualHost, "virtualHost");
            return this;
        }

        public Builder connectionTimeoutMillis(int connectionTimeoutMillis) {
            if (connectionTimeoutMillis < 1) {
                throw HoraeException.invalidArgument("connection timeout must be positive");
            }
            this.connectionTimeoutMillis = connectionTimeoutMillis;
            return this;
        }

        public Builder routingKey(Function<String, String> routingKey) {
            this.routingKey = Objects.requireNonNull(routingKey, "routingKey");
            return this;
        }

        public Builder confirmTimeout(Duration confirmTimeout) {
            this.confirmTimeout = Objects.requireNonNull(confirmTimeout, "confirmTimeout");
            if (confirmTimeout.isZero() || confirmTimeout.isNegative()) {
                throw HoraeException.invalidArgument("confirmTimeout must be positive");
            }
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            if (maxAttempts < 1) {
                throw HoraeException.invalidArgument("maxAttempts must be at least 1");
            }
            this.maxAttempts = maxAttempts;
            return this;
        }

        public RabbitMqEventPublisher build() {
            if (username == null || password == null) {
                throw new IllegalArgumentException("RabbitMQ username and password must be configured explicitly");
            }
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(host);
            factory.setPort(port);
            factory.setUsername(username);
            factory.setPassword(password);
            factory.setVirtualHost(virtualHost);
            factory.setConnectionTimeout(connectionTimeoutMillis);
            Supplier<AmqpChannel> supplier = () -> {
                try {
                    Connection connection = factory.newConnection();
                    Channel channel = connection.createChannel();
                    RealChannel real = new RealChannel(connection, channel);
                    return real;
                } catch (IOException | TimeoutException e) {
                    throw new HoraeException("PUBLISH_FAILED", "Cannot connect to RabbitMQ at " + host, e);
                }
            };
            return new RabbitMqEventPublisher(supplier, exchange, routingKey, maxAttempts, confirmTimeout);
        }
    }
}

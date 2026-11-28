package io.github.thanostsiamis.horae.extensions.lock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.LockProvider;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Kubernetes Coordination Lease locks via the REST API, using only {@link HttpClient}.
 *
 * <p>Every update carries the lease's {@code resourceVersion} as an optimistic
 * concurrency precondition (HTTP 409 means another writer won). Expiry is derived from
 * {@code renewTime + leaseDurationSeconds}; a holder whose lease expired cannot renew,
 * and a late release cannot delete a newer holder's identity.
 */
public final class KubernetesLeaseLockProvider implements LockProvider {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final URI baseUri;
    private final String token;
    private final String namespace;
    private final HttpClient http;
    private final Clock clock;
    private final Duration requestTimeout;
    private final int maxAttempts;

    private KubernetesLeaseLockProvider(URI baseUri, String token, String namespace, HttpClient http,
                                        Clock clock, Duration requestTimeout, int maxAttempts) {
        this.baseUri = baseUri;
        this.token = token;
        this.namespace = namespace;
        this.http = http;
        this.clock = clock;
        this.requestTimeout = requestTimeout;
        this.maxAttempts = maxAttempts;
    }

    /**
     * @param baseUri API server root, e.g. {@code https://kubernetes.default.svc} or a stub URL
     * @param token   bearer token; blank means no Authorization header (useful for stubs)
     */
    public static Builder builder(URI baseUri, String token) {
        return new Builder(baseUri, token);
    }

    @Override
    public Optional<LockHandle> tryLock(String key, String owner, Duration ttl) {
        LockTokens.requireText(key, "key");
        LockTokens.requireText(owner, "owner");
        LockTokens.requirePositive(ttl);
        String leaseName = leaseName(key);
        String tokenValue = LockTokens.newToken(owner);
        int seconds = seconds(ttl);
        URI collection = collectionUrl();
        URI resource = resourceUrl(leaseName);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            HttpResponse<String> current = send("GET", resource, null);
            Instant now = clock.instant();
            if (current.statusCode() == 404) {
                String body = leaseJson(leaseName, null, tokenValue, seconds, now, now, 0);
                HttpResponse<String> created = send("POST", collection, body);
                if (created.statusCode() == 201 || created.statusCode() == 200) {
                    return handle(key, owner, tokenValue);
                }
                if (created.statusCode() == 409) {
                    continue;
                }
                throw unexpected("create", created.statusCode(), created.body());
            }
            if (current.statusCode() != 200) {
                throw unexpected("read", current.statusCode(), current.body());
            }
            LeaseState state = parse(current.body());
            if (!state.isValid(now) || state.holder() == null || state.holder().isBlank()) {
                String body = leaseJson(leaseName, state.resourceVersion(), tokenValue, seconds,
                        now, now, state.transitions() + 1);
                HttpResponse<String> updated = send("PUT", resource, body);
                if (updated.statusCode() == 200) {
                    return handle(key, owner, tokenValue);
                }
                if (updated.statusCode() == 409) {
                    continue;
                }
                throw unexpected("acquire", updated.statusCode(), updated.body());
            }
            return Optional.empty();
        }
        return Optional.empty();
    }

    private boolean renew(String key, String tokenValue, Duration ttl) {
        URI resource = resourceUrl(leaseName(key));
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            HttpResponse<String> current = send("GET", resource, null);
            if (current.statusCode() == 404) {
                return false;
            }
            if (current.statusCode() != 200) {
                throw unexpected("read", current.statusCode(), current.body());
            }
            LeaseState state = parse(current.body());
            Instant now = clock.instant();
            if (!tokenValue.equals(state.holder()) || !state.isValid(now)) {
                return false;
            }
            String body = leaseJson(leaseName(key), state.resourceVersion(), tokenValue, seconds(ttl),
                    state.acquireTime() == null ? now : state.acquireTime(), now, state.transitions());
            HttpResponse<String> updated = send("PUT", resource, body);
            if (updated.statusCode() == 200) {
                return true;
            }
            if (updated.statusCode() == 409) {
                continue;
            }
            throw unexpected("renew", updated.statusCode(), updated.body());
        }
        return false;
    }

    private boolean release(String key, String tokenValue) {
        URI resource = resourceUrl(leaseName(key));
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            HttpResponse<String> current = send("GET", resource, null);
            if (current.statusCode() == 404) {
                return true;
            }
            if (current.statusCode() != 200) {
                throw unexpected("read", current.statusCode(), current.body());
            }
            LeaseState state = parse(current.body());
            if (!tokenValue.equals(state.holder())) {
                return false;
            }
            String body = deleteJson(state.resourceVersion());
            HttpResponse<String> deleted = send("DELETE", resource, body);
            if (deleted.statusCode() == 200 || deleted.statusCode() == 202 || deleted.statusCode() == 404) {
                return true;
            }
            if (deleted.statusCode() == 409) {
                continue;
            }
            throw unexpected("delete", deleted.statusCode(), deleted.body());
        }
        return false;
    }

    private Optional<LockHandle> handle(String key, String owner, String tokenValue) {
        return Optional.of(new LeaseHandle(key, owner, tokenValue, this::renew, this::release));
    }

    private HttpResponse<String> send(String method, URI uri, String body) {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(requestTimeout)
                .header("Accept", "application/json");
        if (token != null && !token.isBlank()) {
            request.header("Authorization", "Bearer " + token);
        }
        if (body == null) {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json");
            request.method(method, HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        }
        try {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new HoraeException("K8S_LOCK_ERROR", "Interrupted while calling Kubernetes API", e);
        } catch (IOException e) {
            throw new HoraeException("K8S_LOCK_ERROR", "Kubernetes API call failed: " + uri, e);
        }
    }

    private URI collectionUrl() {
        return URI.create(baseUri + "/apis/coordination.k8s.io/v1/namespaces/" + namespace + "/leases");
    }

    private URI resourceUrl(String leaseName) {
        return URI.create(collectionUrl() + "/" + leaseName);
    }

    private static String leaseJson(String name, String resourceVersion, String holder, int seconds,
                                    Instant acquireTime, Instant renewTime, int transitions) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("apiVersion", "coordination.k8s.io/v1");
        root.put("kind", "Lease");
        ObjectNode metadata = root.putObject("metadata");
        metadata.put("name", name);
        if (resourceVersion != null) {
            metadata.put("resourceVersion", resourceVersion);
        }
        ObjectNode spec = root.putObject("spec");
        spec.put("holderIdentity", holder);
        spec.put("leaseDurationSeconds", seconds);
        spec.put("acquireTime", acquireTime.toString());
        spec.put("renewTime", renewTime.toString());
        spec.put("leaseTransitions", transitions);
        return write(root);
    }

    private static String deleteJson(String resourceVersion) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("apiVersion", "v1");
        root.put("kind", "DeleteOptions");
        root.putObject("preconditions").put("resourceVersion", resourceVersion);
        return write(root);
    }

    private static String write(ObjectNode node) {
        try {
            return MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new HoraeException("K8S_LOCK_ERROR", "Cannot serialize Lease JSON", e);
        }
    }

    private static LeaseState parse(String body) {
        try {
            JsonNode root = MAPPER.readTree(body);
            JsonNode metadata = root.path("metadata");
            JsonNode spec = root.path("spec");
            String resourceVersion = metadata.hasNonNull("resourceVersion")
                    ? metadata.get("resourceVersion").asText() : null;
            String holder = spec.hasNonNull("holderIdentity") ? spec.get("holderIdentity").asText() : null;
            Integer seconds = spec.hasNonNull("leaseDurationSeconds")
                    ? spec.get("leaseDurationSeconds").asInt() : null;
            Instant renewTime = instant(spec, "renewTime");
            Instant acquireTime = instant(spec, "acquireTime");
            int transitions = spec.hasNonNull("leaseTransitions") ? spec.get("leaseTransitions").asInt() : 0;
            return new LeaseState(resourceVersion, holder, seconds, renewTime, acquireTime, transitions);
        } catch (JsonProcessingException e) {
            throw new HoraeException("K8S_LOCK_ERROR", "Cannot parse Lease JSON: " + body, e);
        }
    }

    private static Instant instant(JsonNode spec, String field) {
        if (!spec.hasNonNull(field)) {
            return null;
        }
        return Instant.parse(spec.get(field).asText());
    }

    private static int seconds(Duration ttl) {
        long millis = ttl.toMillis();
        long seconds = (millis + 999) / 1_000;
        return (int) Math.min(Integer.MAX_VALUE, Math.max(1, seconds));
    }

    private static String leaseName(String key) {
        String sanitized = key.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9.-]", "-");
        sanitized = sanitized.replaceAll("^[.-]+|[.-]+$", "");
        if (sanitized.length() > 63) {
            sanitized = sanitized.substring(0, 63).replaceAll("[.-]+$", "");
        }
        if (sanitized.isEmpty()) {
            sanitized = "lock";
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new HoraeException("K8S_LOCK_ERROR", "SHA-256 unavailable", e);
        }
        byte[] hash = digest.digest(key.getBytes(StandardCharsets.UTF_8));
        return "horae-" + HexFormat.of().formatHex(hash, 0, 8) + "-" + sanitized;
    }

    private static HoraeException unexpected(String operation, int status, String body) {
        return new HoraeException("K8S_LOCK_ERROR",
                "Kubernetes lease " + operation + " returned " + status + ": " + body);
    }

    private record LeaseState(String resourceVersion, String holder, Integer durationSeconds,
                              Instant renewTime, Instant acquireTime, int transitions) {
        boolean isValid(Instant now) {
            return renewTime != null && durationSeconds != null
                    && renewTime.plusSeconds(durationSeconds).isAfter(now);
        }
    }

    /** Explicit API endpoint, token, namespace and HTTP client; no in-cluster discovery. */
    public static final class Builder {
        private final URI baseUri;
        private final String token;
        private String namespace = "default";
        private HttpClient http;
        private Clock clock = Clock.systemUTC();
        private Duration requestTimeout = Duration.ofSeconds(2);
        private int maxAttempts = 3;

        private Builder(URI baseUri, String token) {
            URI validated = Objects.requireNonNull(baseUri, "baseUri");
            String scheme = validated.getScheme();
            if (!"http".equals(scheme) && !"https".equals(scheme)) {
                throw HoraeException.invalidArgument("baseUri must be http or https");
            }
            String normalized = validated.toString().endsWith("/")
                    ? validated.toString().substring(0, validated.toString().length() - 1)
                    : validated.toString();
            this.baseUri = URI.create(normalized);
            this.token = token == null ? "" : token;
        }

        public Builder namespace(String namespace) {
            this.namespace = LockTokens.requireText(namespace, "namespace");
            return this;
        }

        public Builder httpClient(HttpClient http) {
            this.http = Objects.requireNonNull(http, "http");
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
            if (requestTimeout.isZero() || requestTimeout.isNegative()) {
                throw HoraeException.invalidArgument("requestTimeout must be positive");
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

        public KubernetesLeaseLockProvider build() {
            HttpClient client = http == null
                    ? HttpClient.newBuilder().connectTimeout(requestTimeout).build() : http;
            return new KubernetesLeaseLockProvider(baseUri, token, namespace, client, clock,
                    requestTimeout, maxAttempts);
        }
    }
}

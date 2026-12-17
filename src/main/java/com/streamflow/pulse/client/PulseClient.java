package com.streamflow.pulse.client;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.streamflow.pulse.client.exceptions.PulseApiException;
import com.streamflow.pulse.client.exceptions.PulseAuthException;
import com.streamflow.pulse.client.exceptions.PulseClientException;
import com.streamflow.pulse.client.exceptions.PulseNotFoundException;
import com.streamflow.pulse.client.exceptions.PulseRateLimitException;
import com.streamflow.pulse.client.exceptions.PulseValidationException;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.function.LongConsumer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Official Java client for the StreamFlow Pulse REST API.
 *
 * <p>Built on {@code java.net.http.HttpClient} (JDK 11+) so the only runtime
 * dependency is Jackson (which is on every Spring Boot / Quarkus / Micronaut
 * classpath already). Targets JDK 17 LTS as the floor — the broadest
 * enterprise reach.
 *
 * <h2>Quick start</h2>
 *
 * <pre>{@code
 * PulseClient client = PulseClient.builder()
 *         .baseUrl("http://localhost:9090")
 *         .build();
 *
 * client.auth().login("alice", "secret");
 *
 * for (Map<String, Object> pipeline : client.pipelines().list()) {
 *     System.out.println(pipeline.get("name"));
 * }
 * }</pre>
 *
 * <h2>Authentication</h2>
 *
 * Three patterns are supported:
 *
 * <ol>
 *   <li><b>Username + password</b>: call {@link AuthResource#login(String, String)}.
 *       The returned JWT is cached on the client for subsequent calls.</li>
 *   <li><b>Pre-minted JWT</b>: set via {@link Builder#token(String)}. Used for
 *       CI / service-account flows where the token is minted out-of-band.</li>
 *   <li><b>Token rotation</b>: call {@link #setToken(String)} from a background
 *       refresh loop. Long-running daemons should persist the {@code refreshToken}
 *       returned by {@code login()} and call
 *       {@link AuthResource#refresh(String)} before the JWT expires (default 1 h
 *       TTL).</li>
 * </ol>
 *
 * <h2>Thread safety</h2>
 *
 * Instances are thread-safe. The internal {@link HttpClient} pools connections;
 * a single {@code PulseClient} can be shared across an entire application.
 *
 * <h2>Spec source of truth</h2>
 *
 * Every method corresponds 1:1 to an endpoint in the Pulse OpenAPI 3.1 spec
 * ({@code streamflow-pulse/src/main/resources/openapi/openapi.yaml}). Drift is
 * caught at PR time by the in-tree spec invariant tests (B-103).
 */
public final class PulseClient implements AutoCloseable {

    private static final String USER_AGENT = "pulse-client-java/2.7.9";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    /** Methods safe to retry on a transient 5xx / transport error. */
    private static final Set<String> IDEMPOTENT = Set.of("GET", "HEAD", "PUT", "DELETE", "OPTIONS");

    private final String baseUrl;
    private final HttpClient http;
    private final ObjectMapper mapper;
    private final Duration timeout;

    // Opt-in retry policy (off by default — see Builder.maxRetries).
    private final int maxRetries;
    private final long retryBackoffMs;
    private final long retryMaxBackoffMs;
    private final Duration retryMaxBackoff;
    private final Clock clock;
    private final LongConsumer retryWait;
    private final Set<Integer> retryOnStatus;
    private final boolean retryNonIdempotent;

    private volatile String token;

    private final AuthResource auth;
    private final PipelinesResource pipelines;
    private final AgentsResource agents;
    private final TemplatesResource templates;
    private final UsersResource users;
    private final EventsResource events;
    private final IQResource iq;
    private final ModelsResource models;
    private final WasmResource wasm;
    private final ConnectorsResource connectors;
    private final PvscResource pvsc;
    private final EvalsResource evals;
    private final StreamsResource streams;

    private PulseClient(Builder b) {
        this(b, Clock.systemUTC(), PulseClient::sleepMs);
    }

    // Non-public seams keep retry tests independent of wall time and sleeping.
    PulseClient(Builder b, Clock clock, LongConsumer retryWait) {
        this.clock = Objects.requireNonNull(clock);
        this.retryWait = Objects.requireNonNull(retryWait);
        this.baseUrl = stripTrailingSlash(Objects.requireNonNull(b.baseUrl, "baseUrl is required"));
        this.token = b.token;
        this.timeout = b.timeout != null ? b.timeout : DEFAULT_TIMEOUT;
        this.mapper = b.mapper != null ? b.mapper : new ObjectMapper();
        this.http = b.httpClient != null
                ? b.httpClient
                : HttpClient.newBuilder()
                        .connectTimeout(this.timeout)
                        .build();
        this.maxRetries = Math.max(0, b.maxRetries);
        this.retryBackoffMs = b.retryBackoffMs;
        this.retryMaxBackoffMs = b.retryMaxBackoffMs;
        this.retryMaxBackoff = b.retryMaxBackoff;
        this.retryOnStatus = b.retryOnStatus;
        this.retryNonIdempotent = b.retryNonIdempotent;
        this.auth = new AuthResource(this);
        this.pipelines = new PipelinesResource(this);
        this.agents = new AgentsResource(this);
        this.templates = new TemplatesResource(this);
        this.users = new UsersResource(this);
        this.events = new EventsResource(this);
        this.iq = new IQResource(this);
        this.models = new ModelsResource(this);
        this.wasm = new WasmResource(this);
        this.connectors = new ConnectorsResource(this);
        this.pvsc = new PvscResource(this);
        this.evals = new EvalsResource(this);
        this.streams = new StreamsResource(this);
    }

    public static Builder builder() {
        return new Builder();
    }

    // ------------------------------------------------------------------
    // Resource accessors
    // ------------------------------------------------------------------
    public AuthResource auth() { return auth; }
    public PipelinesResource pipelines() { return pipelines; }
    public AgentsResource agents() { return agents; }
    public TemplatesResource templates() { return templates; }
    public UsersResource users() { return users; }
    public EventsResource events() { return events; }
    public IQResource iq() { return iq; }
    public ModelsResource models() { return models; }
    public WasmResource wasm() { return wasm; }
    /** {@code client.connectors()} — the connector catalogue (B-093 family + every native/bridged connector). */
    public ConnectorsResource connectors() { return connectors; }
    public PvscResource pvsc() { return pvsc; }
    public EvalsResource evals() { return evals; }
    public StreamsResource streams() { return streams; }

    /**
     * B-114 — open a bidirectional duplex channel to an agent.
     *
     * <p>Returns a {@link DuplexChannel} that streams events IN and receives
     * the agent's correlated outputs OUT on a single WebSocket — the
     * synchronous-decision path (fraud, pricing, A/B assignment). The endpoint
     * runs on the Pulse WebSocket port (REST port + 1); the URL is derived from
     * the client's {@code baseUrl} with the JWT attached as a {@code token}
     * query param.
     *
     * <p>The returned channel is {@link AutoCloseable} — use try-with-resources.
     * The connection is opened (and the server's {@code connected} handshake
     * awaited) lazily on the first {@link DuplexChannel#send} / blocking call,
     * so callers can construct + configure before connecting.
     *
     * <pre>{@code
     * try (DuplexChannel ch = client.duplex("fraud-detector")) {
     *     String cid = ch.send(Map.of("amount", 5000), "tx-1");
     *     Map<String, Object> out = ch.recv();   // out.get("correlation_id") == "tx-1"
     * }
     * }</pre>
     */
    public DuplexChannel duplex(String agentId) {
        if (agentId == null || agentId.isBlank()) {
            throw new IllegalArgumentException("agentId must be a non-empty string");
        }
        String url = DuplexChannel.deriveWsUrl(baseUrl, agentId, token);
        return new DuplexChannel(url, http, mapper);
    }

    // ------------------------------------------------------------------
    // Internal accessors used by EventsResource for SSE streaming. Package-
    // private — not part of the public surface.
    // ------------------------------------------------------------------
    String baseUrlInternal() { return baseUrl; }
    HttpClient httpClientInternal() { return http; }
    ObjectMapper mapperInternal() { return mapper; }
    Duration timeoutInternal() { return timeout; }

    // ------------------------------------------------------------------
    // Token management
    // ------------------------------------------------------------------
    /** The current bearer token, or {@code null} if none has been set. */
    public String getToken() { return token; }

    /** Sets the bearer token used by subsequent authenticated requests. */
    public void setToken(String token) { this.token = token; }

    // ------------------------------------------------------------------
    // Top-level endpoints
    // ------------------------------------------------------------------
    /**
     * {@code GET /api/pulse/version} — public, no JWT required. Returns the
     * Pulse server's build + version metadata.
     */
    public Map<String, Object> version() {
        return request("GET", "/api/pulse/version", null, false);
    }

    /** Closes the underlying HTTP client. After this call the instance must not be used. */
    @Override
    public void close() {
        // java.net.http.HttpClient doesn't expose close() until JDK 21,
        // and even then it's a no-op for the default pool. We keep the
        // method on the public surface for try-with-resources usage and
        // future-proofing.
    }

    // ------------------------------------------------------------------
    // Internal: request execution + error translation
    // ------------------------------------------------------------------
    /**
     * Runs {@link #requestOnce} under the opt-in retry policy. With retries off
     * ({@code maxRetries == 0}, the default) it makes exactly one attempt.
     */
    Map<String, Object> request(String method, String path, Object body, boolean authenticated) {
        int attempt = 0;
        while (true) {
            try {
                return requestOnce(method, path, body, authenticated);
            } catch (PulseClientException e) {
                if (attempt >= maxRetries) {
                    throw e;
                }
                Long delayMs = retryDelayMs(method, e, attempt);
                if (delayMs == null) {
                    throw e;
                }
                if (delayMs > 0) {
                    retryWait.accept(delayMs);
                }
                attempt++;
            }
        }
    }

    /**
     * The delay (ms) to wait before retrying {@code e} for {@code method}, or
     * {@code null} when it must not be retried. 429 → any method (honour
     * Retry-After); {@code retryOnStatus} 5xx + transport → idempotent methods
     * only (unless {@code retryNonIdempotent}); terminal 4xx / others → never.
     */
    private Long retryDelayMs(String method, PulseClientException e, int attempt) {
        if (e instanceof PulseRateLimitException rle) {
            if (rle.retryAfterSeconds().isPresent()) {
                Duration advice = Duration.ofSeconds(rle.retryAfterSeconds().get());
                if (advice.compareTo(retryMaxBackoff) > 0) {
                    return null; // propagate this response unchanged; never clip server advice
                }
                return advice.toMillis(); // Integer seconds fit safely in long milliseconds
            }
            return backoffMs(attempt);
        }
        boolean idempotent = IDEMPOTENT.contains(method.toUpperCase(Locale.ROOT)) || retryNonIdempotent;
        if (!idempotent) {
            return null;
        }
        if (e instanceof PulseApiException api) {
            return retryOnStatus.contains(api.statusCode()) ? backoffMs(attempt) : null;
        }
        if (e instanceof TransportException) {
            return backoffMs(attempt);
        }
        return null; // serialise / parse / interrupt — deterministic, not retried
    }

    /** Full-jitter exponential backoff: uniform in [0, min(max, base * 2^attempt)]. */
    private long backoffMs(int attempt) {
        long ceiling = Math.min(retryMaxBackoffMs, retryBackoffMs * (1L << Math.min(attempt, 20)));
        if (ceiling <= 0) {
            return 0L;
        }
        return (long) (java.util.concurrent.ThreadLocalRandom.current().nextDouble() * ceiling);
    }

    private static void sleepMs(long ms) {
        if (ms <= 0) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulseClientException("Interrupted during retry backoff", e);
        }
    }

    /**
     * A connection-level failure (DNS / connect / read). A private subclass of
     * {@link PulseClientException} so the retry layer can distinguish it from a
     * deterministic serialise / parse error (both of which also wrap an
     * {@link IOException}). Not part of the public surface — callers catch the
     * {@code PulseClientException} base.
     */
    private static final class TransportException extends PulseClientException {
        TransportException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private Map<String, Object> requestOnce(String method, String path, Object body, boolean authenticated) {
        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(timeout)
                .header("User-Agent", USER_AGENT)
                .header("Accept", "application/json");

        if (authenticated) {
            if (token == null || token.isEmpty()) {
                Map<String, Object> err = Map.of(
                        "error",
                        "No token set. Call client.auth().login(...) first or pass .token(...) to the builder.");
                throw new PulseAuthException(401, path, err);
            }
            reqBuilder.header("Authorization", "Bearer " + token);
        }

        if (body == null) {
            reqBuilder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            byte[] payload;
            try {
                payload = mapper.writeValueAsBytes(body);
            } catch (IOException e) {
                throw new PulseClientException("Failed to serialise request body for " + path, e);
            }
            reqBuilder.header("Content-Type", "application/json");
            reqBuilder.method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
        }

        HttpResponse<String> response;
        try {
            response = http.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new TransportException("HTTP transport failure on " + method + " " + path, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulseClientException("Interrupted while calling " + method + " " + path, e);
        }

        int status = response.statusCode();
        String responseBody = response.body();

        if (status == 204) {
            return Collections.emptyMap();
        }

        if (status >= 200 && status < 300) {
            if (responseBody == null || responseBody.isEmpty()) {
                return Collections.emptyMap();
            }
            try {
                Map<String, Object> parsed = mapper.readValue(responseBody, MAP_TYPE);
                return parsed != null ? parsed : Collections.emptyMap();
            } catch (IOException e) {
                throw new PulseClientException(
                        "Failed to parse JSON response from " + method + " " + path, e);
            }
        }

        // Non-2xx — translate to a typed exception
        throw translateError(status, path, response, responseBody);
    }

    /**
     * Issues a {@code multipart/form-data} POST and translates errors. Used by
     * {@link ModelsResource#upload}. {@code fileFieldName} names the binary
     * part; {@code formFields} are emitted as text parts in insertion order.
     */
    Map<String, Object> requestMultipart(String method, String path, String fileFieldName,
                                         String fileName, byte[] fileBytes,
                                         Map<String, String> formFields) {
        if (token == null || token.isEmpty()) {
            Map<String, Object> err = Map.of(
                    "error",
                    "No token set. Call client.auth().login(...) first or pass .token(...) to the builder.");
            throw new PulseAuthException(401, path, err);
        }

        String boundary = "----PulseJavaBoundary" + Long.toHexString(System.nanoTime());
        byte[] payload = buildMultipartBody(boundary, fileFieldName, fileName, fileBytes, formFields);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(timeout)
                .header("User-Agent", USER_AGENT)
                .header("Accept", "application/json")
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .method(method, HttpRequest.BodyPublishers.ofByteArray(payload))
                .build();

        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new PulseClientException("HTTP transport failure on " + method + " " + path, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulseClientException("Interrupted while calling " + method + " " + path, e);
        }

        int status = response.statusCode();
        String responseBody = response.body();

        if (status == 204) {
            return Collections.emptyMap();
        }
        if (status >= 200 && status < 300) {
            if (responseBody == null || responseBody.isEmpty()) {
                return Collections.emptyMap();
            }
            try {
                Map<String, Object> parsed = mapper.readValue(responseBody, MAP_TYPE);
                return parsed != null ? parsed : Collections.emptyMap();
            } catch (IOException e) {
                throw new PulseClientException(
                        "Failed to parse JSON response from " + method + " " + path, e);
            }
        }
        throw translateError(status, path, response, responseBody);
    }

    private static byte[] buildMultipartBody(String boundary, String fileFieldName, String fileName,
                                             byte[] fileBytes, Map<String, String> formFields) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        java.nio.charset.Charset utf8 = java.nio.charset.StandardCharsets.UTF_8;
        String dashBoundary = "--" + boundary + "\r\n";
        try {
            // Text fields first (insertion order preserved by LinkedHashMap).
            if (formFields != null) {
                for (Map.Entry<String, String> e : formFields.entrySet()) {
                    if (e.getValue() == null) continue;
                    out.write(dashBoundary.getBytes(utf8));
                    out.write(("Content-Disposition: form-data; name=\"" + e.getKey() + "\"\r\n\r\n")
                            .getBytes(utf8));
                    out.write(e.getValue().getBytes(utf8));
                    out.write("\r\n".getBytes(utf8));
                }
            }
            // Binary file part.
            out.write(dashBoundary.getBytes(utf8));
            out.write(("Content-Disposition: form-data; name=\"" + fileFieldName
                    + "\"; filename=\"" + fileName + "\"\r\n").getBytes(utf8));
            out.write("Content-Type: application/octet-stream\r\n\r\n".getBytes(utf8));
            out.write(fileBytes);
            out.write("\r\n".getBytes(utf8));
            // Closing boundary.
            out.write(("--" + boundary + "--\r\n").getBytes(utf8));
        } catch (IOException e) {
            // ByteArrayOutputStream never throws — guard for completeness.
            throw new PulseClientException("Failed to assemble multipart body", e);
        }
        return out.toByteArray();
    }

    private PulseApiException translateError(int status, String path, HttpResponse<String> response,
                                              String responseBody) {
        Map<String, Object> parsedBody = null;
        if (responseBody != null && !responseBody.isEmpty()) {
            try {
                parsedBody = status == 429
                        ? mapper.readerFor(MAP_TYPE)
                                .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                                .readValue(responseBody)
                        : mapper.readValue(responseBody, MAP_TYPE);
            } catch (IOException ignored) {
                // Body was not JSON — wrap as a single "error" field so callers
                // still get something useful out of getBody().
                Map<String, Object> raw = new HashMap<>();
                raw.put("error", responseBody.length() > 200 ? responseBody.substring(0, 200) : responseBody);
                parsedBody = raw;
            }
        }

        switch (status) {
            case 401:
                return new PulseAuthException(status, path, parsedBody);
            case 404:
                return new PulseNotFoundException(status, path, parsedBody);
            case 400:
                return new PulseValidationException(status, path, parsedBody);
            case 429: {
                Integer retryAfter = normalizedBodyAdvice(parsedBody);
                if (retryAfter == null) {
                    retryAfter = response.headers().firstValue("Retry-After")
                            .map(this::normalizedHeaderAdvice).orElse(null);
                }
                return new PulseRateLimitException(status, path, parsedBody, retryAfter);
            }
            default:
                return new PulseApiException(status, path, parsedBody);
        }
    }

    private static Integer normalizedBodyAdvice(Map<String, Object> body) {
        Object value = body == null ? null : body.get("retryAfterSeconds");
        if (!(value instanceof Number)) {
            return null;
        }
        try {
            BigDecimal seconds = new BigDecimal(value.toString());
            if (seconds.signum() < 0 || seconds.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
                return null;
            }
            return seconds.setScale(0, RoundingMode.CEILING).intValueExact();
        } catch (NumberFormatException | ArithmeticException ignored) {
            return null;
        }
    }

    private Integer normalizedHeaderAdvice(String header) {
        String value = header.trim();
        if (value.matches("[0-9]+")) {
            try {
                return Integer.valueOf(value);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        try {
            Duration remaining = Duration.between(clock.instant(),
                    ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
            if (remaining.isNegative() || remaining.isZero()) {
                return 0;
            }
            long seconds = remaining.getSeconds() + (remaining.getNano() == 0 ? 0 : 1);
            return seconds <= Integer.MAX_VALUE ? (int) seconds : null;
        } catch (DateTimeParseException | ArithmeticException ignored) {
            return null;
        }
    }

    private static String stripTrailingSlash(String url) {
        int end = url.length();
        while (end > 1 && url.charAt(end - 1) == '/') end--;
        return url.substring(0, end);
    }

    // ------------------------------------------------------------------
    // Resource classes — one per OpenAPI tag.
    // ------------------------------------------------------------------

    /** {@code client.auth()} — authentication + session management. */
    public static final class AuthResource {
        private final PulseClient client;
        AuthResource(PulseClient client) { this.client = client; }

        /**
         * {@code POST /api/auth/login} — exchanges username + password for a JWT.
         *
         * <p>On success, the returned token is cached on the parent client so
         * subsequent calls authenticate automatically.
         */
        public Map<String, Object> login(String username, String password) {
            Map<String, Object> body = Map.of("username", username, "password", password);
            Map<String, Object> response = client.request("POST", "/api/auth/login", body, false);
            cacheToken(response);
            return response;
        }

        /** {@code POST /api/auth/refresh} — exchanges a refresh token for a fresh JWT. */
        public Map<String, Object> refresh(String refreshToken) {
            Map<String, Object> body = Map.of("refreshToken", refreshToken);
            Map<String, Object> response = client.request("POST", "/api/auth/refresh", body, false);
            cacheToken(response);
            return response;
        }

        /** {@code GET /api/auth/organizations} — orgs the current user is a member of. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> organizations() {
            Map<String, Object> result = client.request("GET", "/api/auth/organizations", null, true);
            Object orgs = result.get("organizations");
            if (orgs instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /**
         * {@code POST /api/auth/switch-org} — switches the active organisation.
         * The new JWT (with updated orgId claim) is cached on the parent client.
         */
        public Map<String, Object> switchOrg(String orgId) {
            Map<String, Object> body = Map.of("orgId", orgId);
            Map<String, Object> response = client.request("POST", "/api/auth/switch-org", body, true);
            cacheToken(response);
            return response;
        }

        private void cacheToken(Map<String, Object> response) {
            Object token = response.get("accessToken");
            if (!(token instanceof String)) token = response.get("token");
            if (token instanceof String s && !s.isEmpty()) {
                client.setToken(s);
            }
        }
    }

    /** {@code client.pipelines()} — create / list / inspect / delete pipelines. */
    public static final class PipelinesResource {
        private final PulseClient client;
        PipelinesResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/pipelines} — every pipeline in the current org. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/pipelines", null, true);
            Object pipelines = result.get("pipelines");
            if (pipelines instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/pipelines/{id}} — one pipeline by id. */
        public Map<String, Object> get(String pipelineId) {
            return client.request("GET", "/api/pulse/pipelines/" + encode(pipelineId), null, true);
        }

        /**
         * {@code POST /api/pulse/pipelines} — creates + deploys a new pipeline.
         * The definition must follow the CreatePipelineRequest schema (see
         * openapi.yaml). At minimum: {@code name} + {@code nodes}.
         */
        public Map<String, Object> create(Map<String, Object> definition) {
            return client.request("POST", "/api/pulse/pipelines", definition, true);
        }

        /** {@code DELETE /api/pulse/pipelines/{id}} — tears down the pipeline. */
        public void delete(String pipelineId) {
            client.request("DELETE", "/api/pulse/pipelines/" + encode(pipelineId), null, true);
        }
    }

    /** {@code client.agents()} — list / get / update / delete deployed agents. */
    public static final class AgentsResource {
        private final PulseClient client;
        AgentsResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/agents} — every deployed agent in the current org. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/agents", null, true);
            Object agents = result.get("agents");
            if (agents instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/agents/{id}} — one agent by id. */
        public Map<String, Object> get(String agentId) {
            return client.request("GET", "/api/pulse/agents/" + encode(agentId), null, true);
        }

        /**
         * B-115 Phase 1 — {@code PUT /api/pulse/agents/{id}}: replace the agent's config.
         *
         * <p>{@code config} is the FULL agent config (not a partial merge) — at
         * minimum {@code name}; optional fields ({@code engineType},
         * {@code inputTopic}, {@code outputTopic}, {@code description},
         * {@code instances}, {@code monthlyBudget}, {@code config}) fall back
         * to safe defaults when omitted. See the {@code UpdateAgentRequest}
         * schema in {@code openapi.yaml}.
         *
         * <p>Today this triggers a full stop + persist + start cycle on the
         * engine side — the agent is briefly unavailable while the swap
         * happens. Existing state in the agent's keyed store is preserved.
         * Phase 2 (B-115-engine) will add atomic event-boundary swap so
         * hot-reloadable changes apply with no downtime.
         *
         * <p>Returns the post-update agent snapshot (same shape as {@link #get}).
         * Throws {@link com.streamflow.pulse.client.exceptions.PulseValidationException}
         * on a bad config, {@link com.streamflow.pulse.client.exceptions.PulseNotFoundException}
         * if the agent doesn't exist.
         */
        public Map<String, Object> update(String agentId, Map<String, Object> config) {
            return client.request("PUT", "/api/pulse/agents/" + encode(agentId), config, true);
        }

        /**
         * {@code DELETE /api/pulse/agents/{id}} — stop the agent + remove its
         * config row. The agent's keyed state store is also dropped. Requires
         * the {@code AGENT_DELETE} permission.
         */
        public void delete(String agentId) {
            client.request("DELETE", "/api/pulse/agents/" + encode(agentId), null, true);
        }
    }

    /**
     * {@code client.connectors()} — the connector catalogue (the B-093 analytics
     * family + every native / bridged connector), the same list the Pipeline
     * Studio palette and {@code pulse connectors list} show. Each entry is
     * {@code {subType, displayName, configFields}}; use the {@code subType} as a
     * sink/source node {@code type} in a pipeline definition deployed via
     * {@code client.pipelines().deploy(...)}. Bridged connectors appear only when
     * the enterprise bridge JAR is on the server classpath.
     */
    public static final class ConnectorsResource {
        private final PulseClient client;
        ConnectorsResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/connectors} — {@code {"sources": [...], "sinks": [...]}}. */
        public Map<String, Object> list() {
            return client.request("GET", "/api/pulse/connectors", null, true);
        }

        /** Just the sink connectors. */
        public List<Map<String, Object>> sinks() { return entries("sinks"); }

        /** Just the source connectors. */
        public List<Map<String, Object>> sources() { return entries("sources"); }

        @SuppressWarnings("unchecked")
        private List<Map<String, Object>> entries(String kind) {
            Object value = list().get(kind);
            if (value instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }
    }

    /** {@code client.templates()} — first-party pipeline template catalog. */
    public static final class TemplatesResource {
        private final PulseClient client;
        TemplatesResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/templates} — the 223+ first-party templates. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/templates", null, true);
            Object templates = result.get("templates");
            if (templates instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }
    }

    /** {@code client.users()} — user management (admin only). */
    public static final class UsersResource {
        private final PulseClient client;
        UsersResource(PulseClient client) { this.client = client; }

        /**
         * {@code GET /api/pulse/users} — every user in the current org. Requires
         * the caller to have the USERS_LIST permission (Owner / Platform Admin
         * personas by default — see B-105).
         */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/users", null, true);
            Object users = result.get("users");
            if (users instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }
    }

    /**
     * {@code client.models()} — B-112 embedded ML model registry.
     *
     * <p>Upload ONNX models that the streaming {@code mlPredict} operator scores
     * events against, in-process on the Pulse engine (no model-server hop).
     * Models are org-scoped; upload / delete require the ADMIN role.
     *
     * <pre>{@code
     * client.models().upload(new PulseClient.ModelsResource.UploadOptions()
     *         .name("fraud-classifier")
     *         .path(Path.of("./model.onnx"))
     *         .inputSchema(Map.of("amount", "float", "country", "string"))
     *         .outputSchema(Map.of("fraud_score", "float", "label", "string")));
     *
     * builder.fromTopic("transactions").mlPredict(new StreamBuilder.MlPredictOptions()
     *         .model("fraud-classifier")
     *         .inputFields(List.of("amount", "country"))
     *         .outputField("prediction")).toTopic("scored");
     * }</pre>
     */
    public static final class ModelsResource {
        private final PulseClient client;
        ModelsResource(PulseClient client) { this.client = client; }

        /**
         * {@code POST /api/pulse/ml-models} — upload (or replace) a model as
         * {@code multipart/form-data}: a binary {@code model} part plus text
         * fields {@code name}, {@code runtime}, and (when set) {@code inputSchema}
         * / {@code outputSchema} (each a JSON object string).
         *
         * <p>Supply the model bytes either by {@link UploadOptions#path(Path)} or
         * {@link UploadOptions#data(byte[])}. Replacing an existing name
         * hot-swaps the model with no agent restart.
         *
         * @return the persisted model metadata (name, runtime, sha256, version, …).
         */
        public Map<String, Object> upload(UploadOptions options) {
            Objects.requireNonNull(options, "options");
            if (options.name == null || options.name.isBlank()) {
                throw new IllegalArgumentException("name must be a non-empty string");
            }
            if ((options.path == null) == (options.data == null)) {
                throw new IllegalArgumentException("provide exactly one of 'path' or 'data'");
            }

            byte[] blob;
            String fileName;
            if (options.path != null) {
                try {
                    blob = java.nio.file.Files.readAllBytes(options.path);
                } catch (IOException e) {
                    throw new PulseClientException(
                            "Failed to read model file " + options.path, e);
                }
                java.nio.file.Path fn = options.path.getFileName();
                fileName = fn != null ? fn.toString() : options.name + ".onnx";
            } else {
                blob = options.data;
                fileName = options.name + ".onnx";
            }
            if (blob.length == 0) {
                throw new IllegalArgumentException("model bytes are empty");
            }

            String runtime = options.runtime != null ? options.runtime : "onnx";
            Map<String, String> form = new java.util.LinkedHashMap<>();
            form.put("name", options.name);
            form.put("runtime", runtime);
            ObjectMapper mapper = client.mapperInternal();
            try {
                if (options.inputSchema != null) {
                    form.put("inputSchema", mapper.writeValueAsString(options.inputSchema));
                }
                if (options.outputSchema != null) {
                    form.put("outputSchema", mapper.writeValueAsString(options.outputSchema));
                }
            } catch (IOException e) {
                throw new PulseClientException("Failed to serialise model schema", e);
            }

            return client.requestMultipart(
                    "POST", "/api/pulse/ml-models", "model", fileName, blob, form);
        }

        /** {@code GET /api/pulse/ml-models} — models registered for the caller's org. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/ml-models", null, true);
            Object models = result.get("models");
            if (models instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/ml-models/{name}} — metadata for one model. */
        public Map<String, Object> get(String name) {
            requireModelName(name);
            return client.request("GET", "/api/pulse/ml-models/" + encode(name), null, true);
        }

        /** {@code DELETE /api/pulse/ml-models/{name}} — remove a model (ADMIN). */
        public void delete(String name) {
            requireModelName(name);
            client.request("DELETE", "/api/pulse/ml-models/" + encode(name), null, true);
        }

        private static void requireModelName(String name) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("name must be a non-empty string");
            }
        }

        /** Options for {@link #upload(UploadOptions)}. Exactly one of path / data is required. */
        public static final class UploadOptions {
            String name;
            java.nio.file.Path path;
            byte[] data;
            String runtime;
            Map<String, String> inputSchema;
            Map<String, String> outputSchema;

            /** Model name referenced by {@code mlPredict(model=...)}. Required. */
            public UploadOptions name(String name) { this.name = name; return this; }
            /** Filesystem path to the {@code .onnx} file (alternative to {@link #data}). */
            public UploadOptions path(java.nio.file.Path path) { this.path = path; return this; }
            /** Raw model bytes (alternative to {@link #path}). */
            public UploadOptions data(byte[] data) { this.data = data; return this; }
            /** Model runtime — only {@code "onnx"} is supported today. Defaults to {@code "onnx"}. */
            public UploadOptions runtime(String runtime) { this.runtime = runtime; return this; }
            /** Ordered feature-name → type map used to pack the input tensor. */
            public UploadOptions inputSchema(Map<String, String> s) { this.inputSchema = s; return this; }
            /** Output-name → type map (informational). */
            public UploadOptions outputSchema(Map<String, String> s) { this.outputSchema = s; return this; }
        }
    }

    /**
     * {@code client.wasm()} — B-110 sandboxed WASM module registry.
     *
     * <p>Upload WebAssembly modules that the streaming {@code wasm} operator runs
     * over events, sandboxed in pure-Java Chicory on the engine (no host
     * syscalls, bounded linear memory). Any {@code wasm32} toolchain (Rust,
     * TinyGo, AssemblyScript, C) can author a module against the alloc/process
     * ABI. Modules are org-scoped; upload / delete require the ADMIN role.
     *
     * <pre>{@code
     * client.wasm().upload(new PulseClient.WasmResource.UploadOptions()
     *         .name("pii-redactor")
     *         .path(Path.of("./redactor.wasm")));
     *
     * builder.fromTopic("events").wasm(new StreamBuilder.WasmOptions()
     *         .module("pii-redactor")).toTopic("clean");
     * }</pre>
     */
    public static final class WasmResource {
        private final PulseClient client;
        WasmResource(PulseClient client) { this.client = client; }

        /**
         * {@code POST /api/pulse/wasm-modules} — upload (or replace) a module as
         * {@code multipart/form-data}: a binary {@code module} part plus text
         * fields {@code name} and (when set) {@code description}.
         *
         * <p>Supply the module bytes either by {@link UploadOptions#path(Path)} or
         * {@link UploadOptions#data(byte[])}. The module is validated (must parse,
         * import no host functions, export alloc/process/memory) before
         * persisting. Replacing an existing name hot-swaps it with no agent
         * restart.
         *
         * @return the persisted module metadata (name, sha256, version, …).
         */
        public Map<String, Object> upload(UploadOptions options) {
            Objects.requireNonNull(options, "options");
            if (options.name == null || options.name.isBlank()) {
                throw new IllegalArgumentException("name must be a non-empty string");
            }
            if ((options.path == null) == (options.data == null)) {
                throw new IllegalArgumentException("provide exactly one of 'path' or 'data'");
            }

            byte[] blob;
            String fileName;
            if (options.path != null) {
                try {
                    blob = java.nio.file.Files.readAllBytes(options.path);
                } catch (IOException e) {
                    throw new PulseClientException(
                            "Failed to read module file " + options.path, e);
                }
                java.nio.file.Path fn = options.path.getFileName();
                fileName = fn != null ? fn.toString() : options.name + ".wasm";
            } else {
                blob = options.data;
                fileName = options.name + ".wasm";
            }
            if (blob.length == 0) {
                throw new IllegalArgumentException("module bytes are empty");
            }

            // Reject a non-conforming module locally — before the HTTP round-trip —
            // so the caller gets the same client-side IllegalArgumentException as for
            // a bad argument, instead of a cryptic server 400 / runtime trap. Mirrors
            // the server's ChicoryWasmRunner.validateModule (must parse, import no
            // host functions, export alloc + process + memory).
            validateWasmModule(blob);

            Map<String, String> form = new java.util.LinkedHashMap<>();
            form.put("name", options.name);
            if (options.description != null) {
                form.put("description", options.description);
            }

            return client.requestMultipart(
                    "POST", "/api/pulse/wasm-modules", "module", fileName, blob, form);
        }

        /**
         * Client-side structural validation of a WASM module's bytes, mirroring the
         * server's {@code ChicoryWasmRunner.validateModule}. Inspects the binary
         * (does NOT execute it): checks the magic + version, walks the section table
         * to reject modules that import host functions (they must be a pure
         * sandbox), and confirms the module exports {@code alloc}, {@code process}
         * and {@code memory}.
         *
         * @throws IllegalArgumentException if the module is too short, has a bad
         *         magic/version, imports host functions, is missing a required
         *         export, or is otherwise malformed.
         */
        static void validateWasmModule(byte[] bytes) {
            if (bytes == null || bytes.length < 8) {
                throw new IllegalArgumentException("not a WASM module: too short");
            }
            // Magic "\0asm" + version 0x01 0x00 0x00 0x00.
            if ((bytes[0] & 0xFF) != 0x00 || (bytes[1] & 0xFF) != 'a'
                    || (bytes[2] & 0xFF) != 's' || (bytes[3] & 0xFF) != 'm'
                    || (bytes[4] & 0xFF) != 0x01 || (bytes[5] & 0xFF) != 0x00
                    || (bytes[6] & 0xFF) != 0x00 || (bytes[7] & 0xFF) != 0x00) {
                throw new IllegalArgumentException("not a WASM module (bad magic/version)");
            }

            boolean hasAlloc = false;
            boolean hasProcess = false;
            boolean hasMemory = false;

            int offset = 8;
            while (offset < bytes.length) {
                int id = bytes[offset] & 0xFF;
                offset++;
                long[] sizeRead = readUleb128(bytes, offset);
                int size = (int) sizeRead[0];
                offset = (int) sizeRead[1];
                int payloadStart = offset;
                int payloadEnd = payloadStart + size;
                if (size < 0 || payloadEnd > bytes.length) {
                    throw new IllegalArgumentException("malformed WASM module");
                }

                if (id == 2) { // import section
                    long[] countRead = readUleb128(bytes, payloadStart);
                    long count = countRead[0];
                    if (count > 0) {
                        throw new IllegalArgumentException(
                                "WASM module imports host functions; it must be a pure sandbox "
                                        + "(build with no WASI/host imports)");
                    }
                } else if (id == 7) { // export section
                    int cursor = payloadStart;
                    // Skip the declared count, then walk every entry in the
                    // section payload. We bound on payloadEnd rather than the
                    // declared count so a producer's miscounted-but-well-formed
                    // export table still has all of its names collected.
                    long[] countRead = readUleb128(bytes, cursor);
                    cursor = (int) countRead[1];
                    while (cursor < payloadEnd) {
                        long[] nameLenRead = readUleb128(bytes, cursor);
                        int nameLen = (int) nameLenRead[0];
                        cursor = (int) nameLenRead[1];
                        if (nameLen < 0 || cursor + nameLen > payloadEnd) {
                            throw new IllegalArgumentException("malformed WASM module");
                        }
                        String name = new String(bytes, cursor, nameLen,
                                java.nio.charset.StandardCharsets.UTF_8);
                        cursor += nameLen;
                        if (cursor >= payloadEnd) {
                            throw new IllegalArgumentException("malformed WASM module");
                        }
                        cursor++; // 1 kind byte
                        long[] indexRead = readUleb128(bytes, cursor);
                        cursor = (int) indexRead[1];
                        switch (name) {
                            case "alloc" -> hasAlloc = true;
                            case "process" -> hasProcess = true;
                            case "memory" -> hasMemory = true;
                            default -> { /* other exports are fine */ }
                        }
                    }
                }

                offset = payloadEnd;
            }

            if (!(hasAlloc && hasProcess && hasMemory)) {
                throw new IllegalArgumentException(
                        "WASM module must export alloc, process and memory");
            }
        }

        /**
         * Reads an unsigned LEB128 integer starting at {@code offset}. Returns
         * {@code [value, nextOffset]}. Bounds-checked: throws
         * {@link IllegalArgumentException} on overrun or an over-long encoding.
         */
        private static long[] readUleb128(byte[] bytes, int offset) {
            long result = 0;
            int shift = 0;
            int pos = offset;
            while (true) {
                if (pos >= bytes.length || shift > 63) {
                    throw new IllegalArgumentException("malformed WASM module");
                }
                int b = bytes[pos] & 0xFF;
                pos++;
                result |= ((long) (b & 0x7F)) << shift;
                if ((b & 0x80) == 0) {
                    break;
                }
                shift += 7;
            }
            return new long[]{result, pos};
        }

        /** {@code GET /api/pulse/wasm-modules} — modules registered for the caller's org. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> list() {
            Map<String, Object> result = client.request("GET", "/api/pulse/wasm-modules", null, true);
            Object modules = result.get("modules");
            if (modules instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/wasm-modules/{name}} — metadata for one module. */
        public Map<String, Object> get(String name) {
            requireModuleName(name);
            return client.request("GET", "/api/pulse/wasm-modules/" + encode(name), null, true);
        }

        /** {@code DELETE /api/pulse/wasm-modules/{name}} — remove a module (ADMIN). */
        public void delete(String name) {
            requireModuleName(name);
            client.request("DELETE", "/api/pulse/wasm-modules/" + encode(name), null, true);
        }

        private static void requireModuleName(String name) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("name must be a non-empty string");
            }
        }

        /** Options for {@link #upload(UploadOptions)}. Exactly one of path / data is required. */
        public static final class UploadOptions {
            String name;
            java.nio.file.Path path;
            byte[] data;
            String description;

            /** Module name referenced by {@code wasm(module=...)}. Required. */
            public UploadOptions name(String name) { this.name = name; return this; }
            /** Filesystem path to the {@code .wasm} file (alternative to {@link #data}). */
            public UploadOptions path(java.nio.file.Path path) { this.path = path; return this; }
            /** Raw module bytes (alternative to {@link #path}). */
            public UploadOptions data(byte[] data) { this.data = data; return this; }
            /** Optional human-readable description of the module. */
            public UploadOptions description(String description) { this.description = description; return this; }
        }
    }

    /**
     * {@code client.pvsc()} — topic contracts, the arbitration policy, the
     * guardian pool and the firewall dead-letter queue.
     */
    public static final class PvscResource {
        private final PulseClient client;
        PvscResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/pvsc/schemas} — every registered topic contract. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> schemas() {
            Map<String, Object> result = client.request("GET", "/api/pulse/pvsc/schemas", null, true);
            Object schemas = result.get("schemas");
            if (schemas instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /**
         * {@code PUT /api/pulse/pvsc/schemas} — registers or replaces a topic's
         * contract.
         *
         * <p>A field rule may carry {@code grounding}: {@code "required"} blocks a
         * value the agent could not have derived from what it was given,
         * {@code "warn"} reports it, and the default {@code "ignore"} does not
         * look. That is the check that catches a figure which is well-typed, in
         * range, confidently asserted and invented — every other rule in the
         * schema passes such a value.
         *
         * <p>A field rule may also carry {@code derivation}: {@code "deny"}
         * (the default — the figure must appear in the input) or
         * {@code "allow"} (the agent may compute it in one step). Arithmetic
         * provenance is opt-in because "derivable" is not "derived": with an
         * input of 42, the value 84 is reachable as 42 + 42 without anything
         * having performed that addition.
         *
         * <p>The write REPLACES the schema rather than merging into it: a field
         * you omit is gone, grounding policy included. Read the current schema
         * first if you are changing one field of several.
         */
        public Map<String, Object> saveSchema(Map<String, Object> schema) {
            return client.request("PUT", "/api/pulse/pvsc/schemas", schema, true);
        }

        /** {@code DELETE /api/pulse/pvsc/schemas} — drops a topic's contract. */
        public Map<String, Object> deleteSchema(String topic) {
            return client.request("DELETE", "/api/pulse/pvsc/schemas",
                    Map.of("topic", topic), true);
        }

        /** {@code GET /api/pulse/pvsc/config} — consensus, degradation, arbitration. */
        public Map<String, Object> config() {
            return client.request("GET", "/api/pulse/pvsc/config", null, true);
        }

        /** {@code PUT /api/pulse/pvsc/config} — patches the settings named in {@code patch}. */
        public Map<String, Object> updateConfig(Map<String, Object> patch) {
            return client.request("PUT", "/api/pulse/pvsc/config", patch, true);
        }

        /**
         * Replaces the arbitration stances.
         *
         * <p>A stance is attached to the guardian that votes, never read out of
         * what the vote says. Lower {@code precedence} wins — rank 1 outranks
         * rank 2 — and a {@code veto} stance blocks by construction rather than
         * by count. An empty list disables arbitration, so the majority result
         * stands; it is sent as {@code []} rather than omitted, because clearing
         * the stances is a real instruction.
         */
        public Map<String, Object> setStances(List<Map<String, Object>> stances) {
            Map<String, Object> patch = new LinkedHashMap<>();
            patch.put("arbitrationStances", stances == null ? List.of() : stances);
            return updateConfig(patch);
        }

        /**
         * {@code GET /api/pulse/pvsc/metrics} — counters plus the quorum
         * information yield ({@code quorumInformationYield},
         * {@code quorumRedundantGuardianCalls}, {@code quorumInterpretation}),
         * which say whether consulting the quorum changed any decision the first
         * guardian would have made alone.
         */
        public Map<String, Object> metrics() {
            return client.request("GET", "/api/pulse/pvsc/metrics", null, true);
        }

        /** {@code GET /api/pulse/pvsc/guardians} — the registered guardian pool. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> guardians() {
            Map<String, Object> result = client.request("GET", "/api/pulse/pvsc/guardians", null, true);
            Object guardians = result.get("guardians");
            if (guardians instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/pvsc/dlq} — events the firewall turned away. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> dlq() {
            Map<String, Object> result = client.request("GET", "/api/pulse/pvsc/dlq", null, true);
            Object entries = result.get("entries");
            if (entries instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code POST /api/pulse/pvsc/dlq/reinject} — replays one blocked event. */
        public Map<String, Object> reinject(String eventId) {
            return client.request("POST", "/api/pulse/pvsc/dlq/reinject",
                    Map.of("eventId", eventId), true);
        }

        /** {@code POST /api/pulse/pvsc/dlq/discard} — drops one blocked event for good. */
        public Map<String, Object> discard(String eventId) {
            return client.request("POST", "/api/pulse/pvsc/dlq/discard",
                    Map.of("eventId", eventId), true);
        }
    }

    /**
     * {@code client.evals()} — golden cases replayed against live agents, with
     * a ratcheting non-regression gate.
     *
     * <p>The gate counts PASSES against a recorded floor rather than counting
     * failures, so deleting an assertion cannot satisfy it. Cases run
     * node-isolated: nothing is persisted, published to a downstream topic, or
     * acted on, which is what makes running a suite against production agents
     * safe.
     */
    public static final class EvalsResource {
        private final PulseClient client;
        EvalsResource(PulseClient client) { this.client = client; }

        /** {@code GET /api/pulse/evals} — the suite ids that have at least one case. */
        public List<String> suites() {
            Map<String, Object> result = client.request("GET", "/api/pulse/evals", null, true);
            Object suites = result.get("suites");
            if (suites instanceof List<?> list) {
                List<String> out = new ArrayList<>(list.size());
                for (Object item : list) {
                    if (item instanceof String s) out.add(s);
                }
                return out;
            }
            return Collections.emptyList();
        }

        /** {@code GET /api/pulse/evals/cases?suite=} — the cases in one suite. */
        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> cases(String suiteId) {
            Map<String, Object> result = client.request(
                    "GET", "/api/pulse/evals/cases?suite=" + encode(suiteId), null, true);
            Object cases = result.get("cases");
            if (cases instanceof List<?> list) {
                return (List<Map<String, Object>>) list;
            }
            return Collections.emptyList();
        }

        /** {@code POST /api/pulse/evals/cases} — adds or replaces one case. */
        public Map<String, Object> saveCase(Map<String, Object> evalCase) {
            return client.request("POST", "/api/pulse/evals/cases", evalCase, true);
        }

        /**
         * {@code POST /api/pulse/evals/run} — replays every case in the suite.
         *
         * <p>A REGRESSION comes back as a normal response with
         * {@code blocksRelease: true}, not as an exception: the run succeeded and
         * the gate's verdict is data. Branch on {@code blocksRelease}, not on
         * whether this threw.
         */
        public Map<String, Object> run(String suiteId) {
            return client.request("POST", "/api/pulse/evals/run",
                    Map.of("suiteId", suiteId), true);
        }

        /**
         * {@code POST /api/pulse/evals/baseline} — records the current passing
         * count as the floor future runs are held to. Call it after a run you are
         * happy with; calling it after a bad one ratchets the floor DOWN.
         */
        public Map<String, Object> recordBaseline(String suiteId) {
            return client.request("POST", "/api/pulse/evals/baseline",
                    Map.of("suiteId", suiteId), true);
        }
    }

    private static String encode(String pathSegment) {
        return java.net.URLEncoder.encode(pathSegment, java.nio.charset.StandardCharsets.UTF_8)
                .replace("+", "%20");
    }

    // ------------------------------------------------------------------
    // Builder
    // ------------------------------------------------------------------
    /** Fluent builder for {@link PulseClient}. */
    public static final class Builder {
        private String baseUrl;
        private String token;
        private Duration timeout;
        private HttpClient httpClient;
        private ObjectMapper mapper;

        private int maxRetries = 0;
        private long retryBackoffMs = 200;
        private long retryMaxBackoffMs = 10_000;
        private Duration retryMaxBackoff = Duration.ofSeconds(10);
        private Set<Integer> retryOnStatus = Set.of(502, 503, 504);
        private boolean retryNonIdempotent = false;

        private Builder() {}

        /** Required — the Pulse server URL (e.g. {@code http://localhost:9090}). */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /** Optional — pre-minted JWT to attach as {@code Authorization: Bearer <token>}. */
        public Builder token(String token) {
            this.token = token;
            return this;
        }

        /** Optional — per-request timeout. Default 30 seconds. */
        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        /**
         * Optional — bring-your-own {@link HttpClient} (for shared connection
         * pools, custom proxies, TLS config, etc.). If omitted, the SDK creates
         * its own.
         */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /** Optional — bring-your-own Jackson {@link ObjectMapper}. */
        public Builder objectMapper(ObjectMapper mapper) {
            this.mapper = mapper;
            return this;
        }

        /**
         * Optional — enable opt-in, bounded, full-jitter exponential-backoff
         * retries. {@code 0} (default) means retries are OFF: exactly one attempt.
         * 429 (rate limited) is then retried for any method (honouring
         * Retry-After); {@link #retryOnStatus} 5xx and transport errors are
         * retried only for idempotent methods unless {@link #retryNonIdempotent}
         * is set; terminal 4xx are never retried.
         */
        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        /** Base backoff (default 200ms); the per-attempt ceiling is {@code base * 2^attempt}. */
        public Builder retryBackoff(Duration backoff) {
            this.retryBackoffMs = backoff.toMillis();
            return this;
        }

        /**
         * Per-attempt backoff cap (default 10s). Normalized nonnegative 429 advice
         * is rounded up to whole seconds. Advice exceeding this cap causes the
         * response's PulseRateLimitException to be thrown immediately, with the
         * full advice preserved, without waiting or retrying. Zero retries immediately.
         */
        public Builder retryMaxBackoff(Duration maxBackoff) {
            this.retryMaxBackoffMs = maxBackoff.toMillis();
            this.retryMaxBackoff = maxBackoff;
            return this;
        }

        /** Retryable 5xx statuses (default {@code 502, 503, 504}). */
        public Builder retryOnStatus(Set<Integer> statuses) {
            this.retryOnStatus = Set.copyOf(statuses);
            return this;
        }

        /** When true, also retry non-idempotent methods (POST/PATCH) on 5xx/transport. Default false. */
        public Builder retryNonIdempotent(boolean retryNonIdempotent) {
            this.retryNonIdempotent = retryNonIdempotent;
            return this;
        }

        public PulseClient build() {
            return new PulseClient(this);
        }
    }
}

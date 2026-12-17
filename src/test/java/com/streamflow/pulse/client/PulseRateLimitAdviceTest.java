package com.streamflow.pulse.client;

import com.streamflow.pulse.client.exceptions.PulseClientException;
import com.streamflow.pulse.client.exceptions.PulseRateLimitException;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Exercises production request parsing and retry decisions without sockets or sleeps. */
class PulseRateLimitAdviceTest {
    private static final Instant NOW = Instant.parse("2025-01-01T00:00:00.250Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private static String body(String value) {
        return "{\"retryAfterSeconds\":" + value + "}";
    }

    private static String date(Instant instant) {
        return DateTimeFormatter.RFC_1123_DATE_TIME.format(instant.atZone(ZoneOffset.UTC));
    }

    private static PulseClient.Builder builder(ScriptedHttp http) {
        return PulseClient.builder().baseUrl("http://unused.invalid").httpClient(http);
    }

    private static PulseRateLimitException advice(String json, String header, Integer retries, Clock clock) {
        ScriptedHttp http = new ScriptedHttp(json, header, Integer.MAX_VALUE);
        List<Long> waits = new ArrayList<>();
        PulseClient.Builder b = builder(http);
        if (retries != null) b.maxRetries(retries);
        PulseClient client = new PulseClient(b, clock, waits::add);
        PulseRateLimitException error = assertThrows(PulseRateLimitException.class, client::version);
        assertThat(http.attempts).isEqualTo(1);
        assertThat(waits).isEmpty();
        assertThat(error.statusCode()).isEqualTo(429);
        return error;
    }

    private static Optional<Integer> parsed(String json, String header) {
        return advice(json, header, 0, CLOCK).retryAfterSeconds();
    }

    @Test
    void bodyWholeFractionalAndZeroAdviceUsesExactCeiling() {
        String[][] cases = {
                {"12", "12"}, {"12.01", "13"}, {"0", "0"}, {"0.0", "0"},
                {"0.00000000000000000001", "1"}, {"1.00000000000000000001", "2"},
                {"1e-100", "1"}, {"2147483646.00000000001", "2147483647"},
                {"2147483647", "2147483647"}
        };
        for (String[] c : cases) {
            assertThat(parsed(body(c[0]), null)).as(c[0]).contains(Integer.valueOf(c[1]));
        }
    }

    @Test
    void invalidBodyValuesAreAbsentAndNeverEscapeAsParsingErrors() {
        for (String value : List.of("-1", "-0.01", "-1e-100", "null", "true", "false",
                "\"2\"", "\"bad\"", "[]", "{}", "2147483648", "4294967296",
                "9223372036854775808", "2147483647.01", "1e100", "1e10000")) {
            assertThat(parsed(body(value), null)).as(value).isEmpty();
            assertThat(parsed(body(value), "7")).as("fallback: " + value).contains(7);
        }
        for (String json : List.of("{}", "", "not json", "{", "null")) {
            assertThat(parsed(json, null)).as(json).isEmpty();
            assertThat(parsed(json, "7")).as(json).contains(7);
        }
    }

    @Test
    void numericHeadersAndInvalidHeaders() {
        assertThat(parsed("{}", " 12 ")).contains(12);
        assertThat(parsed("{}", "0")).contains(0);
        assertThat(parsed("{}", "2147483647")).contains(Integer.MAX_VALUE);
        for (String header : List.of("-1", "-0.1", "1.5", "bad", "", "2147483648", "1e3")) {
            assertThat(parsed("{}", header)).as(header).isEmpty();
        }
    }

    @Test
    void httpDatesUseControlledInstantAndCeilRemainingFraction() {
        assertThat(parsed("{}", date(Instant.parse("2025-01-01T00:00:02Z")))).contains(2);
        Clock exact = Clock.fixed(Instant.parse("2025-01-01T00:00:00Z"), ZoneOffset.UTC);
        assertThat(advice("{}", date(exact.instant()), 0, exact).retryAfterSeconds()).contains(0);
        assertThat(parsed("{}", date(NOW.minusSeconds(10)))).contains(0);
        assertThat(parsed("{}", "Wed, 99 Jan 2025 00:00:00 GMT")).isEmpty();
        assertThat(parsed("{}", "Fri, 1 Jan 9999 00:00:00 GMT")).isEmpty();
    }

    @Test
    void bodyHasPriorityIncludingZeroAndInvalidBodyFallsBackToDate() {
        assertThat(parsed(body("1.01"), "90")).contains(2);
        assertThat(parsed(body("0"), "90")).contains(0);
        assertThat(parsed(body("-0.01"), date(Instant.parse("2025-01-01T00:00:02Z"))))
                .contains(2);
        assertThat(parsed(body("false"), "invalid")).isEmpty();
    }

    @Test
    void retriesAreOffByDefaultAndWhenExplicitlyDisabled() {
        for (Integer retries : new Integer[]{null, 0}) {
            assertThat(advice(body("1.01"), "90", retries, CLOCK).retryAfterSeconds()).contains(2);
            assertThat(advice("{}", "3600", retries, CLOCK).retryAfterSeconds()).contains(3600);
        }
    }

    @Test
    void directExceptionConstructionCannotExposeNegativeAdvice() {
        assertThat(new PulseRateLimitException(429, "/", Map.of(), -1).retryAfterSeconds()).isEmpty();
        assertThat(new PulseRateLimitException(429, "/", Map.of(), 0).retryAfterSeconds()).contains(0);
    }

    private static void rejectsAboveCap(String json, String header, Duration cap, int expected) {
        ScriptedHttp http = new ScriptedHttp(json, header, 1);
        List<Long> waits = new ArrayList<>();
        PulseClient client = new PulseClient(builder(http).maxRetries(3).retryMaxBackoff(cap), CLOCK, waits::add);
        PulseRateLimitException error = assertThrows(PulseRateLimitException.class, client::version);
        assertThat(error.retryAfterSeconds()).contains(expected);
        assertThat(error.body()).containsKey("retryAfterSeconds");
        assertThat(http.attempts).isEqualTo(1);
        assertThat(waits).isEmpty();
    }

    @Test
    void overCapAdviceIsNotClippedWaitedOrRetried() {
        rejectsAboveCap(body("3600"), null, Duration.ofSeconds(2), 3600);
        rejectsAboveCap(body("null"), "3600", Duration.ofSeconds(2), 3600);
        rejectsAboveCap(body("2.01"), null, Duration.ofMillis(2500), 3);
        rejectsAboveCap(body("2147483647"), null, Duration.ofSeconds(2), Integer.MAX_VALUE);
        rejectsAboveCap(body("null"), "2147483647", Duration.ofSeconds(2), Integer.MAX_VALUE);
        rejectsAboveCap(body("2"), null, Duration.ofSeconds(2).minusNanos(1), 2);
    }

    private static void retriesWithWait(String json, String header, Duration cap, long expectedMs) {
        ScriptedHttp http = new ScriptedHttp(json, header, 1);
        List<Long> waits = new ArrayList<>();
        PulseClient client = new PulseClient(builder(http).maxRetries(1)
                .retryBackoff(Duration.ofSeconds(20)).retryMaxBackoff(cap), CLOCK, waits::add);
        // 429 remains retryable for POST without the non-idempotent opt-in.
        assertThat(client.request("POST", "/test", Map.of(), false)).containsEntry("ok", true);
        assertThat(http.attempts).isEqualTo(2);
        if (expectedMs == 0) assertThat(waits).isEmpty();
        else assertThat(waits).containsExactly(expectedMs);
    }

    @Test
    void bodyAndHeaderAdviceAtOrBelowCapIsHonouredWithoutJitter() {
        for (String value : List.of("0", "1", "2")) {
            long ms = Long.parseLong(value) * 1000;
            retriesWithWait(body(value), "9", Duration.ofSeconds(2), ms);
            retriesWithWait("{}", value, Duration.ofSeconds(2), ms);
        }
        retriesWithWait(body("1.01"), null, Duration.ofMillis(2500), 2000);
        retriesWithWait("{}", date(Instant.parse("2025-01-01T00:00:02Z")), Duration.ofSeconds(2), 2000);
        retriesWithWait(body("2"), null, Duration.ofSeconds(2).plusNanos(1), 2000);
    }

    @Test
    void advisedRetriesRespectRetryCountAndExposeLastResponse() {
        for (String value : List.of("0", "1")) {
            ScriptedHttp http = new ScriptedHttp(body(value), null, 99);
            List<Long> waits = new ArrayList<>();
            PulseClient client = new PulseClient(builder(http).maxRetries(2), CLOCK, waits::add);
            PulseRateLimitException error = assertThrows(PulseRateLimitException.class, client::version);
            assertThat(error.retryAfterSeconds()).contains(Integer.valueOf(value));
            assertThat(error.body()).containsEntry("attempt", 3);
            assertThat(http.attempts).isEqualTo(3);
            if (value.equals("0")) assertThat(waits).isEmpty();
            else assertThat(waits).containsExactly(1000L, 1000L);
        }
    }

    @Test
    void missingOrUnusableAdviceUsesOrdinaryBoundedBackoff() {
        for (String json : List.of("{}", body("-0.1"), body("false"), "bad json")) {
            ScriptedHttp http = new ScriptedHttp(json, "bad header", 99);
            List<Long> waits = new ArrayList<>();
            PulseClient client = new PulseClient(builder(http).maxRetries(3)
                    .retryBackoff(Duration.ofMillis(10)).retryMaxBackoff(Duration.ofMillis(15)), CLOCK, waits::add);
            assertThat(assertThrows(PulseRateLimitException.class, client::version).retryAfterSeconds()).isEmpty();
            assertThat(http.attempts).isEqualTo(4);
            assertThat(waits.size()).isLessThanOrEqualTo(3);
            for (int i = 0; i < waits.size(); i++) assertThat(waits.get(i)).isBetween(1L, 15L);
        }
        // A 1ms full-jitter ceiling always rounds to zero, making the fallback deterministic.
        ScriptedHttp http = new ScriptedHttp("{}", null, 1);
        List<Long> waits = new ArrayList<>();
        PulseClient client = new PulseClient(builder(http).maxRetries(1)
                .retryBackoff(Duration.ofMillis(1)).retryMaxBackoff(Duration.ofMillis(1)), CLOCK, waits::add);
        assertThat(client.version()).containsEntry("ok", true);
        assertThat(http.attempts).isEqualTo(2);
        assertThat(waits).isEmpty();
    }

    @Test
    void interruptedProductionWaitPreservesInterruptAndDoesNotRetry() {
        ScriptedHttp http = new ScriptedHttp(body("1"), null, 1);
        PulseClient client = builder(http).maxRetries(2).build();
        Thread.currentThread().interrupt();
        try {
            PulseClientException error = assertThrows(PulseClientException.class, client::version);
            assertThat(error).hasMessageContaining("Interrupted during retry backoff");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(http.attempts).isEqualTo(1);
        } finally {
            Thread.interrupted();
        }
    }

    private record Response(int statusCode, String body, HttpHeaders headers) implements HttpResponse<String> {
        public HttpRequest request() { return null; }
        public Optional<HttpResponse<String>> previousResponse() { return Optional.empty(); }
        public Optional<SSLSession> sslSession() { return Optional.empty(); }
        public URI uri() { return URI.create("http://unused.invalid"); }
        public HttpClient.Version version() { return HttpClient.Version.HTTP_1_1; }
    }

    private static final class ScriptedHttp extends HttpClient {
        final String json;
        final String header;
        final int failures;
        int attempts;

        ScriptedHttp(String json, String header, int failures) {
            this.json = json;
            this.header = header;
            this.failures = failures;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
            attempts++;
            boolean limited = attempts <= failures;
            String responseBody = limited ? json : "{\"ok\":true}";
            // Mark the actual response so exhaustion tests can identify the last exception.
            if (limited && responseBody.startsWith("{") && responseBody.endsWith("}") && responseBody.length() > 2) {
                responseBody = responseBody.substring(0, responseBody.length() - 1) + ",\"attempt\":" + attempts + "}";
            }
            HttpHeaders headers = HttpHeaders.of(header == null ? Map.of() : Map.of("Retry-After", List.of(header)),
                    (name, value) -> true);
            return (HttpResponse<T>) new Response(limited ? 429 : 200, responseBody, headers);
        }

        public Optional<CookieHandler> cookieHandler() { return Optional.empty(); }
        public Optional<Duration> connectTimeout() { return Optional.empty(); }
        public Redirect followRedirects() { return Redirect.NEVER; }
        public Optional<ProxySelector> proxy() { return Optional.empty(); }
        public SSLContext sslContext() { throw new UnsupportedOperationException(); }
        public SSLParameters sslParameters() { return new SSLParameters(); }
        public Optional<Authenticator> authenticator() { return Optional.empty(); }
        public Version version() { return Version.HTTP_1_1; }
        public Optional<Executor> executor() { return Optional.empty(); }
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
            throw new UnsupportedOperationException();
        }
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler,
                                                               HttpResponse.PushPromiseHandler<T> pushHandler) {
            throw new UnsupportedOperationException();
        }
    }
}

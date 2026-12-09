package com.autoreliance.legacyintegration.connector.ci;
import com.autoreliance.legacyintegration.connector.Connector.ConnectionFailure;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
/**
 * The HTTP client of the CI connectors (task 7.3c): the JDK HttpClient, GET only, JSON only, basic authentication, fixed timeouts. It talks
 * to a tenant's own CI system (the base URL in the tenant's connector secret) and to nothing else; it is not a client of another context
 * (the independence test allows an HTTP client in this package only). The base URL must be https (http only with the connector's
 * {@code allow-http} setting, for tests), with a host and without user info or query. Failures become {@link ConnectionFailure} with the
 * status or the exception class, never a credential or a response body.
 */
final class CiHttp {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).followRedirects(HttpClient.Redirect.NEVER).build();
    private final URI base;
    private final String authorization;
    CiHttp(String baseUrl, String user, String token, boolean allowHttp) {
        URI uri;
        try {
            uri = URI.create(baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("the CI base URL is not a URL");
        }
        boolean scheme = "https".equals(uri.getScheme()) || (allowHttp && "http".equals(uri.getScheme()));
        if (!scheme || uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("the CI base URL must be https with a host and no user info, query, or fragment");
        }
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("the CI token is missing");
        }
        this.base = uri;
        this.authorization = "Basic " + Base64.getEncoder().encodeToString(((user == null ? "" : user) + ":" + token).getBytes(StandardCharsets.UTF_8));
    }
    /** GETs {@code base + path} (the path starts with a slash and is built by the connector from fixed segments and numbers). */
    JsonNode get(String path) throws ConnectionFailure {
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(30)).header("Authorization", authorization)
                .header("Accept", "application/json").GET().build();
        HttpResponse<String> response;
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new ConnectionFailure("the CI system did not answer (" + e.getClass().getSimpleName() + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectionFailure("interrupted");
        }
        if (response.statusCode() / 100 != 2) {
            throw new ConnectionFailure("the CI system answered " + response.statusCode());
        }
        try {
            return JSON.readTree(response.body());
        } catch (RuntimeException e) {
            throw new ConnectionFailure("the CI system answered something that is not JSON");
        }
    }
}

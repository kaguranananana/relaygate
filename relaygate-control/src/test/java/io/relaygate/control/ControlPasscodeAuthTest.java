package io.relaygate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that when {@code relaygate.control.access-passcode} is configured for public deployment,
 * token issuance rejects missing or wrong passcodes with 401 and succeeds with the matching passcode.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:rg_control_passcode;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "relaygate.control.access-passcode=prod-passcode-9876",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration"
})
class ControlPasscodeAuthTest {

    @LocalServerPort
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();

    private HttpResponse<String> postToken(Map<String, Object> body, String headerPasscode) throws Exception {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/auth/token"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (headerPasscode != null) {
            req.header("X-Access-Passcode", headerPasscode);
        }
        return http.send(req.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void enforcesPasscodeOnTokenIssuanceWhenConfigured() throws Exception {
        HttpResponse<String> missing = postToken(Map.of("userId", "alice", "role", "client"), null);
        assertThat(missing.statusCode()).isEqualTo(401);

        HttpResponse<String> wrong = postToken(Map.of("userId", "alice", "role", "client", "passcode", "wrong-code"), null);
        assertThat(wrong.statusCode()).isEqualTo(401);

        HttpResponse<String> validBody = postToken(
                Map.of("userId", "alice", "role", "client", "passcode", "prod-passcode-9876"), null);
        assertThat(validBody.statusCode()).isEqualTo(200);
        assertThat((String) mapper.readValue(validBody.body(), Map.class).get("token")).isNotBlank();

        HttpResponse<String> validHeader = postToken(
                Map.of("userId", "alice", "role", "daemon", "deviceId", "mac-01"), "prod-passcode-9876");
        assertThat(validHeader.statusCode()).isEqualTo(200);
        assertThat((String) mapper.readValue(validHeader.body(), Map.class).get("token")).isNotBlank();
    }
}

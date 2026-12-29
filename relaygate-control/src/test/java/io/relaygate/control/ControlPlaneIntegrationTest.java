package io.relaygate.control;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end Control Plane integration test against H2 in MySQL compatibility mode:
 * JWT auth enforcement, cross-user hijack prevention, admin-role protection,
 * internal ACL secret check, idempotent EventBatch archiving, and authorized cold replay.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:rg_control;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration"
})
class ControlPlaneIntegrationTest {

    @Autowired
    private TestRestTemplate rest;

    private HttpEntity<Object> authed(String token, Object body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token);
        return new HttpEntity<>(body, headers);
    }

    @Test
    @SuppressWarnings("unchecked")
    void ownershipAclAuthGuardsIdempotentBatchArchiveAndCursorPaginatedColdReplay() {
        // 0) Self-issuing admin without X-Admin-Secret must be rejected (403)
        ResponseEntity<Map> forgedAdmin = rest.postForEntity("/api/v1/auth/token",
                Map.of("userId", "bob", "role", "admin", "deviceId", "evil"), Map.class);
        assertThat(forgedAdmin.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        String aliceToken = (String) rest.postForObject("/api/v1/auth/token",
                Map.of("userId", "alice", "role", "client", "deviceId", "mac-01"), Map.class).get("token");
        String bobToken = (String) rest.postForObject("/api/v1/auth/token",
                Map.of("userId", "bob", "role", "client", "deviceId", "other"), Map.class).get("token");

        // 1) Register device & session ownership for alice with Bearer JWT
        ResponseEntity<Map> devResp = rest.exchange("/api/v1/devices", HttpMethod.POST,
                authed(aliceToken, Map.of("deviceId", "mac-01", "ownerUserId", "alice", "name", "MacBook Pro")), Map.class);
        assertThat(devResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<Map> sesResp = rest.exchange("/api/v1/sessions", HttpMethod.POST,
                authed(aliceToken, Map.of("sessionId", "s-100", "deviceId", "mac-01", "ownerUserId", "alice", "title", "Refactor")), Map.class);
        assertThat(sesResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Register desktop session metadata (optional nullable fields source / nativeId)
        ResponseEntity<Map> desktopSesResp = rest.exchange("/api/v1/sessions", HttpMethod.POST,
                authed(aliceToken, Map.of(
                        "sessionId", "codex-abc123",
                        "deviceId", "mac-01",
                        "ownerUserId", "alice",
                        "title", "Desktop Codex Thread",
                        "source", "codex_desktop",
                        "nativeId", "th-native-99")), Map.class);
        assertThat(desktopSesResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(desktopSesResp.getBody().get("source")).isEqualTo("codex_desktop");
        assertThat(desktopSesResp.getBody().get("nativeId")).isEqualTo("th-native-99");

        List<Map<String, Object>> aliceSessions = rest.exchange("/api/v1/sessions?deviceId=mac-01",
                HttpMethod.GET, authed(aliceToken, null), List.class).getBody();
        assertThat(aliceSessions).hasSize(2);
        assertThat(aliceSessions).anySatisfy(s -> {
            assertThat(s.get("sessionId")).isEqualTo("s-100");
            assertThat(s.get("source")).isNull();
            assertThat(s.get("nativeId")).isNull();
        });
        assertThat(aliceSessions).anySatisfy(s -> {
            assertThat(s.get("sessionId")).isEqualTo("codex-abc123");
            assertThat(s.get("source")).isEqualTo("codex_desktop");
            assertThat(s.get("nativeId")).isEqualTo("th-native-99");
        });

        List<Map<String, Object>> bobSessions = rest.exchange("/api/v1/sessions",
                HttpMethod.GET, authed(bobToken, null), List.class).getBody();
        assertThat(bobSessions).isEmpty();

        // 2) Cross-user hijack attempt by bob MUST return 403 Forbidden
        ResponseEntity<Map> hijackDev = rest.exchange("/api/v1/devices", HttpMethod.POST,
                authed(bobToken, Map.of("deviceId", "mac-01", "ownerUserId", "bob", "name", "Stolen")), Map.class);
        assertThat(hijackDev.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        // 3) Internal ACL endpoint rejects missing secret, succeeds with X-Internal-Secret
        ResponseEntity<Map> noSecretAcl = rest.getForEntity(
                "/internal/v1/acl/check?userId=alice&channel=session:s-100", Map.class);
        assertThat(noSecretAcl.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        HttpHeaders internalHeaders = new HttpHeaders();
        internalHeaders.set("X-Internal-Secret", "relaygate-dev-internal-secret");
        Map<String, Object> aliceAcl = rest.exchange(
                "/internal/v1/acl/check?userId=alice&channel=session:s-100", HttpMethod.GET,
                new HttpEntity<>(internalHeaders), Map.class).getBody();
        Map<String, Object> bobAcl = rest.exchange(
                "/internal/v1/acl/check?userId=bob&channel=session:s-100", HttpMethod.GET,
                new HttpEntity<>(internalHeaders), Map.class).getBody();
        assertThat(aliceAcl.get("allowed")).isEqualTo(true);
        assertThat(bobAcl.get("allowed")).isEqualTo(false);

        // 4) Archive 3 events as alice, reject bob injection, prove idempotent batch insert
        List<Map<String, Object>> batch1 = List.of(
                Map.of("channel", "session:s-100", "seq", 10, "messageId", "ev-1", "senderId", "daemon:mac-01",
                        "payload", Map.of("delta", "line1"), "serverTimestamp", 1000L),
                Map.of("channel", "session:s-100", "seq", 20, "messageId", "ev-2", "senderId", "daemon:mac-01",
                        "payload", Map.of("delta", "line2"), "serverTimestamp", 1001L),
                Map.of("channel", "session:s-100", "seq", 30, "messageId", "ev-3", "senderId", "daemon:mac-01",
                        "payload", Map.of("delta", "line3"), "serverTimestamp", 1002L));

        ResponseEntity<Map> bobInject = rest.exchange("/api/v1/events/batch", HttpMethod.POST,
                authed(bobToken, Map.of("events", batch1)), Map.class);
        assertThat(bobInject.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        Map<String, Object> firstIngest = rest.exchange("/api/v1/events/batch", HttpMethod.POST,
                authed(aliceToken, Map.of("events", batch1)), Map.class).getBody();
        assertThat(firstIngest.get("inserted")).isEqualTo(3);

        Map<String, Object> duplicateIngest = rest.exchange("/api/v1/events/batch", HttpMethod.POST,
                authed(aliceToken, Map.of("events", batch1)), Map.class).getBody();
        assertThat(duplicateIngest.get("inserted")).isEqualTo(0);

        // 5) Cold replay rejects unauthenticated (401) & bob (403), serves alice paginated
        ResponseEntity<Map> anonReplay = rest.getForEntity("/api/v1/channels/session:s-100/events?afterSeq=0", Map.class);
        assertThat(anonReplay.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        ResponseEntity<Map> bobReplay = rest.exchange("/api/v1/channels/session:s-100/events?afterSeq=0",
                HttpMethod.GET, authed(bobToken, null), Map.class);
        assertThat(bobReplay.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        Map<String, Object> page1 = rest.exchange("/api/v1/channels/session:s-100/events?afterSeq=0&limit=2",
                HttpMethod.GET, authed(aliceToken, null), Map.class).getBody();
        assertThat(page1.get("hasMore")).isEqualTo(true);
        assertThat(((Number) page1.get("nextSeq")).longValue()).isEqualTo(20L);
        assertThat((List<?>) page1.get("items")).hasSize(2);

        Map<String, Object> page2 = rest.exchange("/api/v1/channels/session:s-100/events?afterSeq=20&limit=2",
                HttpMethod.GET, authed(aliceToken, null), Map.class).getBody();
        assertThat(page2.get("hasMore")).isEqualTo(false);
        assertThat(((Number) page2.get("nextSeq")).longValue()).isEqualTo(30L);
        assertThat((List<?>) page2.get("items")).hasSize(1);
    }
}

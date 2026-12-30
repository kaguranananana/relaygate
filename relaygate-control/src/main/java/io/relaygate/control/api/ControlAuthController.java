package io.relaygate.control.api;

import io.relaygate.control.auth.ChannelAclService;
import io.relaygate.control.auth.ControlJwtService;
import io.relaygate.control.config.ControlProperties;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Control Plane endpoints for JWT issuance, owner-scoped device/session registry, and internal ACL checks. */
@RestController
@CrossOrigin(origins = "*")
public class ControlAuthController {

    private final ControlRepository repository;
    private final ControlJwtService jwtService;
    private final ChannelAclService aclService;
    private final ControlProperties properties;

    public ControlAuthController(ControlRepository repository, ControlJwtService jwtService,
                                 ChannelAclService aclService, ControlProperties properties) {
        this.repository = repository;
        this.jwtService = jwtService;
        this.aclService = aclService;
        this.properties = properties;
    }

    public record TokenRequest(String userId, String role, String deviceId, String passcode) {}
    public record RegisterDeviceRequest(String deviceId, String ownerUserId, String name) {}
    public record RegisterSessionRequest(String sessionId, String deviceId, String ownerUserId,
                                         String title, String source, String nativeId) {
        public RegisterSessionRequest(String sessionId, String deviceId, String ownerUserId, String title) {
            this(sessionId, deviceId, ownerUserId, title, null, null);
        }
    }

    @PostMapping("/api/v1/auth/token")
    public Map<String, String> issueToken(@RequestBody TokenRequest req,
                                          @RequestHeader(value = "X-Admin-Secret", required = false) String adminSecret,
                                          @RequestHeader(value = "X-Access-Passcode", required = false) String headerPasscode) {
        String userId = nonBlankOr(req.userId(), "dev-user");
        String role = nonBlankOr(req.role(), "client").toLowerCase();
        if ("admin".equals(role)) {
            if (!constantTimeEquals(adminSecret, properties.getAdminSecret())) {
                throw new ResponseStatusException(HttpStatus.FORBIDDEN, "admin role requires valid X-Admin-Secret");
            }
        } else if (!"client".equals(role) && !"daemon".equals(role)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "unsupported role: " + role);
        } else if (properties.getAccessPasscode() != null && !properties.getAccessPasscode().isBlank()) {
            String provided = nonBlankOr(req.passcode(), headerPasscode);
            if (!constantTimeEquals(provided, properties.getAccessPasscode())) {
                throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "invalid access passcode");
            }
        }
        return Map.of("token", jwtService.issueToken(userId, role, req.deviceId()), "userId", userId, "role", role);
    }

    @PostMapping("/api/v1/devices")
    public ResponseEntity<Map<String, Object>> registerDevice(
            @RequestHeader(value = "Authorization", required = false) String auth,
            @RequestBody RegisterDeviceRequest req) {
        String owner = resolveOwner(jwtService.requireBearer(auth), req.ownerUserId());
        ChannelName ch = ChannelName.of(ChannelNamespace.DAEMON, req.deviceId());
        if (!repository.upsertDeviceForOwner(new ControlRepository.DeviceRecord(
                req.deviceId(), owner, nonBlankOr(req.name(), req.deviceId()), "ONLINE", System.currentTimeMillis()))) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "device already owned by another user");
        }
        aclService.warmAllowCache(owner, ch);
        return ResponseEntity.ok(Map.of("deviceId", req.deviceId(), "ownerUserId", owner, "channel", ch.value()));
    }

    @GetMapping("/api/v1/devices")
    public List<ControlRepository.DeviceRecord> listDevices(
            @RequestHeader(value = "Authorization", required = false) String auth) {
        return repository.listDevicesByOwner(jwtService.requireBearer(auth).userId());
    }

    @PostMapping("/api/v1/sessions")
    public ResponseEntity<Map<String, Object>> registerSession(
            @RequestHeader(value = "Authorization", required = false) String auth,
            @RequestBody RegisterSessionRequest req) {
        ControlJwtService.Principal principal = jwtService.requireBearer(auth);
        String owner = resolveOwner(principal, req.ownerUserId());
        if (!principal.isAdmin() && !repository.findDeviceOwner(req.deviceId()).map(owner::equals).orElse(false)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "device not owned by caller");
        }
        ChannelName ch = ChannelName.of(ChannelNamespace.SESSION, req.sessionId());
        String source = trimOrNull(req.source());
        String nativeId = trimOrNull(req.nativeId());
        if (!repository.upsertSessionForOwner(new ControlRepository.SessionRecord(
                req.sessionId(), req.deviceId(), owner, nonBlankOr(req.title(), req.sessionId()),
                System.currentTimeMillis(), source, nativeId))) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "session already owned by another user");
        }
        aclService.warmAllowCache(owner, ch);
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("sessionId", req.sessionId());
        resp.put("deviceId", req.deviceId());
        resp.put("ownerUserId", owner);
        resp.put("channel", ch.value());
        if (source != null) resp.put("source", source);
        if (nativeId != null) resp.put("nativeId", nativeId);
        return ResponseEntity.ok(resp);
    }

    @GetMapping("/api/v1/sessions")
    public List<ControlRepository.SessionRecord> listSessions(
            @RequestHeader(value = "Authorization", required = false) String auth,
            @RequestParam(required = false) String deviceId) {
        return repository.listSessionsByOwner(jwtService.requireBearer(auth).userId(), deviceId);
    }

    @GetMapping("/internal/v1/acl/check")
    public Map<String, Object> checkAcl(@RequestHeader(value = "X-Internal-Secret", required = false) String secret,
                                        @RequestParam String userId,
                                        @RequestParam String channel) {
        if (!constantTimeEquals(secret, properties.getInternalSecret())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "invalid internal secret");
        }
        ChannelName ch = ChannelName.parse(channel);
        return Map.of("userId", userId, "channel", ch.value(), "allowed", aclService.isAllowed(userId, ch));
    }

    private static boolean constantTimeEquals(String provided, String expected) {
        return provided != null && expected != null
                && MessageDigest.isEqual(provided.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
    }

    private static String trimOrNull(String v) { return (v == null || v.isBlank()) ? null : v.trim(); }
    private static String nonBlankOr(String v, String fallback) { String t = trimOrNull(v); return t != null ? t : fallback; }

    private String resolveOwner(ControlJwtService.Principal principal, String requestedOwner) {
        if (requestedOwner == null || requestedOwner.isBlank()) {
            return principal.userId();
        }
        if (!principal.isAdmin() && !principal.userId().equals(requestedOwner)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "cannot register resources for another user");
        }
        return requestedOwner;
    }
}

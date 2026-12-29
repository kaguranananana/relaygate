package io.relaygate.control.api;

import io.relaygate.control.auth.ChannelAclService;
import io.relaygate.control.auth.ControlJwtService;
import io.relaygate.control.config.ControlProperties;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;

/**
 * Control Plane endpoints for JWT issuance, owner-authenticated device/session registration,
 * and secret-guarded internal Gateway ACL lookups.
 */
@RestController
@CrossOrigin(origins = "*")
public class ControlAuthController {

    private final ControlRepository repository;
    private final ControlJwtService jwtService;
    private final ChannelAclService aclService;
    private final ControlProperties properties;

    public ControlAuthController(ControlRepository repository,
                                 ControlJwtService jwtService,
                                 ChannelAclService aclService,
                                 ControlProperties properties) {
        this.repository = repository;
        this.jwtService = jwtService;
        this.aclService = aclService;
        this.properties = properties;
    }

    public record TokenRequest(String userId, String role, String deviceId, String passcode) {
    }

    public record RegisterDeviceRequest(String deviceId, String ownerUserId, String name) {
    }

    public record RegisterSessionRequest(String sessionId,
                                         String deviceId,
                                         String ownerUserId,
                                         String title,
                                         String source,
                                         String nativeId) {
        public RegisterSessionRequest(String sessionId, String deviceId, String ownerUserId, String title) {
            this(sessionId, deviceId, ownerUserId, title, null, null);
        }
    }

    @PostMapping("/api/v1/auth/token")
    public Map<String, String> issueToken(
            @RequestBody TokenRequest req,
            @RequestHeader(value = "X-Admin-Secret", required = false) String adminSecret,
            @RequestHeader(value = "X-Access-Passcode", required = false) String headerPasscode) {
        String userId = (req.userId() == null || req.userId().isBlank()) ? "dev-user" : req.userId().trim();
        String requestedRole = (req.role() == null || req.role().isBlank()) ? "client" : req.role().trim().toLowerCase();
        if ("admin".equals(requestedRole)) {
            if (!constantTimeEquals(adminSecret, properties.getAdminSecret())) {
                throw new ResponseStatusException(HttpStatus.FORBIDDEN, "admin role requires valid X-Admin-Secret");
            }
        } else if (!"client".equals(requestedRole) && !"daemon".equals(requestedRole)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "unsupported role: " + requestedRole);
        } else if (properties.getAccessPasscode() != null && !properties.getAccessPasscode().isBlank()) {
            String provided = (req.passcode() != null && !req.passcode().isBlank()) ? req.passcode() : headerPasscode;
            if (!constantTimeEquals(provided, properties.getAccessPasscode())) {
                throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "invalid access passcode");
            }
        }
        String token = jwtService.issueToken(userId, requestedRole, req.deviceId());
        return Map.of("token", token, "userId", userId, "role", requestedRole);
    }

    @PostMapping("/api/v1/devices")
    public ResponseEntity<Map<String, Object>> registerDevice(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestBody RegisterDeviceRequest req) {
        ControlJwtService.Principal principal = jwtService.requireBearer(authorization);
        String ownerUserId = resolveOwner(principal, req.ownerUserId());
        ChannelName daemonChannel = ChannelName.of(ChannelNamespace.DAEMON, req.deviceId());
        String name = (req.name() == null || req.name().isBlank()) ? req.deviceId() : req.name();

        boolean saved = repository.upsertDeviceForOwner(new ControlRepository.DeviceRecord(
                req.deviceId(), ownerUserId, name, "ONLINE", System.currentTimeMillis()));
        if (!saved) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "device already owned by another user");
        }
        aclService.warmAllowCache(ownerUserId, daemonChannel);
        return ResponseEntity.ok(Map.of(
                "deviceId", req.deviceId(),
                "ownerUserId", ownerUserId,
                "channel", daemonChannel.value()));
    }

    @GetMapping("/api/v1/devices")
    public List<ControlRepository.DeviceRecord> listDevices(
            @RequestHeader(value = "Authorization", required = false) String authorization) {
        ControlJwtService.Principal principal = jwtService.requireBearer(authorization);
        return repository.listDevicesByOwner(principal.userId());
    }

    @PostMapping("/api/v1/sessions")
    public ResponseEntity<Map<String, Object>> registerSession(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestBody RegisterSessionRequest req) {
        ControlJwtService.Principal principal = jwtService.requireBearer(authorization);
        String ownerUserId = resolveOwner(principal, req.ownerUserId());
        // Verify caller also owns the target device before binding a session to it
        if (!principal.isAdmin() && !repository.findDeviceOwner(req.deviceId()).map(ownerUserId::equals).orElse(false)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "device not owned by caller");
        }

        ChannelName sessionChannel = ChannelName.of(ChannelNamespace.SESSION, req.sessionId());
        String title = (req.title() == null || req.title().isBlank()) ? req.sessionId() : req.title();
        String source = (req.source() == null || req.source().isBlank()) ? null : req.source().trim();
        String nativeId = (req.nativeId() == null || req.nativeId().isBlank()) ? null : req.nativeId().trim();
        boolean saved = repository.upsertSessionForOwner(new ControlRepository.SessionRecord(
                req.sessionId(), req.deviceId(), ownerUserId, title, System.currentTimeMillis(), source, nativeId));
        if (!saved) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "session already owned by another user");
        }
        aclService.warmAllowCache(ownerUserId, sessionChannel);
        Map<String, Object> resp = new java.util.LinkedHashMap<>();
        resp.put("sessionId", req.sessionId());
        resp.put("deviceId", req.deviceId());
        resp.put("ownerUserId", ownerUserId);
        resp.put("channel", sessionChannel.value());
        if (source != null) {
            resp.put("source", source);
        }
        if (nativeId != null) {
            resp.put("nativeId", nativeId);
        }
        return ResponseEntity.ok(resp);
    }

    @GetMapping("/api/v1/sessions")
    public List<ControlRepository.SessionRecord> listSessions(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestParam(required = false) String deviceId) {
        ControlJwtService.Principal principal = jwtService.requireBearer(authorization);
        return repository.listSessionsByOwner(principal.userId(), deviceId);
    }

    @GetMapping("/internal/v1/acl/check")
    public Map<String, Object> checkAcl(
            @RequestHeader(value = "X-Internal-Secret", required = false) String internalSecret,
            @RequestParam String userId,
            @RequestParam String channel) {
        if (!constantTimeEquals(internalSecret, properties.getInternalSecret())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "invalid internal secret");
        }
        ChannelName channelName = ChannelName.parse(channel);
        boolean allowed = aclService.isAllowed(userId, channelName);
        return Map.of("userId", userId, "channel", channelName.value(), "allowed", allowed);
    }

    private static boolean constantTimeEquals(String provided, String expected) {
        if (provided == null || expected == null) {
            return false;
        }
        return MessageDigest.isEqual(
                provided.getBytes(StandardCharsets.UTF_8),
                expected.getBytes(StandardCharsets.UTF_8));
    }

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

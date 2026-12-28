package io.relaygate.control.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.relaygate.control.config.ControlProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;

/**
 * Issues and verifies HMAC-SHA256 JWT tokens compatible with {@code relaygate-gateway}.
 */
@Service
public class ControlJwtService {

    public record Principal(String userId, String role, String deviceId) {
        public boolean isAdmin() {
            return "admin".equalsIgnoreCase(role);
        }
    }

    private final SecretKey secretKey;
    private final long ttlSeconds;

    public ControlJwtService(ControlProperties properties) {
        byte[] keyBytes = properties.getJwtSecret().getBytes(StandardCharsets.UTF_8);
        if (keyBytes.length < 32) {
            throw new IllegalArgumentException("relaygate.control.jwt-secret must be at least 32 bytes");
        }
        this.secretKey = Keys.hmacShaKeyFor(keyBytes);
        this.ttlSeconds = properties.getTokenTtlSeconds();
    }

    public String issueToken(String userId, String role, String deviceId) {
        Instant now = Instant.now();
        return Jwts.builder()
                .subject(userId)
                .claim("role", role == null || role.isBlank() ? "client" : role)
                .claim("deviceId", deviceId == null || deviceId.isBlank() ? "unknown" : deviceId)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(ttlSeconds)))
                .signWith(secretKey)
                .compact();
    }

    public Principal requireBearer(String authorizationHeader) {
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "missing Bearer token");
        }
        String token = authorizationHeader.substring("Bearer ".length()).trim();
        if (token.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "empty Bearer token");
        }
        try {
            Claims claims = Jwts.parser()
                    .verifyWith(secretKey)
                    .build()
                    .parseSignedClaims(token)
                    .getPayload();
            String userId = claims.getSubject();
            if (userId == null || userId.isBlank()) {
                throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "empty token subject");
            }
            String role = claims.get("role", String.class);
            String deviceId = claims.get("deviceId", String.class);
            return new Principal(userId, role != null ? role : "client", deviceId != null ? deviceId : "unknown");
        } catch (ResponseStatusException e) {
            throw e;
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "invalid or expired JWT token");
        }
    }
}

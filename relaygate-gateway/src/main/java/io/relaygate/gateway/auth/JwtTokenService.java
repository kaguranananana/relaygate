package io.relaygate.gateway.auth;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.protocol.GatewayTransportException;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;

/**
 * HMAC-SHA256 JWT token issuer and validator for WebSocket handshake / first-frame authentication.
 */
public class JwtTokenService {

    private final SecretKey secretKey;
    private final long ttlSeconds;

    public JwtTokenService(GatewayProperties.Auth authConfig) {
        byte[] keyBytes = authConfig.getJwtSecret().getBytes(StandardCharsets.UTF_8);
        if (keyBytes.length < 32) {
            throw new IllegalArgumentException("relaygate.auth.jwt-secret must be at least 32 bytes");
        }
        this.secretKey = Keys.hmacShaKeyFor(keyBytes);
        this.ttlSeconds = authConfig.getTokenTtlSeconds();
    }

    public record Principal(String userId, String role, String deviceId) {
    }

    public String issueToken(String userId, String role, String deviceId) {
        Instant now = Instant.now();
        return Jwts.builder()
                .subject(userId)
                .claim("role", role == null ? "client" : role)
                .claim("deviceId", deviceId == null ? "unknown" : deviceId)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(ttlSeconds)))
                .signWith(secretKey)
                .compact();
    }

    public Principal verify(String token) {
        if (token == null || token.isBlank()) {
            throw GatewayTransportException.unauthorized("missing auth token");
        }
        try {
            Claims claims = Jwts.parser()
                    .verifyWith(secretKey)
                    .build()
                    .parseSignedClaims(token)
                    .getPayload();
            String userId = claims.getSubject();
            if (userId == null || userId.isBlank()) {
                throw GatewayTransportException.unauthorized("token subject is empty");
            }
            String role = claims.get("role", String.class);
            String deviceId = claims.get("deviceId", String.class);
            return new Principal(userId, role != null ? role : "client", deviceId != null ? deviceId : "unknown");
        } catch (GatewayTransportException e) {
            throw e;
        } catch (Exception e) {
            throw GatewayTransportException.unauthorized("invalid or expired JWT token");
        }
    }
}

package io.relaygate.control.repo;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Cold-path JDBC repository for owner-scoped device/session registry and idempotent batched event archiving. */
@Repository
public class ControlRepository {

    public record DeviceRecord(String deviceId, String ownerUserId, String name, String status, long createdAt) {}
    public record SessionRecord(String sessionId, String deviceId, String ownerUserId, String title,
                                long createdAt, String source, String nativeId) {
        public SessionRecord(String sessionId, String deviceId, String ownerUserId, String title, long createdAt) {
            this(sessionId, deviceId, ownerUserId, title, createdAt, null, null);
        }
    }
    public record ArchivedEvent(String channel, long seq, String messageId, String senderId,
                                String payloadJson, long serverTimestamp) {}

    private static final RowMapper<SessionRecord> SESSION_MAPPER = (rs, i) -> new SessionRecord(
            rs.getString("session_id"), rs.getString("device_id"), rs.getString("owner_user_id"),
            rs.getString("title"), rs.getLong("created_at"), rs.getString("source"), rs.getString("native_id"));

    private final JdbcTemplate jdbc;

    public ControlRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public boolean upsertDeviceForOwner(DeviceRecord d) {
        Optional<String> existing = findDeviceOwner(d.deviceId());
        if (existing.isPresent()) {
            if (!existing.get().equals(d.ownerUserId())) return false;
            jdbc.update("UPDATE rg_device SET name = ?, status = ? WHERE device_id = ? AND owner_user_id = ?",
                    d.name(), d.status(), d.deviceId(), d.ownerUserId());
            return true;
        }
        jdbc.update("INSERT INTO rg_device (device_id, owner_user_id, name, status, created_at) VALUES (?, ?, ?, ?, ?)",
                d.deviceId(), d.ownerUserId(), d.name(), d.status(), d.createdAt());
        return true;
    }

    public Optional<String> findDeviceOwner(String deviceId) {
        return jdbc.query("SELECT owner_user_id FROM rg_device WHERE device_id = ?",
                (rs, i) -> rs.getString("owner_user_id"), deviceId).stream().findFirst();
    }

    public List<DeviceRecord> listDevicesByOwner(String ownerUserId) {
        return jdbc.query("SELECT device_id, owner_user_id, name, status, created_at FROM rg_device WHERE owner_user_id = ? ORDER BY created_at DESC",
                (rs, i) -> new DeviceRecord(rs.getString("device_id"), rs.getString("owner_user_id"),
                        rs.getString("name"), rs.getString("status"), rs.getLong("created_at")), ownerUserId);
    }

    public boolean upsertSessionForOwner(SessionRecord s) {
        String safeTitle = s.title() == null || s.title().length() <= 255 ? s.title() : s.title().substring(0, 255);
        Optional<String> existing = findSessionOwner(s.sessionId());
        if (existing.isPresent()) {
            return existing.get().equals(s.ownerUserId()) && updateSession(s, safeTitle);
        }
        try {
            jdbc.update("INSERT INTO rg_session (session_id, device_id, owner_user_id, title, source, native_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    s.sessionId(), s.deviceId(), s.ownerUserId(), safeTitle, s.source(), s.nativeId(), s.createdAt());
            return true;
        } catch (DataIntegrityViolationException race) {
            Optional<String> raced = findSessionOwner(s.sessionId());
            return raced.isPresent() && raced.get().equals(s.ownerUserId()) && updateSession(s, safeTitle);
        }
    }

    private boolean updateSession(SessionRecord s, String safeTitle) {
        jdbc.update("UPDATE rg_session SET device_id = ?, title = ?, source = COALESCE(?, source), native_id = COALESCE(?, native_id) "
                        + "WHERE session_id = ? AND owner_user_id = ?",
                s.deviceId(), safeTitle, s.source(), s.nativeId(), s.sessionId(), s.ownerUserId());
        return true;
    }

    public Optional<String> findSessionOwner(String sessionId) {
        return jdbc.query("SELECT owner_user_id FROM rg_session WHERE session_id = ?",
                (rs, i) -> rs.getString("owner_user_id"), sessionId).stream().findFirst();
    }

    public List<SessionRecord> listSessionsByOwner(String ownerUserId, String deviceId) {
        if (deviceId != null && !deviceId.isBlank()) {
            return jdbc.query("SELECT session_id, device_id, owner_user_id, title, source, native_id, created_at FROM rg_session "
                    + "WHERE owner_user_id = ? AND device_id = ? ORDER BY created_at DESC", SESSION_MAPPER, ownerUserId, deviceId);
        }
        return jdbc.query("SELECT session_id, device_id, owner_user_id, title, source, native_id, created_at FROM rg_session "
                + "WHERE owner_user_id = ? ORDER BY created_at DESC", SESSION_MAPPER, ownerUserId);
    }

    public int insertEventsIdempotently(List<ArchivedEvent> events) {
        if (events.isEmpty()) return 0;
        int[][] counts = jdbc.batchUpdate(
                "INSERT IGNORE INTO rg_channel_event (channel, seq, message_id, sender_id, payload_json, server_ts) VALUES (?, ?, ?, ?, ?, ?)",
                events, 100, (ps, ev) -> {
                    ps.setString(1, ev.channel());
                    ps.setLong(2, ev.seq());
                    ps.setString(3, ev.messageId());
                    ps.setString(4, ev.senderId());
                    ps.setString(5, ev.payloadJson());
                    ps.setLong(6, ev.serverTimestamp());
                });
        return Arrays.stream(counts).flatMapToInt(Arrays::stream).filter(c -> c > 0).sum();
    }

    public List<ArchivedEvent> queryEventsAfterSeq(String channel, long afterSeq, int limit) {
        return jdbc.query("SELECT channel, seq, message_id, sender_id, payload_json, server_ts "
                        + "FROM rg_channel_event WHERE channel = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                (rs, i) -> new ArchivedEvent(rs.getString("channel"), rs.getLong("seq"), rs.getString("message_id"),
                        rs.getString("sender_id"), rs.getString("payload_json"), rs.getLong("server_ts")),
                channel, afterSeq, limit);
    }
}

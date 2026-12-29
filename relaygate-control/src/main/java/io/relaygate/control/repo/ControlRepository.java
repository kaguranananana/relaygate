package io.relaygate.control.repo;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Cold-path JDBC repository for device/session ownership and idempotent batched event archiving.
 * Ownership updates are strictly owner-scoped to prevent cross-user hijacking.
 */
@Repository
public class ControlRepository {

    public record DeviceRecord(String deviceId, String ownerUserId, String name, String status, long createdAt) {
    }

    public record SessionRecord(String sessionId,
                                String deviceId,
                                String ownerUserId,
                                String title,
                                long createdAt,
                                String source,
                                String nativeId) {
        public SessionRecord(String sessionId, String deviceId, String ownerUserId, String title, long createdAt) {
            this(sessionId, deviceId, ownerUserId, title, createdAt, null, null);
        }
    }

    public record ArchivedEvent(
            String channel,
            long seq,
            String messageId,
            String senderId,
            String payloadJson,
            long serverTimestamp
    ) {
    }

    private final JdbcTemplate jdbc;

    public ControlRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Registers or updates a device ONLY if it does not exist or is already owned by {@code device.ownerUserId()}.
     *
     * @return {@code false} if the device already exists under a different owner.
     */
    public boolean upsertDeviceForOwner(DeviceRecord device) {
        Optional<String> existingOwner = findDeviceOwner(device.deviceId());
        if (existingOwner.isPresent()) {
            if (!existingOwner.get().equals(device.ownerUserId())) {
                return false;
            }
            jdbc.update(
                    "UPDATE rg_device SET name = ?, status = ? WHERE device_id = ? AND owner_user_id = ?",
                    device.name(), device.status(), device.deviceId(), device.ownerUserId());
            return true;
        }
        jdbc.update(
                "INSERT INTO rg_device (device_id, owner_user_id, name, status, created_at) VALUES (?, ?, ?, ?, ?)",
                device.deviceId(), device.ownerUserId(), device.name(), device.status(), device.createdAt());
        return true;
    }

    public Optional<String> findDeviceOwner(String deviceId) {
        List<String> rows = jdbc.query(
                "SELECT owner_user_id FROM rg_device WHERE device_id = ?",
                (rs, rowNum) -> rs.getString("owner_user_id"),
                deviceId);
        return rows.stream().findFirst();
    }

    public List<DeviceRecord> listDevicesByOwner(String ownerUserId) {
        return jdbc.query(
                "SELECT device_id, owner_user_id, name, status, created_at FROM rg_device WHERE owner_user_id = ? ORDER BY created_at DESC",
                (rs, rowNum) -> new DeviceRecord(
                        rs.getString("device_id"),
                        rs.getString("owner_user_id"),
                        rs.getString("name"),
                        rs.getString("status"),
                        rs.getLong("created_at")),
                ownerUserId);
    }

    /**
     * Registers or updates a session ONLY if it does not exist or is already owned by {@code session.ownerUserId()}.
     *
     * @return {@code false} if the session already exists under a different owner.
     */
    public boolean upsertSessionForOwner(SessionRecord session) {
        String safeTitle = truncate(session.title(), 255);
        Optional<String> existingOwner = findSessionOwner(session.sessionId());
        if (existingOwner.isPresent()) {
            if (!existingOwner.get().equals(session.ownerUserId())) {
                return false;
            }
            jdbc.update(
                    "UPDATE rg_session SET device_id = ?, title = ?, source = COALESCE(?, source), native_id = COALESCE(?, native_id) "
                            + "WHERE session_id = ? AND owner_user_id = ?",
                    session.deviceId(), safeTitle, session.source(), session.nativeId(),
                    session.sessionId(), session.ownerUserId());
            return true;
        }
        try {
            jdbc.update(
                    "INSERT INTO rg_session (session_id, device_id, owner_user_id, title, source, native_id, created_at) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    session.sessionId(), session.deviceId(), session.ownerUserId(), safeTitle,
                    session.source(), session.nativeId(), session.createdAt());
            return true;
        } catch (DataIntegrityViolationException race) {
            Optional<String> racedOwner = findSessionOwner(session.sessionId());
            if (racedOwner.isEmpty() || !racedOwner.get().equals(session.ownerUserId())) {
                return false;
            }
            jdbc.update(
                    "UPDATE rg_session SET device_id = ?, title = ?, source = COALESCE(?, source), native_id = COALESCE(?, native_id) "
                            + "WHERE session_id = ? AND owner_user_id = ?",
                    session.deviceId(), safeTitle, session.source(), session.nativeId(),
                    session.sessionId(), session.ownerUserId());
            return true;
        }
    }

    private static String truncate(String s, int maxLen) {
        if (s == null || s.length() <= maxLen) {
            return s;
        }
        return s.substring(0, maxLen);
    }

    public Optional<String> findSessionOwner(String sessionId) {
        List<String> rows = jdbc.query(
                "SELECT owner_user_id FROM rg_session WHERE session_id = ?",
                (rs, rowNum) -> rs.getString("owner_user_id"),
                sessionId);
        return rows.stream().findFirst();
    }

    public List<SessionRecord> listSessionsByOwner(String ownerUserId, String deviceId) {
        if (deviceId != null && !deviceId.isBlank()) {
            return jdbc.query(
                    "SELECT session_id, device_id, owner_user_id, title, source, native_id, created_at FROM rg_session "
                            + "WHERE owner_user_id = ? AND device_id = ? ORDER BY created_at DESC",
                    (rs, rowNum) -> new SessionRecord(
                            rs.getString("session_id"),
                            rs.getString("device_id"),
                            rs.getString("owner_user_id"),
                            rs.getString("title"),
                            rs.getLong("created_at"),
                            rs.getString("source"),
                            rs.getString("native_id")),
                    ownerUserId, deviceId);
        }
        return jdbc.query(
                "SELECT session_id, device_id, owner_user_id, title, source, native_id, created_at FROM rg_session "
                        + "WHERE owner_user_id = ? ORDER BY created_at DESC",
                (rs, rowNum) -> new SessionRecord(
                        rs.getString("session_id"),
                        rs.getString("device_id"),
                        rs.getString("owner_user_id"),
                        rs.getString("title"),
                        rs.getLong("created_at"),
                        rs.getString("source"),
                        rs.getString("native_id")),
                ownerUserId);
    }

    /**
     * Real JDBC batch insert using {@code INSERT IGNORE} (supported by MySQL 8 and H2 MySQL mode)
     * so duplicate {@code (channel, message_id)} entries are ignored without swallowing genuine SQL errors.
     */
    public int insertEventsIdempotently(List<ArchivedEvent> events) {
        if (events.isEmpty()) {
            return 0;
        }
        int[][] counts = jdbc.batchUpdate(
                "INSERT IGNORE INTO rg_channel_event (channel, seq, message_id, sender_id, payload_json, server_ts) "
                        + "VALUES (?, ?, ?, ?, ?, ?)",
                events,
                100,
                (ps, ev) -> {
                    ps.setString(1, ev.channel());
                    ps.setLong(2, ev.seq());
                    ps.setString(3, ev.messageId());
                    ps.setString(4, ev.senderId());
                    ps.setString(5, ev.payloadJson());
                    ps.setLong(6, ev.serverTimestamp());
                });
        return Arrays.stream(counts)
                .flatMapToInt(Arrays::stream)
                .filter(c -> c > 0)
                .sum();
    }

    public List<ArchivedEvent> queryEventsAfterSeq(String channel, long afterSeq, int limit) {
        return jdbc.query(
                "SELECT channel, seq, message_id, sender_id, payload_json, server_ts "
                        + "FROM rg_channel_event WHERE channel = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                (rs, rowNum) -> new ArchivedEvent(
                        rs.getString("channel"),
                        rs.getLong("seq"),
                        rs.getString("message_id"),
                        rs.getString("sender_id"),
                        rs.getString("payload_json"),
                        rs.getLong("server_ts")),
                channel, afterSeq, limit);
    }
}

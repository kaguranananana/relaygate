package io.relaygate.control.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.control.auth.ChannelAclService;
import io.relaygate.control.auth.ControlJwtService;
import io.relaygate.control.config.ControlProperties;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.ChannelName;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

/** Cold-path event archive ingestion and cursor-paginated cold replay guarded by JWT + channel ACL. */
@RestController
@RequestMapping("/api/v1")
@CrossOrigin(origins = "*")
public class EventArchiveController {

    private final ControlRepository repository;
    private final ControlProperties properties;
    private final ControlJwtService jwtService;
    private final ChannelAclService aclService;
    private final ObjectMapper objectMapper;

    public EventArchiveController(ControlRepository repository, ControlProperties properties,
                                  ControlJwtService jwtService, ChannelAclService aclService, ObjectMapper objectMapper) {
        this.repository = repository;
        this.properties = properties;
        this.jwtService = jwtService;
        this.aclService = aclService;
        this.objectMapper = objectMapper;
    }

    public record EventItem(String channel, long seq, String messageId, String senderId, Object payload, Long serverTimestamp) {}
    public record EventBatchRequest(List<EventItem> events) {}
    public record ReplayItem(String id, String channel, long seq, String senderId, Object payload, long serverTimestamp) {}

    @PostMapping("/events/batch")
    public ResponseEntity<Map<String, Object>> ingestBatch(
            @RequestHeader(value = "Authorization", required = false) String auth,
            @RequestBody EventBatchRequest req) {
        ControlJwtService.Principal principal = jwtService.requireBearer(auth);
        if (req == null || req.events() == null || req.events().isEmpty()) {
            return ResponseEntity.ok(Map.of("received", 0, "inserted", 0));
        }
        Set<String> checked = new HashSet<>();
        List<ControlRepository.ArchivedEvent> records = new ArrayList<>(req.events().size());
        long now = System.currentTimeMillis();
        for (EventItem item : req.events()) {
            ChannelName channel = ChannelName.parse(item.channel());
            if (checked.add(channel.value())) {
                assertChannelAccess(principal, channel);
            }
            if (item.messageId() == null || item.messageId().isBlank()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "event messageId must not be blank");
            }
            records.add(new ControlRepository.ArchivedEvent(
                    channel.value(), item.seq(), item.messageId(), item.senderId(),
                    serializePayload(item.payload()), item.serverTimestamp() != null ? item.serverTimestamp() : now));
        }
        return ResponseEntity.ok(Map.of("received", records.size(), "inserted", repository.insertEventsIdempotently(records)));
    }

    @GetMapping("/channels/{channel}/events")
    public Map<String, Object> coldReplay(@RequestHeader(value = "Authorization", required = false) String auth,
                                          @PathVariable String channel,
                                          @RequestParam(defaultValue = "0") long afterSeq,
                                          @RequestParam(defaultValue = "100") int limit) {
        ChannelName parsed = ChannelName.parse(channel);
        assertChannelAccess(jwtService.requireBearer(auth), parsed);

        int bounded = Math.max(1, Math.min(limit, properties.getMaxReplayLimit()));
        List<ControlRepository.ArchivedEvent> rows = repository.queryEventsAfterSeq(parsed.value(), afterSeq, bounded + 1);
        boolean hasMore = rows.size() > bounded;
        List<ReplayItem> items = (hasMore ? rows.subList(0, bounded) : rows).stream()
                .map(r -> new ReplayItem(r.messageId(), r.channel(), r.seq(), r.senderId(), deserializePayload(r.payloadJson()), r.serverTimestamp()))
                .toList();
        long nextSeq = items.isEmpty() ? afterSeq : items.get(items.size() - 1).seq();
        return Map.of("channel", parsed.value(), "afterSeq", afterSeq, "nextSeq", nextSeq, "hasMore", hasMore, "items", items);
    }

    private void assertChannelAccess(ControlJwtService.Principal principal, ChannelName channel) {
        if (!principal.isAdmin() && !aclService.isAllowed(principal.userId(), channel)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "access denied for channel " + channel.value());
        }
    }

    private String serializePayload(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload == null ? Map.of() : payload);
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "failed to serialize event payload", e);
        }
    }

    private Object deserializePayload(String json) {
        try {
            return objectMapper.readValue(json, Object.class);
        } catch (Exception e) {
            return json;
        }
    }
}

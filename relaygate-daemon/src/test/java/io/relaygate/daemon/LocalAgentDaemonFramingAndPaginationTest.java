package io.relaygate.daemon;

import io.relaygate.daemon.desktop.DesktopContentSanitizer;
import io.relaygate.daemon.desktop.SessionSource;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalAgentDaemonFramingAndPaginationTest {

    @Test
    void fragmentsLargeCjkPayloadSafelyBelowNetty64KiBLimitWithoutSplittingSurrogates() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 15_000; i++) {
            sb.append("长对话测试🚀");
        }
        String raw = sb.toString();
        assertTrue(raw.getBytes(StandardCharsets.UTF_8).length > 65_536);

        List<String> fragments = LocalAgentDaemon.fragmentText(raw, LocalAgentDaemon.MAX_WS_FRAME_CHARS);
        assertTrue(fragments.size() > 1);

        StringBuilder reassembled = new StringBuilder();
        for (String part : fragments) {
            assertTrue(part.getBytes(StandardCharsets.UTF_8).length <= 65_536,
                    "fragment exceeded Netty 64 KiB maxFrameBytes");
            assertFalse(Character.isHighSurrogate(part.charAt(part.length() - 1)),
                    "fragment split surrogate pair at end");
            assertFalse(Character.isLowSurrogate(part.charAt(0)),
                    "fragment split surrogate pair at start");
            reassembled.append(part);
        }
        assertEquals(raw, reassembled.toString());
    }

    @Test
    @SuppressWarnings("unchecked")
    void paginatesLongDesktopHistoryCleanlyFromTailBackward() {
        List<DesktopContentSanitizer.SanitizedTurn> turns = new ArrayList<>();
        for (int i = 1; i <= 45; i++) {
            turns.add(new DesktopContentSanitizer.SanitizedTurn(
                    "turn-" + i,
                    "completed",
                    null,
                    List.of(),
                    1_700_000_000_000L + i,
                    List.of(new DesktopContentSanitizer.SanitizedMessage("user", "q-" + i),
                            new DesktopContentSanitizer.SanitizedMessage("assistant", "a-" + i))
            ));
        }
        DesktopContentSanitizer.SanitizedHistory history = new DesktopContentSanitizer.SanitizedHistory(
                SessionSource.CODEX_DESKTOP, "th-long", "Long Chat", turns);

        Map<String, Object> page1 = history.toWireMapPage("session:long", 20, null, false);
        assertEquals(45, page1.get("totalTurns"));
        assertEquals(25, page1.get("startIndex"));
        assertEquals(45, page1.get("endIndex"));
        assertEquals(true, page1.get("hasMore"));
        assertEquals(20, ((List<?>) page1.get("turns")).size());

        Map<String, Object> page2 = history.toWireMapPage("session:long", 20, 25, false);
        assertEquals(5, page2.get("startIndex"));
        assertEquals(25, page2.get("endIndex"));
        assertEquals(true, page2.get("hasMore"));
        assertEquals(20, ((List<?>) page2.get("turns")).size());

        Map<String, Object> page3 = history.toWireMapPage("session:long", 20, 5, false);
        assertEquals(0, page3.get("startIndex"));
        assertEquals(5, page3.get("endIndex"));
        assertEquals(false, page3.get("hasMore"));
        assertEquals(5, ((List<?>) page3.get("turns")).size());
    }
}

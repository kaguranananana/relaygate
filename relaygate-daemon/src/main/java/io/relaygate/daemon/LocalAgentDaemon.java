package io.relaygate.daemon;

import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Lightweight local Agent Daemon bridging local shell / CLI agents (e.g. Claude Code / Codex / zsh)
 * to RelayGate over an outbound WebSocket connection (no public IP or NAT traversal required).
 *
 * <p>Usage:
 * {@code java -cp ... io.relaygate.daemon.LocalAgentDaemon ws://localhost:8090/ws mac-01}</p>
 */
public class LocalAgentDaemon {

    private final URI serverUri;
    private final ChannelName daemonChannel;
    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();
    private final ExecutorService runner = Executors.newSingleThreadExecutor();
    private final AtomicReference<Process> activeProcess = new AtomicReference<>();

    public LocalAgentDaemon(URI serverUri, String nodeId) {
        this.serverUri = serverUri;
        this.daemonChannel = ChannelName.of(ChannelNamespace.DAEMON, nodeId);
    }

    public void start() throws InterruptedException {
        CountDownLatch closed = new CountDownLatch(1);
        StringBuilder frameBuffer = new StringBuilder();

        WebSocket ws = HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .buildAsync(serverUri, new WebSocket.Listener() {
                    @Override
                    public void onOpen(WebSocket webSocket) {
                        System.out.println("[daemon] connected to " + serverUri + ", subscribing " + daemonChannel);
                        send(webSocket, WSEnvelope.builder(WSFrameType.SUBSCRIBE).channel(daemonChannel).build());
                        webSocket.request(1);
                    }

                    @Override
                    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                        frameBuffer.append(data);
                        if (last) {
                            handleFrame(webSocket, codec.decode(frameBuffer.toString()));
                            frameBuffer.setLength(0);
                        }
                        webSocket.request(1);
                        return null;
                    }

                    @Override
                    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                        System.out.println("[daemon] closed code=" + statusCode + " reason=" + reason);
                        closed.countDown();
                        return null;
                    }
                })
                .join();

        closed.await();
        runner.shutdownNow();
        ws.abort();
    }

    @SuppressWarnings("unchecked")
    private void handleFrame(WebSocket ws, WSEnvelope envelope) {
        if (envelope.getFrameType() != WSFrameType.DATA) {
            return;
        }
        if (envelope.isAckRequired() && envelope.getId() != null) {
            send(ws, WSEnvelope.builder(WSFrameType.ACK).ackId(envelope.getId()).build());
        }
        if (!(envelope.getPayload() instanceof Map<?, ?> map)) {
            return;
        }
        String type = String.valueOf(map.get("type"));
        if ("control".equals(type) && "stop".equals(map.get("command"))) {
            Process p = activeProcess.getAndSet(null);
            if (p != null) {
                p.destroyForcibly();
                System.out.println("[daemon] active process stopped by remote control command");
            }
            return;
        }
        if ("prompt".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? "session:demo-1" : String.valueOf(map.get("sessionChannel"));
            String content = map.get("content") == null ? "" : String.valueOf(map.get("content"));
            runner.execute(() -> streamShellOutput(ws, ChannelName.parse(sessionCh), content));
        }
    }

    private void streamShellOutput(WebSocket ws, ChannelName sessionChannel, String command) {
        try {
            Process proc = new ProcessBuilder("/bin/sh", "-c", command)
                    .redirectErrorStream(true)
                    .start();
            activeProcess.set(proc);
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    send(ws, WSEnvelope.builder(WSFrameType.DATA)
                            .id("chunk-" + UUID.randomUUID())
                            .channel(sessionChannel)
                            .payload(Map.of("type", "chunk", "delta", line))
                            .build());
                }
            }
            int exitCode = proc.waitFor();
            send(ws, WSEnvelope.builder(WSFrameType.DATA)
                    .id("done-" + UUID.randomUUID())
                    .channel(sessionChannel)
                    .payload(Map.of("type", "exit", "exitCode", exitCode))
                    .build());
        } catch (Exception e) {
            send(ws, WSEnvelope.builder(WSFrameType.DATA)
                    .id("err-" + UUID.randomUUID())
                    .channel(sessionChannel)
                    .payload(Map.of("type", "error", "message", e.getMessage()))
                    .build());
        } finally {
            activeProcess.set(null);
        }
    }

    private void send(WebSocket ws, WSEnvelope envelope) {
        ws.sendText(codec.encode(envelope), true);
    }

    public static void main(String[] args) throws Exception {
        String url = args.length > 0 ? args[0] : "ws://localhost:8090/ws";
        String nodeId = args.length > 1 ? args[1] : "mac-01";
        new LocalAgentDaemon(URI.create(url), nodeId).start();
    }
}

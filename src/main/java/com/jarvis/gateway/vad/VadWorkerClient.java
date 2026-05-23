package com.jarvis.gateway.vad;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

@Component
public class VadWorkerClient {

    private static final Logger log = LoggerFactory.getLogger(VadWorkerClient.class);

    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final ConcurrentMap<String, WebSocket> sockets = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;
    private final URI workerUri;

    public VadWorkerClient(
            ObjectMapper objectMapper,
            @Value("${jarvis.vad.worker-uri:ws://localhost:8765/vad}") String workerUri
    ) {
        this.objectMapper = objectMapper;
        this.workerUri = URI.create(workerUri);
    }

    public boolean connect(String sessionId, Consumer<Map<String, Object>> eventConsumer) {
        try {
            WebSocket socket = httpClient.newWebSocketBuilder()
                    .buildAsync(workerUri, new Listener(sessionId, objectMapper, eventConsumer))
                    .join();
            sockets.put(sessionId, socket);
            sendJson(socket, Map.of(
                    "type", "start_session",
                    "session_id", sessionId,
                    "audio_format", "pcm_s16le_16khz_mono",
                    "frame_ms", 20,
                    "timestamp", Instant.now().toString()
            ));
            log.info("Connected VAD worker: sessionId={} uri={}", sessionId, workerUri);
            return true;
        } catch (RuntimeException exception) {
            log.warn("VAD worker unavailable: sessionId={} uri={}", sessionId, workerUri, exception);
            return false;
        }
    }

    public void sendFrame(String sessionId, byte[] frame) {
        Optional.ofNullable(sockets.get(sessionId))
                .ifPresent(socket -> socket.sendBinary(ByteBuffer.wrap(frame), true));
    }

    public void close(String sessionId) {
        WebSocket socket = sockets.remove(sessionId);
        if (socket != null) {
            sendJson(socket, Map.of(
                    "type", "end_session",
                    "session_id", sessionId,
                    "timestamp", Instant.now().toString()
            ));
            socket.sendClose(WebSocket.NORMAL_CLOSURE, "session closed");
        }
    }

    private void sendJson(WebSocket socket, Map<String, Object> payload) {
        try {
            socket.sendText(objectMapper.writeValueAsString(payload), true);
        } catch (IOException exception) {
            log.warn("Failed to serialize VAD control message", exception);
        }
    }

    private static final class Listener implements WebSocket.Listener {
        private final String sessionId;
        private final ObjectMapper objectMapper;
        private final Consumer<Map<String, Object>> eventConsumer;
        private final StringBuilder textBuffer = new StringBuilder();

        private Listener(
                String sessionId,
                ObjectMapper objectMapper,
                Consumer<Map<String, Object>> eventConsumer
        ) {
            this.sessionId = sessionId;
            this.objectMapper = objectMapper;
            this.eventConsumer = eventConsumer;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            textBuffer.append(data);
            if (last) {
                try {
                    Map<String, Object> event = objectMapper.readValue(
                            textBuffer.toString(),
                            new TypeReference<>() {
                            }
                    );
                    eventConsumer.accept(event);
                } catch (IOException exception) {
                    log.warn("Invalid VAD worker event: sessionId={} payload={}", sessionId, textBuffer, exception);
                } finally {
                    textBuffer.setLength(0);
                }
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            log.info("VAD worker socket closed: sessionId={} status={} reason={}", sessionId, statusCode, reason);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            log.warn("VAD worker socket error: sessionId={}", sessionId, error);
        }
    }
}

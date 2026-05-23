package com.jarvis.gateway.websocket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jarvis.gateway.audio.AudioFrameSplitter;
import com.jarvis.gateway.audio.PcmWavCaptureWriter;
import com.jarvis.gateway.sessions.GatewaySession;
import com.jarvis.gateway.sessions.SessionManager;
import com.jarvis.gateway.vad.VadWorkerClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.BinaryWebSocketHandler;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Map;

@Component
public class AudioWebSocketHandler extends BinaryWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(AudioWebSocketHandler.class);

    private final SessionManager sessionManager;
    private final ObjectMapper objectMapper;
    private final PcmWavCaptureWriter captureWriter;
    private final AudioFrameSplitter frameSplitter;
    private final VadWorkerClient vadWorkerClient;

    public AudioWebSocketHandler(
            SessionManager sessionManager,
            ObjectMapper objectMapper,
            PcmWavCaptureWriter captureWriter,
            AudioFrameSplitter frameSplitter,
            VadWorkerClient vadWorkerClient
    ) {
        this.sessionManager = sessionManager;
        this.objectMapper = objectMapper;
        this.captureWriter = captureWriter;
        this.frameSplitter = frameSplitter;
        this.vadWorkerClient = vadWorkerClient;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession webSocketSession) throws Exception {
        GatewaySession gatewaySession = sessionManager.connect(webSocketSession);
        String capturePath = captureWriter.start(gatewaySession.getId()).toString();
        boolean vadConnected = vadWorkerClient.connect(gatewaySession.getId(), event -> forwardVadEvent(webSocketSession, event));
        log.info("Audio websocket connected: sessionId={}", gatewaySession.getId());

        sendJson(webSocketSession, Map.of(
                "type", "session_started",
                "session_id", gatewaySession.getId(),
                "audio_endpoint", "/ws/audio",
                "capture_file", capturePath,
                "audio_format", "pcm_s16le_16khz_mono",
                "vad_connected", vadConnected,
                "timestamp", Instant.now().toString()
        ));
    }

    @Override
    protected void handleBinaryMessage(WebSocketSession webSocketSession, BinaryMessage message) throws Exception {
        GatewaySession gatewaySession = sessionManager.require(webSocketSession.getId());
        byte[] audioBytes = readPayload(message.getPayload());
        int bytes = audioBytes.length;
        gatewaySession.recordAudioChunk(bytes);
        captureWriter.write(gatewaySession.getId(), ByteBuffer.wrap(audioBytes));
        int vadFrames = forwardFramesToVad(gatewaySession.getId(), ByteBuffer.wrap(audioBytes));

        log.debug(
                "Audio chunk received: sessionId={} chunkCount={} bytes={} totalBytes={}",
                gatewaySession.getId(),
                gatewaySession.getChunksReceived(),
                bytes,
                gatewaySession.getBytesReceived()
        );

        sendJson(webSocketSession, Map.of(
                "type", "audio_chunk_ack",
                "session_id", gatewaySession.getId(),
                "chunk_index", gatewaySession.getChunksReceived(),
                "bytes", bytes,
                "total_bytes", gatewaySession.getBytesReceived(),
                "vad_frames", vadFrames,
                "timestamp", Instant.now().toString()
        ));
    }

    @Override
    protected void handleTextMessage(WebSocketSession webSocketSession, TextMessage message) {
        GatewaySession gatewaySession = sessionManager.require(webSocketSession.getId());
        String payload = message.getPayload();

        try {
            if ("ping".equalsIgnoreCase(payload)) {
                sendJson(webSocketSession, Map.of(
                        "type", "pong",
                        "session_id", gatewaySession.getId(),
                        "timestamp", Instant.now().toString()
                ));
                return;
            }

            sendJson(webSocketSession, Map.of(
                    "type", "error",
                    "session_id", gatewaySession.getId(),
                    "message", "Only binary audio frames and text ping are supported in Step 1."
            ));
        } catch (IOException exception) {
            log.warn("Failed to send text response: sessionId={}", gatewaySession.getId(), exception);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession webSocketSession, Throwable exception) {
        log.warn("Audio websocket transport error: sessionId={}", webSocketSession.getId(), exception);
        vadWorkerClient.close(webSocketSession.getId());
        frameSplitter.clear(webSocketSession.getId());
        captureWriter.close(webSocketSession.getId());
        sessionManager.disconnect(webSocketSession.getId());
    }

    @Override
    public void afterConnectionClosed(WebSocketSession webSocketSession, CloseStatus status) {
        vadWorkerClient.close(webSocketSession.getId());
        frameSplitter.clear(webSocketSession.getId());
        captureWriter.close(webSocketSession.getId());
        sessionManager.disconnect(webSocketSession.getId());
        log.info("Audio websocket closed: sessionId={} status={}", webSocketSession.getId(), status);
    }

    private int forwardFramesToVad(String sessionId, java.nio.ByteBuffer payload) {
        int frameCount = 0;
        for (byte[] frame : frameSplitter.split(sessionId, payload)) {
            vadWorkerClient.sendFrame(sessionId, frame);
            frameCount++;
        }
        return frameCount;
    }

    private byte[] readPayload(ByteBuffer payload) {
        ByteBuffer copy = payload.asReadOnlyBuffer();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }

    private void forwardVadEvent(WebSocketSession webSocketSession, Map<String, Object> event) {
        try {
            sendJson(webSocketSession, event);
        } catch (IOException exception) {
            log.warn("Failed to forward VAD event: sessionId={}", webSocketSession.getId(), exception);
        }
    }

    private void sendJson(WebSocketSession webSocketSession, Map<String, Object> payload) throws IOException {
        if (!webSocketSession.isOpen()) {
            return;
        }
        synchronized (webSocketSession) {
            webSocketSession.sendMessage(new TextMessage(toJson(payload)));
        }
    }

    private String toJson(Map<String, Object> payload) throws JsonProcessingException {
        return objectMapper.writeValueAsString(payload);
    }
}

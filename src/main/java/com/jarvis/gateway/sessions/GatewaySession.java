package com.jarvis.gateway.sessions;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

public class GatewaySession {

    private final String id;
    private final Instant connectedAt;
    private final AtomicLong chunksReceived = new AtomicLong();
    private final AtomicLong bytesReceived = new AtomicLong();
    private volatile boolean connected;
    private volatile boolean ttsPlaying;
    private volatile boolean interrupting;
    private volatile String partialTranscript;
    private volatile String currentIntent;

    public GatewaySession(String id) {
        this.id = id;
        this.connectedAt = Instant.now();
        this.connected = true;
        this.partialTranscript = "";
    }

    public void recordAudioChunk(int byteCount) {
        chunksReceived.incrementAndGet();
        bytesReceived.addAndGet(byteCount);
    }

    public void disconnect() {
        connected = false;
        ttsPlaying = false;
        interrupting = false;
    }

    public String getId() {
        return id;
    }

    public Instant getConnectedAt() {
        return connectedAt;
    }

    public long getChunksReceived() {
        return chunksReceived.get();
    }

    public long getBytesReceived() {
        return bytesReceived.get();
    }

    public boolean isConnected() {
        return connected;
    }

    public boolean isTtsPlaying() {
        return ttsPlaying;
    }

    public void setTtsPlaying(boolean ttsPlaying) {
        this.ttsPlaying = ttsPlaying;
    }

    public boolean isInterrupting() {
        return interrupting;
    }

    public void setInterrupting(boolean interrupting) {
        this.interrupting = interrupting;
    }

    public String getPartialTranscript() {
        return partialTranscript;
    }

    public void setPartialTranscript(String partialTranscript) {
        this.partialTranscript = partialTranscript;
    }

    public String getCurrentIntent() {
        return currentIntent;
    }

    public void setCurrentIntent(String currentIntent) {
        this.currentIntent = currentIntent;
    }
}

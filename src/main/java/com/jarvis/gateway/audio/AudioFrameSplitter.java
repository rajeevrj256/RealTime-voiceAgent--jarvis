package com.jarvis.gateway.audio;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class AudioFrameSplitter {

    private final int frameBytes;
    private final ConcurrentMap<String, ByteArrayOutputStream> remainders = new ConcurrentHashMap<>();

    public AudioFrameSplitter(@Value("${jarvis.audio.frame-bytes:640}") int frameBytes) {
        this.frameBytes = frameBytes;
    }

    public List<byte[]> split(String sessionId, ByteBuffer audioBytes) {
        byte[] incoming = new byte[audioBytes.remaining()];
        audioBytes.get(incoming);

        ByteArrayOutputStream buffer = remainders.computeIfAbsent(sessionId, ignored -> new ByteArrayOutputStream());
        synchronized (buffer) {
            buffer.writeBytes(incoming);
            byte[] combined = buffer.toByteArray();

            List<byte[]> frames = new ArrayList<>();
            int offset = 0;
            while (offset + frameBytes <= combined.length) {
                byte[] frame = new byte[frameBytes];
                System.arraycopy(combined, offset, frame, 0, frameBytes);
                frames.add(frame);
                offset += frameBytes;
            }

            buffer.reset();
            if (offset < combined.length) {
                buffer.write(combined, offset, combined.length - offset);
            }

            return frames;
        }
    }

    public void clear(String sessionId) {
        remainders.remove(sessionId);
    }
}

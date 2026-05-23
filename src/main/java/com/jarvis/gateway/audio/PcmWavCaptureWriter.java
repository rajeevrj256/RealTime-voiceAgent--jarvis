package com.jarvis.gateway.audio;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class PcmWavCaptureWriter {

    private static final Logger log = LoggerFactory.getLogger(PcmWavCaptureWriter.class);
    private static final int SAMPLE_RATE = 16_000;
    private static final int CHANNELS = 1;
    private static final int BITS_PER_SAMPLE = 16;
    private static final int WAV_HEADER_BYTES = 44;

    private final ConcurrentMap<String, CaptureFile> captures = new ConcurrentHashMap<>();
    private final Path captureDirectory = Path.of("recordings");

    public Path start(String sessionId) throws IOException {
        Files.createDirectories(captureDirectory);
        Path wavPath = captureDirectory.resolve(sessionId + ".wav");
        RandomAccessFile file = new RandomAccessFile(wavPath.toFile(), "rw");
        file.setLength(0);
        writeHeader(file, 0);
        captures.put(sessionId, new CaptureFile(file, wavPath));
        return wavPath;
    }

    public void write(String sessionId, ByteBuffer audioBytes) throws IOException {
        CaptureFile capture = captures.get(sessionId);
        if (capture == null) {
            return;
        }

        byte[] bytes = new byte[audioBytes.remaining()];
        audioBytes.get(bytes);

        synchronized (capture) {
            capture.file.write(bytes);
            capture.dataBytes += bytes.length;
        }
    }

    public void close(String sessionId) {
        CaptureFile capture = captures.remove(sessionId);
        if (capture == null) {
            return;
        }

        synchronized (capture) {
            try {
                capture.file.seek(0);
                writeHeader(capture.file, capture.dataBytes);
                capture.file.close();
                log.info("Saved received audio capture: path={} bytes={}", capture.path, capture.dataBytes);
            } catch (IOException exception) {
                log.warn("Failed to finalize received audio capture: sessionId={}", sessionId, exception);
            }
        }
    }

    private void writeHeader(RandomAccessFile file, long dataBytes) throws IOException {
        long byteRate = (long) SAMPLE_RATE * CHANNELS * BITS_PER_SAMPLE / 8;
        int blockAlign = CHANNELS * BITS_PER_SAMPLE / 8;

        file.writeBytes("RIFF");
        writeLittleEndianInt(file, 36 + dataBytes);
        file.writeBytes("WAVE");
        file.writeBytes("fmt ");
        writeLittleEndianInt(file, 16);
        writeLittleEndianShort(file, 1);
        writeLittleEndianShort(file, CHANNELS);
        writeLittleEndianInt(file, SAMPLE_RATE);
        writeLittleEndianInt(file, byteRate);
        writeLittleEndianShort(file, blockAlign);
        writeLittleEndianShort(file, BITS_PER_SAMPLE);
        file.writeBytes("data");
        writeLittleEndianInt(file, dataBytes);

        if (file.getFilePointer() != WAV_HEADER_BYTES) {
            throw new IOException("Invalid WAV header length: " + file.getFilePointer());
        }
    }

    private void writeLittleEndianInt(RandomAccessFile file, long value) throws IOException {
        file.write(ByteBuffer.allocate(Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt((int) value)
                .array());
    }

    private void writeLittleEndianShort(RandomAccessFile file, int value) throws IOException {
        file.write(ByteBuffer.allocate(Short.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putShort((short) value)
                .array());
    }

    private static final class CaptureFile {
        private final RandomAccessFile file;
        private final Path path;
        private long dataBytes;

        private CaptureFile(RandomAccessFile file, Path path) {
            this.file = file;
            this.path = path;
        }
    }
}

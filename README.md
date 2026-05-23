# Jarvis Realtime Voice Gateway

Step 1 from the architecture plan: a Java WebSocket gateway that accepts realtime binary audio chunks and tracks sessions.

## Run

```powershell
mvn spring-boot:run
```

The gateway listens on:

```text
ws://localhost:8080/ws/audio
```

## Current Behavior

- Creates one gateway session per WebSocket connection.
- Accepts binary WebSocket frames as audio chunks.
- Tracks chunk count and total bytes per session in memory.
- Saves received PCM audio to `recordings/<session-id>.wav` for Step 1 validation.
- Sends JSON control messages back to the client:
  - `session_started`
  - `audio_chunk_ack`
  - `pong`
- Supports duplex traffic at the protocol level: client sends binary audio, server sends control messages back immediately.

This intentionally does not include VAD, STT, TTS, Redis, device control, or frontend work yet.

## Test With Real Microphone Audio

Start the Python VAD worker first:

```powershell
python .\ai-python\vad\vad_worker.py
```

In another terminal, start the Java gateway:

```powershell
mvn spring-boot:run
```

Then list your available microphones:

```powershell
python .\scripts\mic_client.py --list-devices
```

Then run with the correct microphone device index:

```powershell
python .\scripts\mic_client.py --device-index 1
```

The client streams 16 kHz mono 16-bit PCM in 100 ms chunks until you press Enter or Ctrl+C. Watch the live `rms` and `peak` values:

- If `rms` and `peak` stay near `0` while you speak, the selected input device is wrong or Windows microphone permission/input level is blocking capture.
- If the level meter moves while you speak, real audio is being sent.

When it finishes, compare:

- `recordings/client-last.wav`: what the Python microphone client captured locally.
- `recordings/<session-id>.wav`: what the Java gateway received and wrote.

If both play back clearly and sound the same, Step 1 audio transport is correct.

## Audio Pipeline + VAD

Current flow:

```text
Mic client -> Java gateway -> 20ms frame splitter -> Python VAD worker -> speech segment files
```

Responsibilities:

- Java gateway receives client WebSocket audio and orchestrates the stream.
- Java splits incoming PCM into 20 ms frames, which are 640 bytes at 16 kHz mono 16-bit PCM.
- Python VAD worker decides speech vs silence/noise.
- Python keeps a 500 ms pre-speech buffer so the first word is not clipped.
- Python waits for 700 ms of silence before flushing a speech segment.
- Speech segments are saved in `speech_segments/*.wav`; these are the files that should later go to STT.

Run order:

```powershell
python .\ai-python\vad\vad_worker.py
mvn spring-boot:run
python .\scripts\mic_client.py --device-index 1
```

The VAD worker currently uses a Python energy-based fallback because this environment does not have `torch`, `torchaudio`, or `onnxruntime` installed. The boundary is intentionally correct: Java does not make VAD decisions. Replace `EnergyVadEngine` in `ai-python/vad/vad_worker.py` with Silero later without changing the Java gateway orchestration.

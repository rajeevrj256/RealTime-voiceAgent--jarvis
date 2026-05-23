import argparse
import asyncio
import audioop
import json
import os
import sys
import threading
import wave

import pyaudio
import websockets


SAMPLE_RATE = 16_000
CHANNELS = 1
SAMPLE_WIDTH_BYTES = 2
FORMAT = pyaudio.paInt16


async def receive_until(websocket, expected_type: str) -> dict:
    while True:
        event = json.loads(await websocket.recv())
        event_type = event.get("type")

        if event_type == expected_type:
            return event

        if event_type == "vad_result":
            speech_marker = "speech" if event.get("speech") else "silence"
            sys.stdout.write(
                "\r"
                f"vad={speech_marker} confidence={event.get('confidence')} rms={event.get('rms')} "
            )
            sys.stdout.flush()
            continue

        if event_type == "speech_segment_ready":
            print(f"\nSpeech segment ready: {event.get('path')} duration_ms={event.get('duration_ms')}")
            continue

        print(f"\nSERVER EVENT: {event}")


def list_input_devices(audio: pyaudio.PyAudio) -> None:
    print("Input devices:")
    for index in range(audio.get_device_count()):
        info = audio.get_device_info_by_index(index)
        if int(info.get("maxInputChannels", 0)) > 0:
            default_marker = " (default)" if index == audio.get_default_input_device_info().get("index") else ""
            print(
                f"  {index}: {info.get('name')}"
                f" | channels={int(info.get('maxInputChannels', 0))}"
                f" | default_rate={int(info.get('defaultSampleRate', 0))}"
                f"{default_marker}"
            )


def level_bar(chunk: bytes) -> str:
    rms = audioop.rms(chunk, SAMPLE_WIDTH_BYTES)
    peak = audioop.max(chunk, SAMPLE_WIDTH_BYTES)
    filled = min(40, int(rms / 600))
    return f"[{'#' * filled}{'.' * (40 - filled)}] rms={rms:5d} peak={peak:5d}"


def start_enter_stop_event() -> threading.Event:
    stop_event = threading.Event()

    def wait_for_enter() -> None:
        try:
            input()
            stop_event.set()
        except EOFError:
            pass

    threading.Thread(target=wait_for_enter, daemon=True).start()
    return stop_event


async def main() -> None:
    parser = argparse.ArgumentParser(description="Stream microphone PCM chunks to the Jarvis gateway.")
    parser.add_argument("--uri", default="ws://localhost:8080/ws/audio")
    parser.add_argument("--seconds", type=float, default=0, help="Duration to record. 0 means run until Enter/Ctrl+C.")
    parser.add_argument("--chunk-ms", type=int, default=100)
    parser.add_argument("--device-index", type=int, default=None, help="PyAudio input device index.")
    parser.add_argument("--list-devices", action="store_true", help="List input devices and exit.")
    parser.add_argument("--local-wav", default="recordings/client-last.wav")
    args = parser.parse_args()

    audio = pyaudio.PyAudio()

    if args.list_devices:
        list_input_devices(audio)
        audio.terminate()
        return

    frames_per_chunk = int(SAMPLE_RATE * args.chunk_ms / 1000)
    total_chunks = int(args.seconds * 1000 / args.chunk_ms) if args.seconds > 0 else None

    device_info = (
        audio.get_device_info_by_index(args.device_index)
        if args.device_index is not None
        else audio.get_default_input_device_info()
    )

    stream = audio.open(
        format=FORMAT,
        channels=CHANNELS,
        rate=SAMPLE_RATE,
        input=True,
        input_device_index=args.device_index,
        frames_per_buffer=frames_per_chunk,
    )

    print(f"Connecting to {args.uri}")
    print(f"Input device: {int(device_info.get('index'))}: {device_info.get('name')}")
    print(f"Format: 16 kHz mono signed 16-bit PCM, {args.chunk_ms}ms chunks, {frames_per_chunk} frames/chunk")
    if total_chunks is None:
        print("Streaming until you press Enter or Ctrl+C.")
    else:
        print(f"Recording {args.seconds:.1f}s.")

    local_frames = []
    stop_event = start_enter_stop_event() if total_chunks is None else threading.Event()

    interrupted = False

    try:
        async with websockets.connect(args.uri) as websocket:
            started = await receive_until(websocket, "session_started")
            print("SERVER:", started)
            print("Server capture file:", started.get("capture_file"))
            print("VAD connected:", started.get("vad_connected"))
            print("Speak now. Watch the level meter; it should move when you talk.")

            try:
                index = 0
                while total_chunks is None or index < total_chunks:
                    if stop_event.is_set():
                        break
                    index += 1
                    chunk = stream.read(frames_per_chunk, exception_on_overflow=False)
                    local_frames.append(chunk)

                    await websocket.send(chunk)
                    ack = await receive_until(websocket, "audio_chunk_ack")
                    sys.stdout.write(
                        "\r"
                        f"chunk={index} bytes={len(chunk)} "
                        f"server_total={ack.get('total_bytes')} "
                        f"{level_bar(chunk)}"
                    )
                    sys.stdout.flush()
            except (KeyboardInterrupt, asyncio.CancelledError):
                interrupted = True

            if interrupted:
                print("\nStopped. Closing websocket so the server finalizes its WAV header.")
            else:
                print("\nDone. Closing websocket so the server finalizes its WAV header.")
    except KeyboardInterrupt:
        interrupted = True
        print("\nStopped. Closing websocket so the server finalizes its WAV header.")
    finally:
        stream.stop_stream()
        stream.close()
        audio.terminate()

    local_wav_dir = os.path.dirname(args.local_wav)
    if local_wav_dir:
        os.makedirs(local_wav_dir, exist_ok=True)

    with wave.open(args.local_wav, "wb") as wav:
        wav.setnchannels(CHANNELS)
        wav.setsampwidth(SAMPLE_WIDTH_BYTES)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(b"".join(local_frames))

    print(f"Local microphone reference saved: {args.local_wav}")


if __name__ == "__main__":
    asyncio.run(main())

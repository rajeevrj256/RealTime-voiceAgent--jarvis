import argparse
import asyncio
import collections
import json
import math
import os
import time
import wave
from dataclasses import dataclass
from typing import Deque, Optional

import numpy as np
import websockets


SAMPLE_RATE = 16_000
CHANNELS = 1
SAMPLE_WIDTH_BYTES = 2
FRAME_MS = 20
FRAME_BYTES = int(SAMPLE_RATE * FRAME_MS / 1000) * SAMPLE_WIDTH_BYTES


@dataclass
class VadDecision:
    speech: bool
    confidence: float
    rms: float
    timestamp: int


class EnergyVadEngine:
    """Temporary Python VAD engine until Silero/ONNX dependencies are installed."""

    def __init__(self, speech_rms_threshold: float, noise_floor_alpha: float = 0.98):
        self.speech_rms_threshold = speech_rms_threshold
        self.noise_floor_alpha = noise_floor_alpha
        self.noise_floor = 80.0

    def analyze(self, pcm_s16le: bytes) -> VadDecision:
        samples = np.frombuffer(pcm_s16le, dtype=np.int16)
        if samples.size == 0:
            rms = 0.0
        else:
            rms = float(math.sqrt(np.mean(samples.astype(np.float32) ** 2)))

        if rms < self.speech_rms_threshold:
            self.noise_floor = (self.noise_floor_alpha * self.noise_floor) + ((1 - self.noise_floor_alpha) * rms)

        dynamic_threshold = max(self.speech_rms_threshold, self.noise_floor * 3.0)
        confidence = min(1.0, max(0.0, (rms - dynamic_threshold) / max(dynamic_threshold * 2.0, 1.0)))
        speech = rms >= dynamic_threshold

        return VadDecision(
            speech=speech,
            confidence=round(confidence, 4),
            rms=round(rms, 2),
            timestamp=int(time.time() * 1000),
        )


class SpeechSegmenter:
    def __init__(
        self,
        session_id: str,
        pre_speech_ms: int,
        silence_timeout_ms: int,
        min_speech_ms: int,
        output_dir: str,
    ):
        self.session_id = session_id
        self.max_pre_frames = pre_speech_ms // FRAME_MS
        self.silence_timeout_frames = silence_timeout_ms // FRAME_MS
        self.min_speech_frames = min_speech_ms // FRAME_MS
        self.output_dir = output_dir

        self.state = "IDLE"
        self.pre_speech_buffer: Deque[bytes] = collections.deque(maxlen=self.max_pre_frames)
        self.segment_frames: list[bytes] = []
        self.silence_frames = 0
        self.segment_index = 0

    def accept(self, frame: bytes, decision: VadDecision) -> Optional[dict]:
        if self.state == "IDLE":
            self.pre_speech_buffer.append(frame)
            if decision.speech:
                self.state = "COLLECTING"
                self.segment_frames = list(self.pre_speech_buffer)
                self.silence_frames = 0
            return None

        if self.state == "COLLECTING":
            self.segment_frames.append(frame)
            if decision.speech:
                self.silence_frames = 0
                return None

            self.silence_frames += 1
            if self.silence_frames >= self.silence_timeout_frames:
                return self.flush()

        return None

    def flush(self) -> Optional[dict]:
        speech_frames = len(self.segment_frames) - self.silence_frames
        total_ms = len(self.segment_frames) * FRAME_MS

        self.state = "IDLE"
        self.pre_speech_buffer.clear()
        self.silence_frames = 0

        if speech_frames < self.min_speech_frames:
            self.segment_frames = []
            return None

        self.segment_index += 1
        segment_path = self._write_segment(self.segment_frames, self.segment_index)
        self.segment_frames = []

        return {
            "type": "speech_segment_ready",
            "session_id": self.session_id,
            "segment_index": self.segment_index,
            "duration_ms": total_ms,
            "audio_format": "pcm_s16le_16khz_mono",
            "path": segment_path,
            "timestamp": int(time.time() * 1000),
        }

    def _write_segment(self, frames: list[bytes], segment_index: int) -> str:
        os.makedirs(self.output_dir, exist_ok=True)
        path = os.path.join(self.output_dir, f"{self.session_id}-segment-{segment_index:03d}.wav")
        with wave.open(path, "wb") as wav:
            wav.setnchannels(CHANNELS)
            wav.setsampwidth(SAMPLE_WIDTH_BYTES)
            wav.setframerate(SAMPLE_RATE)
            wav.writeframes(b"".join(frames))
        return path


async def handle_client(websocket, args) -> None:
    session_id = "unknown"
    engine = EnergyVadEngine(speech_rms_threshold=args.speech_rms_threshold)
    segmenter: Optional[SpeechSegmenter] = None
    frame_index = 0

    async for message in websocket:
        if isinstance(message, str):
            event = json.loads(message)
            event_type = event.get("type")

            if event_type == "start_session":
                session_id = event["session_id"]
                segmenter = SpeechSegmenter(
                    session_id=session_id,
                    pre_speech_ms=args.pre_speech_ms,
                    silence_timeout_ms=args.silence_timeout_ms,
                    min_speech_ms=args.min_speech_ms,
                    output_dir=args.output_dir,
                )
                await websocket.send(json.dumps({
                    "type": "vad_session_started",
                    "session_id": session_id,
                    "engine": "energy_fallback",
                    "frame_ms": FRAME_MS,
                    "pre_speech_ms": args.pre_speech_ms,
                    "silence_timeout_ms": args.silence_timeout_ms,
                    "timestamp": int(time.time() * 1000),
                }))

            elif event_type == "end_session":
                if segmenter is not None:
                    final_segment = segmenter.flush()
                    if final_segment is not None:
                        await websocket.send(json.dumps(final_segment))
                await websocket.close()

            continue

        if segmenter is None:
            await websocket.send(json.dumps({
                "type": "vad_error",
                "session_id": session_id,
                "message": "Binary audio received before start_session.",
                "timestamp": int(time.time() * 1000),
            }))
            continue

        if len(message) != FRAME_BYTES:
            await websocket.send(json.dumps({
                "type": "vad_error",
                "session_id": session_id,
                "message": f"Expected {FRAME_BYTES} byte 20ms PCM frame, got {len(message)} bytes.",
                "timestamp": int(time.time() * 1000),
            }))
            continue

        frame_index += 1
        decision = engine.analyze(message)
        segment = segmenter.accept(message, decision)

        await websocket.send(json.dumps({
            "type": "vad_result",
            "session_id": session_id,
            "frame_index": frame_index,
            "speech": decision.speech,
            "confidence": decision.confidence,
            "rms": decision.rms,
            "state": segmenter.state,
            "timestamp": decision.timestamp,
        }))

        if segment is not None:
            await websocket.send(json.dumps(segment))


async def run_server(args) -> None:
    async with websockets.serve(lambda ws: handle_client(ws, args), args.host, args.port, max_size=2**20):
        print(f"VAD worker listening on ws://{args.host}:{args.port}/vad")
        print("Engine: energy_fallback (install Silero/ONNX later without changing Java orchestration)")
        await asyncio.Future()


def parse_args():
    parser = argparse.ArgumentParser(description="Jarvis Python VAD worker.")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--pre-speech-ms", type=int, default=500)
    parser.add_argument("--silence-timeout-ms", type=int, default=700)
    parser.add_argument("--min-speech-ms", type=int, default=200)
    parser.add_argument("--speech-rms-threshold", type=float, default=500.0)
    parser.add_argument("--output-dir", default="speech_segments")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(run_server(parse_args()))

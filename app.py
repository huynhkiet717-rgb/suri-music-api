import asyncio
import subprocess
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse

app = FastAPI(title="Suri Cloud Music API")


@app.get("/")
def health():
    return {"status": "ok", "service": "suri-music-api"}


def resolve_audio_url(query: str) -> str:
    q = query.strip()
    if q.startswith("http://") or q.startswith("https://"):
        targets = [q]
    else:
        targets = [f"ytsearch1:{q}", f"scsearch1:{q}"]

    for target in targets:
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "--quiet",
            "-f",
            "bestaudio/best",
            "-g",
            target,
        ]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
            if res.returncode == 0:
                for line in res.stdout.splitlines():
                    url = line.strip()
                    if url.startswith("http://") or url.startswith("https://"):
                        return url
        except Exception:
            continue
    return ""


@app.get("/play")
async def play_music(q: str = Query(..., min_length=1)):
    stream_url = await asyncio.to_thread(resolve_audio_url, q)
    if not stream_url:
        raise HTTPException(status_code=404, detail="Khong tim thay bai hat")

    ffmpeg_cmd = [
        "ffmpeg",
        "-nostdin",
        "-loglevel",
        "error",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "3",
        "-i",
        stream_url,
        "-vn",
        "-ac",
        "1",
        "-ar",
        "16000",
        "-b:a",
        "64k",
        "-f",
        "mp3",
        "pipe:1",
    ]

    proc = await asyncio.create_subprocess_exec(
        *ffmpeg_cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )

    async def iter_mp3():
        try:
            while True:
                chunk = await proc.stdout.read(8192)
                if not chunk:
                    break
                yield chunk
        finally:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.wait()

    return StreamingResponse(iter_mp3(), media_type="audio/mpeg")
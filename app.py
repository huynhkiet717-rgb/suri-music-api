import asyncio
import subprocess
import time
from collections import deque
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse

app = FastAPI(title="Suri Cloud API (Music + Remote Cam)")

# In-memory registry per robot: device_id -> state
REMOTE_DEVICES: dict[str, dict] = {}


def get_or_create_device(device_id: str, pin: str) -> dict:
    dev = REMOTE_DEVICES.get(device_id)
    if dev is None:
        dev = {
            "pin": pin,
            "frame": b"",
            "frame_ts": 0.0,
            "robot_seen_ts": 0.0,
            "last_viewer_ts": 0.0,
            "cmds": deque(maxlen=12),
        }
        REMOTE_DEVICES[device_id] = dev
    else:
        dev["pin"] = pin
    return dev


def pop_cmds_response(dev: dict, default_text: str) -> str:
    if dev["cmds"]:
        items = []
        while dev["cmds"]:
            items.append(dev["cmds"].popleft())
        return "CMD:" + "|".join(items)
    return default_text


@app.get("/")
def health():
    return {"status": "ok", "service": "suri-music-api", "remote_devices": len(REMOTE_DEVICES)}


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


@app.get("/cam/poll")
async def cam_poll(id: str = Query(..., min_length=2), pin: str = Query("123456", min_length=1)):
    dev = get_or_create_device(id.strip(), pin.strip())
    now = time.time()
    dev["robot_seen_ts"] = now
    if dev["cmds"]:
        return PlainTextResponse(pop_cmds_response(dev, "IDLE"))
    if now - dev["last_viewer_ts"] <= 15.0:
        return PlainTextResponse("WATCH")
    return PlainTextResponse("IDLE")


@app.post("/cam/push")
async def cam_push(request: Request, id: str = Query(..., min_length=2), pin: str = Query("123456", min_length=1)):
    body = await request.body()
    dev = get_or_create_device(id.strip(), pin.strip())
    now = time.time()
    dev["robot_seen_ts"] = now
    if body:
        dev["frame"] = body
        dev["frame_ts"] = now
    if dev["cmds"]:
        return PlainTextResponse(pop_cmds_response(dev, "OK"))
    if now - dev["last_viewer_ts"] > 15.0:
        return PlainTextResponse("SLEEP")
    return PlainTextResponse("OK")


@app.get("/cam/frame")
async def cam_frame(id: str = Query(..., min_length=2), pin: str = Query(..., min_length=1)):
    dev = REMOTE_DEVICES.get(id.strip())
    if not dev:
        raise HTTPException(status_code=404, detail="Robot chua online")
    if dev["pin"] != pin.strip():
        raise HTTPException(status_code=403, detail="Sai ma PIN")
    dev["last_viewer_ts"] = time.time()
    if not dev["frame"] or (time.time() - dev["frame_ts"] > 20.0):
        raise HTTPException(status_code=503, detail="Dang cho khung hinh tu Suri...")
    return Response(
        content=dev["frame"],
        media_type="image/jpeg",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate"},
    )


@app.get("/cam/cmd")
async def cam_cmd(
    id: str = Query(..., min_length=2),
    pin: str = Query(..., min_length=1),
    c: str = Query(..., min_length=1),
    q: str = Query("", max_length=140),
):
    dev = REMOTE_DEVICES.get(id.strip())
    if not dev:
        raise HTTPException(status_code=404, detail="Robot chua online")
    if dev["pin"] != pin.strip():
        raise HTTPException(status_code=403, detail="Sai ma PIN")
    dev["last_viewer_ts"] = time.time()
    cmd_str = c.strip()
    if q.strip():
        cmd_str = f"{cmd_str}&q={q.strip()}"
    dev["cmds"].append(cmd_str)
    return PlainTextResponse("OK")


@app.get("/watch", response_class=HTMLResponse)
async def watch_page():
    return """<!DOCTYPE html><html><head><meta charset='utf-8'>
<meta name='viewport' content='width=device-width,initial-scale=1'>
<title>Suri Remote Camera</title>
<style>
body{margin:0;background:#0f172a;color:#f8fafc;font-family:sans-serif;text-align:center;padding:12px}
h3{margin:6px 0 10px;color:#38bdf8}
.card{max-width:460px;margin:0 auto 12px;background:#1e293b;padding:12px;border-radius:12px;border:1px solid #334155}
img{width:100%;max-width:460px;min-height:220px;object-fit:contain;border-radius:12px;border:2px solid #334155;background:#000}
.pad{display:grid;grid-template-columns:repeat(3,86px);gap:8px;justify-content:center;margin:12px auto}
.row{display:flex;gap:6px;justify-content:center;flex-wrap:wrap;margin:10px auto;max-width:460px}
button{padding:11px 10px;font-size:14px;font-weight:bold;border:none;border-radius:10px;background:#2563eb;color:#fff;cursor:pointer}
button:active{background:#1d4ed8}.stop{background:#dc2626}.head{background:#0d9488}.ui{background:#7c3aed}.wake{background:#059669}
input{padding:9px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#fff;width:150px;font-size:14px}
#status{font-size:13px;color:#94a3b8;margin:6px 0}
</style></head><body>
<h3>SURI XEM TU XA</h3>
<div class='card'>
  <div class='row' style='margin:0'>
    <input id='rid' placeholder='Ma Robot (vd: suri-xxxxxx)'/>
    <input id='rpin' type='password' placeholder='Ma PIN'/>
    <button class='head' onclick='connectCam()'>Ket Noi</button>
  </div>
  <div id='status'>Nhap Ma Robot va PIN de xem camera</div>
</div>
<div id='panel' style='display:none'>
  <img id='cam' alt='Dang ket noi camera Suri...'/>
  <div class='pad'>
    <button class='head' onclick="cmd('STRAFE_LEFT')">Ngang T</button>
    <button onclick="cmd('FORWARD')">Tien</button>
    <button class='head' onclick="cmd('STRAFE_RIGHT')">Ngang P</button>
    <button onclick="cmd('LEFT')">Trai</button>
    <button class='stop' onclick="cmd('STOP')">DUNG</button>
    <button onclick="cmd('RIGHT')">Phai</button>
    <div></div><button onclick="cmd('BACKWARD')">Lui</button><div></div>
  </div>
  <div class='row'>
    <button class='head' onclick="cmd('HEAD_LEFT')">Dau Trai</button>
    <button class='head' onclick="cmd('HEAD_CENTER')">Nhin Thang</button>
    <button class='head' onclick="cmd('HEAD_RIGHT')">Dau Phai</button>
    <button class='head' onclick="cmd('HEAD_NOD')">Gat Dau</button>
  </div>
  <div class='row'>
    <button class='ui' onclick="cmd('UI_MOCHAN')">Mat Mochan</button>
    <button class='ui' onclick="cmd('UI_CLASSIC')">Man Hinh Chu</button>
    <button class='ui' onclick="cmd('UI_CLOCK')">Anh Be+Gio</button>
  </div>
  <div class='row'>
    <button class='head' onclick="cmd('VOL_DOWN')">Am -</button>
    <button class='head' onclick="cmd('VOL_UP')">Am +</button>
    <button class='wake' onclick="cmd('WAKE_SURI')">Danh Thuc Suri</button>
    <button class='stop' onclick="if(confirm('Cho Suri ngu dong tu xa?'))cmd('SLEEP_NOW')">Ngu Dong</button>
  </div>
  <div class='row'>
    <input id='song' placeholder='Ten bai hat...'/>
    <button onclick='play()'>Phat Nhac</button>
    <button class='stop' onclick="cmd('STOP_MUSIC')">Tat Nhac</button>
  </div>
</div>
<script>
const p=new URLSearchParams(location.search);
const ridEl=document.getElementById('rid'), rpinEl=document.getElementById('rpin'), stEl=document.getElementById('status'), cam=document.getElementById('cam');
ridEl.value=p.get('id')||localStorage.getItem('suri_id')||'';
rpinEl.value=p.get('pin')||localStorage.getItem('suri_pin')||'123456';
let active=false, timer=null;
function connectCam(){
  const id=ridEl.value.trim(), pin=rpinEl.value.trim();
  if(!id||!pin){stEl.textContent='Vui long nhap du Ma Robot va PIN';return;}
  localStorage.setItem('suri_id',id); localStorage.setItem('suri_pin',pin);
  document.getElementById('panel').style.display='block';
  active=true; stEl.textContent='Dang ket noi toi '+id+'...';
  loadNext();
}
function loadNext(){
  if(!active)return;
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  cam.src='/cam/frame?id='+id+'&pin='+pin+'&t='+Date.now();
}
cam.onload=()=>{stEl.textContent='Dang xem truc tiep ('+ridEl.value.trim()+')'; clearTimeout(timer); timer=setTimeout(loadNext,200);};
cam.onerror=()=>{stEl.textContent='Dang cho Suri gui hinh (hoac sai PIN)...'; clearTimeout(timer); timer=setTimeout(loadNext,1200);};
function cmd(c){
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  fetch('/cam/cmd?id='+id+'&pin='+pin+'&c='+encodeURIComponent(c)).catch(()=>{});
}
function play(){
  const q=document.getElementById('song').value.trim(); if(!q)return;
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  fetch('/cam/cmd?id='+id+'&pin='+pin+'&c=PLAY_MUSIC&q='+encodeURIComponent(q)).catch(()=>{});
}
if(p.get('id')&&p.get('pin')) connectCam();
</script></body></html>"""

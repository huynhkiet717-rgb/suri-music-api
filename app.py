import asyncio
import secrets
import subprocess
import time
from collections import deque
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse

app = FastAPI(title="Suri Cloud API (Music + Remote Cam)")

# In-memory registry per robot: device_id -> state
REMOTE_DEVICES: dict[str, dict] = {}
VOICE_CLIPS: dict[str, tuple[bytes, float]] = {}


def convert_audio_to_mp3(raw_bytes: bytes) -> bytes:
    cmd = [
        "ffmpeg",
        "-nostdin",
        "-loglevel",
        "error",
        "-i",
        "pipe:0",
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
    res = subprocess.run(cmd, input=raw_bytes, capture_output=True, timeout=20)
    if res.returncode == 0 and res.stdout:
        return res.stdout
    return b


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
    if not dev["frame"] or (time.time() - dev["frame_ts"] > 180.0):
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


@app.post("/cam/talk")
async def cam_talk(request: Request, id: str = Query(..., min_length=2), pin: str = Query(..., min_length=1)):
    dev = REMOTE_DEVICES.get(id.strip())
    if not dev:
        raise HTTPException(status_code=404, detail="Robot chua online")
    if dev["pin"] != pin.strip():
        raise HTTPException(status_code=403, detail="Sai ma PIN")
    raw = await request.body()
    if not raw or len(raw) < 200:
        raise HTTPException(status_code=400, detail="Am thanh qua ngan")
    mp3 = await asyncio.to_thread(convert_audio_to_mp3, raw)
    if not mp3:
        raise HTTPException(status_code=500, detail="Loi xu ly am thanh")
    now = time.time()
    expired = [k for k, (_, ts) in VOICE_CLIPS.items() if now - ts > 120.0]
    for k in expired:
        VOICE_CLIPS.pop(k, None)
    cid = secrets.token_hex(6)
    VOICE_CLIPS[cid] = (mp3, now)
    base = str(request.base_url).rstrip("/")
    if ".onrender.com" in base and base.startswith("http://"):
        base = "https://" + base[7:]
    dev["last_viewer_ts"] = now
    dev["cmds"].append(f"PLAY_VOICE&q={base}/cam/voice/{cid}")
    return PlainTextResponse("OK")


@app.get("/cam/voice/{cid}")
async def cam_voice(cid: str):
    item = VOICE_CLIPS.get(cid)
    if not item:
        raise HTTPException(status_code=404, detail="Het han")
    return Response(content=item[0], media_type="audio/mpeg", headers={"Cache-Control": "no-store"})


@app.get("/watch", response_class=HTMLResponse)
async def watch_page():
    return """<!DOCTYPE html><html><head><meta charset='utf-8'>
<meta name='viewport' content='width=device-width,initial-scale=1,user-scalable=no'>
<title>Suri Remote Camera</title>
<style>
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
body{margin:0;background:#0f172a;color:#f8fafc;font-family:sans-serif;text-align:center;padding:10px}
h3{margin:4px 0 8px;color:#38bdf8}
.card{max-width:460px;margin:0 auto 10px;background:#1e293b;padding:12px;border-radius:12px;border:1px solid #334155}
img{width:100%;max-width:460px;min-height:220px;object-fit:contain;border-radius:12px;border:2px solid #334155;background:#000}
.pad{display:grid;grid-template-columns:repeat(3,88px);gap:8px;justify-content:center;margin:10px auto}
.row{display:flex;gap:6px;justify-content:center;flex-wrap:wrap;margin:8px auto;max-width:460px}
button{padding:12px 10px;font-size:14px;font-weight:bold;border:none;border-radius:10px;background:#2563eb;color:#fff;cursor:pointer;touch-action:none;user-select:none;-webkit-user-select:none;-webkit-touch-callout:none}
button:active,button.held{background:#1d4ed8;transform:scale(0.96)}
.stop{background:#dc2626}.head{background:#0d9488}.ui{background:#7c3aed}.wake{background:#059669}
input{padding:9px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#fff;width:150px;font-size:14px}
#status{font-size:13px;color:#94a3b8;margin:6px 0}
#topbar{display:none;max-width:460px;margin:0 auto 8px;justify-content:space-between;align-items:center;font-size:13px;color:#4ade80;background:#1e293b;padding:6px 10px;border-radius:8px}
</style></head><body>
<h3>SURI XEM TU XA</h3>
<div id='topbar'><span id='topinfo'>Dang xem...</span><button class='head' style='padding:5px 10px;font-size:12px' onclick='showLogin()'>Doi may</button></div>
<div class='card' id='logincard'>
  <div class='row' style='margin:0'>
    <input id='rid' placeholder='Ma Robot (vd: suri-4780b8)'/>
    <input id='rpin' type='password' placeholder='Ma PIN'/>
    <button class='head' onclick='connectCam()'>Ket Noi</button>
  </div>
  <div id='status'>Nhap Ma Robot va PIN de xem camera</div>
</div>
<div id='panel' style='display:none'>
  <img id='cam' alt='Dang ket noi camera Suri...'/>
  <div class='pad'>
    <button class='head' onpointerdown="hold('STRAFE_LEFT',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Ngang T</button>
    <button onpointerdown="hold('FORWARD',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Tien</button>
    <button class='head' onpointerdown="hold('STRAFE_RIGHT',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Ngang P</button>
    <button onpointerdown="hold('LEFT',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Trai</button>
    <button class='stop' onclick="relAll()">DUNG</button>
    <button onpointerdown="hold('RIGHT',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Phai</button>
    <div></div><button onpointerdown="hold('BACKWARD',this)" onpointerup="rel(this)" onpointercancel="rel(this)" onpointerleave="rel(this)">Lui</button><div></div>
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
    <button id='talkbtn' class='wake' style='width:100%;max-width:300px;padding:14px 12px;font-size:15px' onpointerdown='startTalk(this)' onpointerup='stopTalk(this)' onpointercancel='stopTalk(this)'>Giu de noi (Bo dam)</button>
  </div>
  <div id='talkst' style='font-size:12px;color:#94a3b8;margin-bottom:6px'></div>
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
document.querySelectorAll('button').forEach(b=>b.addEventListener('contextmenu',e=>e.preventDefault()));
let active=false, timer=null, heldCmd='';
function showLogin(){document.getElementById('logincard').style.display='block';document.getElementById('topbar').style.display='none';}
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
cam.onload=()=>{
  document.getElementById('logincard').style.display='none';
  document.getElementById('topbar').style.display='flex';
  document.getElementById('topinfo').textContent='Dang xem: '+ridEl.value.trim();
  clearTimeout(timer); timer=setTimeout(loadNext,200);
};
cam.onerror=()=>{stEl.textContent='Dang cho Suri gui hinh (hoac sai PIN)...'; clearTimeout(timer); timer=setTimeout(loadNext,1200);};
function cmd(c){
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  fetch('/cam/cmd?id='+id+'&pin='+pin+'&c='+encodeURIComponent(c)).catch(()=>{});
}
function hold(c,el){if(heldCmd===c)return;heldCmd=c;if(el)el.classList.add('held');cmd(c);}
function rel(el){if(el)el.classList.remove('held');if(heldCmd){heldCmd='';cmd('STOP');}}
function relAll(){heldCmd='';document.querySelectorAll('.held').forEach(e=>e.classList.remove('held'));cmd('STOP');}
function play(){
  const q=document.getElementById('song').value.trim(); if(!q)return;
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  fetch('/cam/cmd?id='+id+'&pin='+pin+'&c=PLAY_MUSIC&q='+encodeURIComponent(q)).catch(()=>{});
}
let micStream=null, rec=null, recChunks=[], recStart=0, talking=false;
async function startTalk(el){
  if(talking)return; talking=true;
  const st=document.getElementById('talkst');
  try{
    if(!micStream) micStream=await navigator.mediaDevices.getUserMedia({audio:true});
    if(!talking)return;
    const mime=['audio/mp4','audio/webm;codecs=opus','audio/webm','audio/ogg'].find(t=>window.MediaRecorder&&MediaRecorder.isTypeSupported(t))||'';
    rec=mime?new MediaRecorder(micStream,{mimeType:mime}):new MediaRecorder(micStream);
    recChunks=[]; recStart=Date.now();
    rec.ondataavailable=e=>{if(e.data&&e.data.size>0)recChunks.push(e.data);};
    rec.onstop=async()=>{
      const dur=Date.now()-recStart;
      if(dur<250||recChunks.length===0){st.textContent='Giu lau hon 1 chut de noi nha!';return;}
      const blob=new Blob(recChunks,{type:rec.mimeType||'audio/webm'});
      st.textContent='Dang gui giong noi toi Suri...';
      const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
      try{
        const r=await fetch('/cam/talk?id='+id+'&pin='+pin,{method:'POST',body:blob});
        st.textContent=r.ok?'Da gui! Suri dang phat ra loa.':'Loi gui giong noi ('+r.status+')';
      }catch(e){st.textContent='Mat ket noi khi gui giong noi';}
    };
    rec.start();
    el.textContent='Dang ghi am... (Tha ra de gui)';
    el.style.background='#dc2626';
    st.textContent='Dang thu am giong cua ban...';
  }catch(e){
    talking=false;
    st.textContent='Khong mo duoc Micro (hay cap quyen Mic cho trinh duyet)';
  }
}
function stopTalk(el){
  if(!talking)return; talking=false;
  el.textContent='Giu de noi (Bo dam)';
  el.style.background='#059669';
  if(rec&&rec.state==='recording') rec.stop();
}
if(p.get('id')&&p.get('pin')) connectCam();
</script></body></html>"""

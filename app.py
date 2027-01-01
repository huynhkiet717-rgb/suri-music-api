import asyncio
import html as html_lib
import json
import os
import shutil
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from urllib.parse import quote

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, Response, StreamingResponse

app = FastAPI(title="Suri Music & Remote Cam API")

REMOTE_DEVICES: Dict[str, dict] = {}
VOICE_CLIPS: Dict[str, dict] = {}

BINDINGS_FILE = "zalo_bindings.json"
ZALO_BINDINGS: Dict[str, str] = {}

DEVICE_TTL_SEC = 24 * 3600.0  # Don thiet bi offline qua 24 gio
VOICE_TTL_SEC = 120.0


def load_local_bindings() -> None:
    global ZALO_BINDINGS
    if not os.path.exists(BINDINGS_FILE):
        return
    try:
        with open(BINDINGS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                ZALO_BINDINGS = {str(k).strip().lower(): str(v).strip() for k, v in data.items()}
    except Exception:
        pass


def save_local_bindings() -> None:
    try:
        with open(BINDINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(ZALO_BINDINGS, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


load_local_bindings()


def supabase_config() -> Optional[tuple]:
    url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    key = os.environ.get("SUPABASE_KEY", "").strip()
    if url and key:
        return url, key
    return None


def db_set_binding_sync(device_id: str, chat_id: str) -> str:
    dev = device_id.strip().lower()
    cid = chat_id.strip()
    ZALO_BINDINGS[dev] = cid
    save_local_bindings()

    sb = supabase_config()
    if sb:
        try:
            import requests

            sb_url, sb_key = sb
            headers = {
                "apikey": sb_key,
                "Authorization": f"Bearer {sb_key}",
                "Content-Type": "application/json",
                "Prefer": "resolution=merge-duplicates",
            }
            payload = {
                "device_id": dev,
                "chat_id": cid,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            r = requests.post(
                f"{sb_url}/rest/v1/zalo_bindings?on_conflict=device_id",
                headers=headers,
                json=payload,
                timeout=10,
            )
            if r.ok:
                return "supabase"
        except Exception:
            pass
    return "json"


def db_get_binding_sync(device_id: str) -> Optional[str]:
    dev = device_id.strip().lower()
    sb = supabase_config()
    if sb:
        try:
            import requests

            sb_url, sb_key = sb
            headers = {"apikey": sb_key, "Authorization": f"Bearer {sb_key}"}
            r = requests.get(
                f"{sb_url}/rest/v1/zalo_bindings?device_id=eq.{quote(dev, safe='')}&select=chat_id",
                headers=headers,
                timeout=10,
            )
            if r.ok:
                rows = r.json()
                if rows and isinstance(rows, list) and rows[0].get("chat_id"):
                    cid = str(rows[0]["chat_id"]).strip()
                    ZALO_BINDINGS[dev] = cid
                    return cid
        except Exception:
            pass
    return ZALO_BINDINGS.get(dev)


def db_delete_binding_sync(device_id: str, chat_id: str) -> bool:
    dev = device_id.strip().lower()
    cid = chat_id.strip()
    existing = db_get_binding_sync(dev)
    if existing != cid:
        return False

    ZALO_BINDINGS.pop(dev, None)
    save_local_bindings()

    sb = supabase_config()
    if sb:
        try:
            import requests

            sb_url, sb_key = sb
            headers = {"apikey": sb_key, "Authorization": f"Bearer {sb_key}"}
            requests.delete(
                f"{sb_url}/rest/v1/zalo_bindings?device_id=eq.{quote(dev, safe='')}&chat_id=eq.{quote(cid, safe='')}",
                headers=headers,
                timeout=10,
            )
        except Exception:
            pass
    return True


def cleanup_stale_data() -> None:
    now = time.time()
    for dev_id in list(REMOTE_DEVICES.keys()):
        if now - REMOTE_DEVICES[dev_id].get("last_robot_ts", 0.0) > DEVICE_TTL_SEC:
            REMOTE_DEVICES.pop(dev_id, None)
    for cid in list(VOICE_CLIPS.keys()):
        if now - VOICE_CLIPS[cid].get("ts", 0.0) > VOICE_TTL_SEC:
            VOICE_CLIPS.pop(cid, None)


def get_device(dev_id: str, pin: str) -> dict:
    now = time.time()
    dev = REMOTE_DEVICES.get(dev_id)
    if not dev:
        dev = {
            "pin": pin,
            "frame": None,
            "frame_ts": 0.0,
            "last_viewer_ts": 0.0,
            "last_robot_ts": now,
            "cmds": [],
        }
        REMOTE_DEVICES[dev_id] = dev
    else:
        dev["pin"] = pin
        dev["last_robot_ts"] = now
    return dev


def pop_cmds_response(dev: dict, default_resp: str) -> str:
    cmds: List[str] = dev.get("cmds", [])
    if not cmds:
        return default_resp
    out = "CMD:" + "|".join(cmds)
    dev["cmds"] = []
    return out


def convert_audio_to_mp3(raw_bytes: bytes) -> bytes:
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg not found")
    proc = subprocess.run(
        [
            "ffmpeg",
            "-y",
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
        ],
        input=raw_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=25,
    )
    if proc.returncode != 0 or not proc.stdout:
        err = proc.stderr.decode("utf-8", errors="ignore")[-300:]
        raise RuntimeError(f"ffmpeg failed: {err}")
    return proc.stdout


def resolve_audio_stream_url(query: str) -> str:
    q = query.strip()
    is_url = q.startswith("http://") or q.startswith("https://")
    is_search_prefix = q.startswith("scsearch1:") or q.startswith("ytsearch1:")
    if is_url or is_search_prefix:
        targets = [q]
    else:
        targets = [f"scsearch1:{q}", f"ytsearch1:{q}"]

    last_err = "No stream URL found"
    for target in targets:
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "--no-check-certificates",
            "-f",
            "bestaudio/best",
            "-g",
            target,
        ]
        try:
            proc = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=15,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout.strip().splitlines()[0].strip()
            last_err = proc.stderr.strip() or f"{target} returned empty output"
        except subprocess.TimeoutExpired:
            last_err = f"{target} timed out after 15s"
        except Exception as e:
            last_err = f"{target} error: {e}"
    raise RuntimeError(last_err)


def send_zalo_photo_sync(token: str, chat_id: str, img_bytes: bytes, caption: str) -> dict:
    import requests

    url = f"https://bot-api.zaloplatforms.com/bot{token}/sendPhoto"
    files = {"photo": ("suri.jpg", img_bytes, "image/jpeg")}
    data = {"chat_id": chat_id, "caption": caption}
    r = requests.post(url, data=data, files=files, timeout=20)
    return {"ok": r.ok, "status": r.status_code, "zalo": r.text}


def send_zalo_text_sync(token: str, chat_id: str, text: str) -> dict:
    import requests

    url = f"https://bot-api.zaloplatforms.com/bot{token}/sendMessage"
    r = requests.post(url, json={"chat_id": chat_id, "text": text}, timeout=15)
    return {"ok": r.ok, "status": r.status_code, "zalo": r.text}


@app.get("/")
async def root():
    cleanup_stale_data()
    return {
        "status": "ok",
        "service": "suri-music-api",
        "devices": len(REMOTE_DEVICES),
        "zalo_bindings": len(ZALO_BINDINGS),
        "storage": "supabase" if supabase_config() else "json",
    }


@app.get("/play")
async def play_music(q: str = Query(..., min_length=1)):
    q_clean = q.strip()
    is_url = q_clean.startswith("http://") or q_clean.startswith("https://")
    try:
        stream_url = await asyncio.to_thread(resolve_audio_stream_url, q_clean)
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"Khong tim thay bai hat: {e}")

    ffmpeg_cmd = [
        "ffmpeg",
        "-user_agent",
        "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "5",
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

    first_chunk = await proc.stdout.read(4096)
    if not first_chunk and not is_url:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass
        try:
            yt_url = await asyncio.to_thread(resolve_audio_stream_url, f"ytsearch1:{q_clean}")
            ffmpeg_cmd[ffmpeg_cmd.index("-i") + 1] = yt_url
            proc = await asyncio.create_subprocess_exec(
                *ffmpeg_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            first_chunk = await proc.stdout.read(4096)
        except Exception:
            first_chunk = b""

    if not first_chunk:
        if proc.returncode is None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
        raise HTTPException(status_code=502, detail="Khong doc duoc luong nhac")

    async def iter_mp3():
        try:
            yield first_chunk
            while True:
                chunk = await proc.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            if proc.returncode is None:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass

    return StreamingResponse(iter_mp3(), media_type="audio/mpeg")


@app.post("/zalo-webhook")
async def zalo_webhook(request: Request):
    secret_env = os.environ.get("ZALO_WEBHOOK_SECRET", "").strip()
    if secret_env:
        header_secret = request.headers.get("X-Bot-Api-Secret-Token", "").strip()
        if header_secret != secret_env:
            raise HTTPException(status_code=403, detail="Sai secret token")

    try:
        payload = await request.json()
    except Exception:
        return {"ok": True}

    msg = payload.get("message") or (payload.get("result") or {}).get("message") or {}
    text = str(msg.get("text") or "").strip()
    chat_obj = msg.get("chat") or {}
    from_obj = msg.get("from") or {}
    chat_id = str(chat_obj.get("id") or from_obj.get("id") or "").strip()

    if not chat_id or not text:
        return {"ok": True}

    token = os.environ.get("ZALO_BOT_TOKEN", "").strip()
    parts = text.split()
    cmd = parts[0].upper()

    if cmd in ("KETNOI", "CONNECT", "LIENKET") and len(parts) >= 2:
        dev_id = parts[1].strip().lower()
        storage = await asyncio.to_thread(db_set_binding_sync, dev_id, chat_id)
        reply = f"Da ket noi thanh cong robot {dev_id} voi Zalo nay! (luu: {storage})"
    elif cmd == "HUY" and len(parts) >= 2:
        dev_id = parts[1].strip().lower()
        removed = await asyncio.to_thread(db_delete_binding_sync, dev_id, chat_id)
        reply = (
            f"Da huy ket noi robot {dev_id}."
            if removed
            else f"Khong tim thay lien ket giua {dev_id} va Zalo nay."
        )
    elif cmd == "ID":
        reply = f"Chat ID cua ban la: {chat_id}"
    else:
        reply = (
            "Cu phap ket noi robot Suri:\n"
            "- Nhan: KETNOI suri-4780b8\n"
            "- Huy: HUY suri-4780b8\n"
            "- Xem ID: ID"
        )

    if token:
        try:
            await asyncio.to_thread(send_zalo_text_sync, token, chat_id, reply)
        except Exception:
            pass
    return {"ok": True}


@app.post("/alert-photo")
async def alert_photo(request: Request, id: str = Query("", max_length=64)):
    token = os.environ.get("ZALO_BOT_TOKEN", "").strip()
    if not token:
        return {"ok": False, "error": "Chua cau hinh ZALO_BOT_TOKEN"}

    dev_id = id.strip().lower()
    chat_id = ""
    target_source = "default"
    if dev_id:
        found = await asyncio.to_thread(db_get_binding_sync, dev_id)
        if found:
            chat_id = found
            target_source = "binding"
    if not chat_id:
        chat_id = os.environ.get("ZALO_CHAT_ID", "").strip()

    if not chat_id:
        return {"ok": False, "error": "Chua co chat_id cho robot nay"}

    img_bytes = await request.body()
    if not img_bytes:
        return {"ok": False, "error": "Khong co du lieu anh"}

    vn_time = datetime.now(timezone(timedelta(hours=7))).strftime("%H:%M:%S %d/%m/%Y")
    caption = request.query_params.get("msg") or f"Suri phát hiện có người lúc {vn_time}"

    try:
        res = await asyncio.to_thread(send_zalo_photo_sync, token, chat_id, img_bytes, caption)
        res["device_id"] = dev_id or "default"
        res["target_source"] = target_source
        return res
    except Exception as e:
        return {"ok": False, "error": str(e)}


@app.get("/cam/poll")
async def cam_poll(id: str = Query(..., min_length=2), pin: str = Query(..., min_length=1)):
    cleanup_stale_data()
    dev = get_device(id.strip(), pin.strip())
    if dev["cmds"]:
        return PlainTextResponse(pop_cmds_response(dev, "IDLE"))
    if time.time() - dev["last_viewer_ts"] <= 15.0:
        return PlainTextResponse("WATCH")
    return PlainTextResponse("IDLE")


@app.post("/cam/push")
async def cam_push(request: Request, id: str = Query(..., min_length=2), pin: str = Query(..., min_length=1)):
    dev = get_device(id.strip(), pin.strip())
    body = await request.body()
    now = time.time()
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
    if not dev["frame"] or (time.time() - dev["frame_ts"] > 900.0):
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
    cmd_str = c.strip().replace("|", "")
    q_clean = q.strip().replace("|", " ")
    if q_clean:
        cmd_str = f"{cmd_str}&q={q_clean}"
    if len(dev["cmds"]) < 20:
        dev["cmds"].append(cmd_str)
    return {"status": "queued", "cmd": cmd_str}


@app.post("/cam/talk")
async def cam_talk(request: Request, id: str = Query(..., min_length=2), pin: str = Query(..., min_length=1)):
    dev = REMOTE_DEVICES.get(id.strip())
    if not dev:
        raise HTTPException(status_code=404, detail="Robot chua online")
    if dev["pin"] != pin.strip():
        raise HTTPException(status_code=403, detail="Sai ma PIN")
    dev["last_viewer_ts"] = time.time()
    raw = await request.body()
    if not raw or len(raw) < 200:
        raise HTTPException(status_code=400, detail="Audio qua ngan")
    if len(raw) > 2 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="Audio qua lon")
    try:
        mp3_bytes = await asyncio.to_thread(convert_audio_to_mp3, raw)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    cleanup_stale_data()
    cid = uuid.uuid4().hex[:12]
    VOICE_CLIPS[cid] = {"data": mp3_bytes, "ts": time.time()}
    base = str(request.base_url).rstrip("/")
    if base.startswith("http://") and "onrender.com" in base:
        base = "https://" + base[7:]
    voice_url = f"{base}/cam/voice/{cid}"
    if len(dev["cmds"]) < 20:
        dev["cmds"].append(f"PLAY_VOICE&q={voice_url}")
    return {"status": "queued", "bytes": len(mp3_bytes)}


@app.get("/cam/voice/{cid}")
async def cam_voice(cid: str):
    clip = VOICE_CLIPS.get(cid)
    if not clip:
        raise HTTPException(status_code=404, detail="Voice het han")
    return Response(content=clip["data"], media_type="audio/mpeg")


@app.get("/watch", response_class=HTMLResponse)
async def watch_page(id: str = "", pin: str = ""):
    safe_id = html_lib.escape(id.strip(), quote=True)
    safe_pin = html_lib.escape(pin.strip(), quote=True)
    html = """<!DOCTYPE html><html><head><meta charset='utf-8'>
<meta name='viewport' content='width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no'>
<title>Suri Remote Control</title>
<style>
*{box-sizing:border-box;-webkit-touch-callout:none;-webkit-user-select:none;user-select:none;}
input{-webkit-user-select:text;user-select:text;}
body{font-family:sans-serif;background:#0f172a;color:#f8fafc;margin:0;padding:12px;text-align:center;}
.card{max-width:440px;margin:10px auto;background:#1e293b;border-radius:14px;padding:12px;box-shadow:0 6px 20px rgba(0,0,0,.35);}
.row{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin:8px 0;}
input{padding:10px;border-radius:8px;border:1px solid #334155;background:#0f172a;color:#fff;font-size:15px;}
button{background:#334155;color:#fff;border:none;border-radius:10px;padding:12px 14px;font-size:15px;font-weight:700;cursor:pointer;touch-action:manipulation;}
button:active,button.held{background:#0284c7;}
.stop{background:#dc2626;} .go{background:#16a34a;} .talk{background:#7c3aed;width:100%;padding:14px;font-size:16px;}
.talk.held{background:#db2777;}
.zalo{background:#0068ff;}
img{width:100%;border-radius:10px;background:#000;min-height:220px;object-fit:contain;-webkit-touch-callout:none;}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;max-width:290px;margin:10px auto;}
.topbar{display:none;justify-content:space-between;align-items:center;font-size:13px;color:#94a3b8;margin-bottom:8px;}
#st,#talkst{font-size:13px;color:#38bdf8;margin:6px 0;min-height:18px;}
</style></head><body>
<div class='card' id='logincard'>
  <h3 style='margin:4px 0 10px'>Ket noi Suri tu xa</h3>
  <div class='row'>
    <input id='rid' placeholder='Ma Robot (vd: suri-4780b8)' value='__ID__' style='flex:1;min-width:150px'>
    <input id='rpin' placeholder='Ma PIN' type='password' value='__PIN__' style='width:110px'>
  </div>
  <button class='go' style='width:100%' onclick='connectCam()'>Ket noi ngay</button>
</div>

<div class='card' id='panel' style='display:none'>
  <div class='topbar' id='topbar'>
    <span id='topinfo'>Dang xem</span>
    <button style='padding:6px 10px;font-size:12px' onclick="document.getElementById('logincard').style.display='block'">Doi ID/PIN</button>
  </div>
  <img id='cam' alt='Camera Suri'>
  <div id='st'>Dang ket noi...</div>

  <div class='grid'>
    <button onpointerdown="hold('STRAFE_LEFT',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Ngang T</button>
    <button onpointerdown="hold('FORWARD',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Tien</button>
    <button onpointerdown="hold('STRAFE_RIGHT',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Ngang P</button>
    <button onpointerdown="hold('LEFT',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Quay T</button>
    <button class='stop' onclick='relAll()'>DUNG</button>
    <button onpointerdown="hold('RIGHT',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Quay P</button>
    <div></div>
    <button onpointerdown="hold('BACKWARD',this)" onpointerup='rel(this)' onpointercancel='rel(this)' onpointerleave='rel(this)'>Lui</button>
    <div></div>
  </div>

  <div class='row'>
    <button onclick="cmd('HEAD_UP')">Nhin Len</button>
    <button onclick="cmd('HEAD_DOWN')">Nhin Xuong</button>
    <button onclick="cmd('HEAD_LEFT')">Dau Trai</button>
    <button onclick="cmd('HEAD_CENTER')">Nhin Thang</button>
    <button onclick="cmd('HEAD_RIGHT')">Dau Phai</button>
    <button onclick="cmd('HEAD_NOD')">Gat Dau</button>
  </div>

  <div class='row'>
    <button class='zalo' onclick="cmd('SNAP_ZALO')">Chup gui Zalo</button>
    <button class='go' onclick="cmd('GUARD_ON')">Trong Nha</button>
    <button onclick="cmd('MODE_SHOP')">Coi Quan</button>
    <button class='stop' onclick="cmd('MODE_HOME')">O Nha</button>
  </div>

  <div class='row'>
    <button class='go' onclick="cmd('LIGHT_ON')">Bat Den</button>
    <button class='stop' onclick="cmd('LIGHT_OFF')">Tat Den</button>
    <button class='go' onclick="cmd('PUMP_ON')">Bat Bom</button>
    <button class='stop' onclick="cmd('PUMP_OFF')">Tat Bom</button>
  </div>

  <div class='row'>
    <button class='talk' onpointerdown='startTalk(this)' onpointerup='stopTalk(this)' onpointercancel='stopTalk(this)' onpointerleave='stopTalk(this)'>Giu de noi (Bo dam)</button>
  </div>
  <div id='talkst'></div>

  <div class='row'>
    <input id='song' placeholder='Ten bai hat...' style='flex:1;min-width:140px'>
    <button class='go' onclick='play()'>Nghe nhac</button>
    <button class='stop' onclick="cmd('STOP_MUSIC')">Dung nhac</button>
  </div>

  <div class='row'>
    <button onclick="cmd('VOL_DOWN')">Loa -</button>
    <button onclick="cmd('VOL_UP')">Loa +</button>
    <button onclick="cmd('WAKE_SURI')">Goi Suri</button>
    <button class='stop' onclick="if(confirm('Cho Suri ngu dong tu xa?'))cmd('SLEEP_NOW')">Ngu Dong</button>
  </div>
</div>

<script>
const ridEl=document.getElementById('rid'), rpinEl=document.getElementById('rpin');
const cam=document.getElementById('cam'), stEl=document.getElementById('st');
if(!ridEl.value && localStorage.getItem('suri_id')) ridEl.value=localStorage.getItem('suri_id');
if(!rpinEl.value && localStorage.getItem('suri_pin')) rpinEl.value=localStorage.getItem('suri_pin');
let active=false, timer=null, heldCmd='';
document.addEventListener('contextmenu',e=>e.preventDefault());
document.addEventListener('selectstart',e=>{if(e.target.tagName!=='INPUT')e.preventDefault();});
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
  stEl.textContent='Ket noi on dinh';
  clearTimeout(timer); timer=setTimeout(loadNext,70);
};
cam.onerror=async()=>{
  if(!active)return;
  const id=encodeURIComponent(ridEl.value.trim()), pin=encodeURIComponent(rpinEl.value.trim());
  let delay=1200;
  try{
    const r=await fetch('/cam/frame?id='+id+'&pin='+pin+'&check=1',{method:'GET'});
    if(r.status===403){
      stEl.textContent='Sai ma PIN! Vui long nhap lai.';
      document.getElementById('logincard').style.display='block';
      delay=3000;
    }else if(r.status===404){
      stEl.textContent='Robot chua online (kiem tra nguon/Wi-Fi).';
      delay=2000;
    }else{
      stEl.textContent='Dang cho Suri gui hinh...';
    }
  }catch(e){
    stEl.textContent='Mat ket noi toi server...';
  }
  clearTimeout(timer); timer=setTimeout(loadNext,delay);
};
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
  if(talking)return; talking=true; if(el)el.classList.add('held');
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
    st.textContent='Dang thu am... Tha tay ra de gui!';
  }catch(e){talking=false;if(el)el.classList.remove('held');st.textContent='Khong mo duoc Micro trinh duyet';}
}
function stopTalk(el){
  if(!talking)return; talking=false; if(el)el.classList.remove('held');
  if(rec&&rec.state!=='inactive') rec.stop();
}
if(ridEl.value && rpinEl.value) connectCam();
</script></body></html>"""
    html = html.replace("__ID__", safe_id).replace("__PIN__", safe_pin)
    return HTMLResponse(html)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5556"))
    uvicorn.run(app, host="0.0.0.0", port=port)

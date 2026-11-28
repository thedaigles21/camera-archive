#!/usr/bin/env python3
"""
nestrec - record Nest camera motion events straight to Google Drive.

How it works
  1. Listens to Nest motion/person events (Google Pub/Sub, via the Device Access API).
  2. When a camera sees motion, opens its live stream (through go2rtc) and records
     with ffmpeg until POST_MOTION seconds after the last motion.
  3. Uploads each clip + a thumbnail to Google Drive:
        <root folder>/<Camera>/<YYYY-MM-DD>/<HH-MM-SS>_<trigger>.mp4
  4. Deletes day folders older than RETENTION_DAYS.

Standard library only (plus the ffmpeg and go2rtc programs).

Usage
  python3 nestrec.py run              # run the service
  python3 nestrec.py list-devices     # show cameras on your account
  python3 nestrec.py test-drive       # check Drive upload works
  python3 nestrec.py cleanup          # run the 30-day cleanup once
"""

import base64
import datetime as dt
import json
import logging
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.environ.get("NESTREC_CONFIG", os.path.join(HERE, "config.json"))

log = logging.getLogger("nestrec")

SDM_API = "https://smartdevicemanagement.googleapis.com/v1"
PUBSUB_API = "https://pubsub.googleapis.com/v1"
DRIVE_API = "https://www.googleapis.com/drive/v3"
DRIVE_UPLOAD = "https://www.googleapis.com/upload/drive/v3"
TOKEN_URL = "https://oauth2.googleapis.com/token"

EVENT_TYPES = {
    "sdm.devices.events.CameraMotion.Motion": "motion",
    "sdm.devices.events.CameraPerson.Person": "person",
    "sdm.devices.events.CameraSound.Sound": "sound",
    "sdm.devices.events.DoorbellChime.Chime": "chime",
}


# --------------------------------------------------------------------------- config

DEFAULTS = {
    "drive_root_folder_name": "Nest Recordings",
    "post_motion_seconds": 180,      # keep recording this long after the last motion
    "max_clip_seconds": 285,         # Nest battery-cam streams end at 5 min; split before that
    "retention_days": 30,
    "record_on": ["motion", "person"],
    "max_event_age_seconds": 90,     # ignore stale events (e.g. after an outage)
    "work_dir": os.path.join(HERE, "work"),
    "go2rtc_path": "go2rtc",
    "ffmpeg_path": "ffmpeg",
    "go2rtc_rtsp_port": 8554,
    "manage_go2rtc": True,
    "timezone_offset_hours": None,   # None = use the server's local time for folder names
}


def load_config():
    with open(CONFIG_PATH) as f:
        cfg = json.load(f)
    for k, v in DEFAULTS.items():
        cfg.setdefault(k, v)
    cfg.setdefault("cameras", {})
    return cfg


def save_config(cfg):
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(cfg, f, indent=2)
    os.replace(tmp, CONFIG_PATH)
    os.chmod(CONFIG_PATH, 0o600)


def local_now(cfg):
    off = cfg.get("timezone_offset_hours")
    if off is None:
        return dt.datetime.now().astimezone()
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=float(off))))


def slug(name):
    s = re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_").lower()
    return s or "camera"


# --------------------------------------------------------------------------- HTTP / OAuth

class HttpError(Exception):
    def __init__(self, status, body):
        super().__init__(f"HTTP {status}: {body[:500]}")
        self.status = status
        self.body = body


def http(method, url, token=None, body=None, headers=None, timeout=60, raw=False):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode()
        else:
            data = body
    if token:
        hdrs["Authorization"] = "Bearer " + token
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            content = r.read()
            if raw:
                return r, content
            return json.loads(content) if content else {}
    except urllib.error.HTTPError as e:
        raise HttpError(e.code, e.read().decode(errors="replace"))


class OAuth:
    """Turns a long-lived refresh token into short-lived access tokens."""

    def __init__(self, client_id, client_secret, refresh_token, label):
        self.client_id = client_id
        self.client_secret = client_secret
        self.refresh_token = refresh_token
        self.label = label
        self._token = None
        self._expires = 0
        self._lock = threading.Lock()

    def token(self):
        with self._lock:
            if self._token and time.time() < self._expires - 120:
                return self._token
            form = urllib.parse.urlencode({
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "refresh_token": self.refresh_token,
                "grant_type": "refresh_token",
            })
            res = http("POST", TOKEN_URL, body=form,
                       headers={"Content-Type": "application/x-www-form-urlencoded"})
            self._token = res["access_token"]
            self._expires = time.time() + int(res.get("expires_in", 3600))
            log.debug("refreshed %s access token", self.label)
            return self._token


# --------------------------------------------------------------------------- Nest (SDM)

class Nest:
    def __init__(self, cfg, auth):
        self.cfg = cfg
        self.auth = auth
        self.enterprise = "enterprises/" + cfg["device_access_project_id"]

    def list_devices(self):
        res = http("GET", f"{SDM_API}/{self.enterprise}/devices", self.auth.token())
        out = []
        for d in res.get("devices", []):
            traits = d.get("traits", {})
            name = traits.get("sdm.devices.traits.Info", {}).get("customName") or ""
            if not name:
                rel = d.get("parentRelations") or [{}]
                name = rel[0].get("displayName", "")
            out.append({
                "id": d["name"].split("/")[-1],
                "name": name or d["name"].split("/")[-1][:8],
                "type": d.get("type", "").split(".")[-1],
                "protocols": traits.get("sdm.devices.traits.CameraLiveStream", {})
                                   .get("supportedProtocols", []),
            })
        return out


class EventListener(threading.Thread):
    """Long-polls the Pub/Sub pull subscription for Nest events."""

    def __init__(self, cfg, auth, on_event, stop):
        super().__init__(daemon=True, name="events")
        self.cfg = cfg
        self.auth = auth
        self.on_event = on_event
        self.stop = stop
        sub = cfg["pubsub_subscription"]
        if not sub.startswith("projects/"):
            sub = f"projects/{cfg['gcp_project_id']}/subscriptions/{sub}"
        self.sub = sub

    def run(self):
        backoff = 2
        while not self.stop.is_set():
            try:
                res = http("POST", f"{PUBSUB_API}/{self.sub}:pull", self.auth.token(),
                           {"maxMessages": 20}, timeout=90)
                msgs = res.get("receivedMessages", [])
                ack_ids = []
                for m in msgs:
                    ack_ids.append(m["ackId"])
                    try:
                        data = base64.b64decode(m["message"].get("data", "")).decode()
                        self.handle(json.loads(data))
                    except Exception:
                        log.exception("bad event message")
                if ack_ids:
                    http("POST", f"{PUBSUB_API}/{self.sub}:acknowledge", self.auth.token(),
                         {"ackIds": ack_ids})
                backoff = 2
            except (HttpError, urllib.error.URLError, TimeoutError, OSError) as e:
                if isinstance(e, TimeoutError) or "timed out" in str(e):
                    continue  # normal long-poll timeout
                log.warning("event pull failed: %s (retry in %ss)", e, backoff)
                self.stop.wait(backoff)
                backoff = min(backoff * 2, 120)

    def handle(self, ev):
        upd = ev.get("resourceUpdate", {})
        events = upd.get("events") or {}
        if not events:
            return
        device_id = upd.get("name", "").split("/")[-1]
        ts = ev.get("timestamp")
        try:
            when = dt.datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        except Exception:
            when = time.time()
        age = time.time() - when
        for etype, payload in events.items():
            kind = EVENT_TYPES.get(etype)
            if not kind:
                continue
            if age > self.cfg["max_event_age_seconds"]:
                log.info("skip stale %s event on %s (%.0fs old)", kind, device_id[:8], age)
                continue
            # Activity Zones (drawn in the Google Home app) arrive as an undocumented
            # "zones" list on newer cameras - look for it in the payload and the envelope.
            zones = find_zones(payload) or find_zones(ev)
            self.on_event(device_id, kind, zones)


def find_zones(obj, depth=0):
    """Return a list of zone names from an event payload, wherever Google put them."""
    if depth > 4 or not isinstance(obj, (dict, list)):
        return []
    if isinstance(obj, list):
        out = []
        for x in obj:
            out += find_zones(x, depth + 1)
        return out
    for k, v in obj.items():
        if k.lower() in ("zones", "zone", "activityzones") and v:
            vals = v if isinstance(v, list) else [v]
            names = []
            for z in vals:
                if isinstance(z, dict):
                    z = z.get("name") or z.get("displayName") or z.get("id") or ""
                if z:
                    names.append(str(z))
            return names
    out = []
    for v in obj.values():
        out += find_zones(v, depth + 1)
    return out


# --------------------------------------------------------------------------- go2rtc

class Go2rtc:
    """Runs go2rtc, which turns each Nest WebRTC stream into a local RTSP stream."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.proc = None
        self.path = os.path.join(cfg["work_dir"], "go2rtc.yaml")

    def stream_name(self, device_id):
        return slug(self.cfg["cameras"][device_id])

    def rtsp_url(self, device_id):
        return f"rtsp://127.0.0.1:{self.cfg['go2rtc_rtsp_port']}/{self.stream_name(device_id)}"

    def write_config(self):
        c = self.cfg
        lines = [
            "api:",
            '  listen: "127.0.0.1:1984"',
            "rtsp:",
            f'  listen: "127.0.0.1:{c["go2rtc_rtsp_port"]}"',
            "webrtc:",
            '  listen: ":8555"',
            "log:",
            "  level: warn",
            "streams:",
        ]
        for dev_id, name in c["cameras"].items():
            q = urllib.parse.urlencode({
                "client_id": c["oauth_client_id"],
                "client_secret": c["oauth_client_secret"],
                "refresh_token": c["nest_refresh_token"],
                "project_id": c["device_access_project_id"],
                "device_id": dev_id,
            })
            lines.append(f"  {self.stream_name(dev_id)}: 'nest:?{q}'")
        with open(self.path, "w") as f:
            f.write("\n".join(lines) + "\n")
        os.chmod(self.path, 0o600)

    def start(self):
        if not self.cfg["manage_go2rtc"]:
            return
        self.write_config()
        self.proc = subprocess.Popen([self.cfg["go2rtc_path"], "-config", self.path])
        log.info("go2rtc started (pid %s)", self.proc.pid)

    def ensure(self):
        if self.cfg["manage_go2rtc"] and self.proc and self.proc.poll() is not None:
            log.warning("go2rtc exited (%s), restarting", self.proc.returncode)
            self.start()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()


# --------------------------------------------------------------------------- recording

class CameraRecorder:
    """One per camera. Records while motion keeps happening, splits long events."""

    def __init__(self, cfg, device_id, go2rtc, upload_q):
        self.cfg = cfg
        self.device_id = device_id
        self.name = cfg["cameras"][device_id]
        self.go2rtc = go2rtc
        self.upload_q = upload_q
        self.lock = threading.Lock()
        self.proc = None
        self.clip = None          # dict describing the clip in progress
        self.end_at = 0.0         # keep recording until this time
        self.failures = 0
        self.retry_after = 0.0

    # called from the event thread
    def trigger(self, kind, zones=()):
        with self.lock:
            now = time.time()
            self.end_at = max(self.end_at, now + self.cfg["post_motion_seconds"])
            self._pending_zones = set(zones) | (self._pending_zones or set())
            if self.clip:
                self.clip["triggers"].add(kind)
                self.clip["zones"].update(zones)
                log.info("[%s] %s - extending to %s", self.name, kind,
                         time.strftime("%H:%M:%S", time.localtime(self.end_at)))
            else:
                log.info("[%s] %s - start recording", self.name, kind)
                self._start({kind})

    # called every second from the main loop
    def tick(self):
        with self.lock:
            now = time.time()
            if not self.clip:
                if self.end_at > now and now >= self.retry_after:
                    self._start(set(self._pending_triggers or {"motion"}))
                return
            running = self.proc.poll() is None
            too_long = now - self.clip["t0"] >= self.cfg["max_clip_seconds"]
            done = now >= self.end_at
            if running and not (too_long or done):
                return
            if running:
                self._stop_ffmpeg()
            else:
                log.warning("[%s] stream ended early (ffmpeg exit %s)", self.name,
                            self.proc.returncode)
            triggers = self.clip["triggers"]
            ok = self._finish()
            if self.end_at > time.time():
                # motion still active: continue in a new clip
                self._pending_triggers = triggers
                if ok:
                    self.failures = 0
                    self._start(triggers)
                else:
                    self.failures += 1
                    wait = min(5 * self.failures, 30)
                    if self.failures >= 6:
                        log.error("[%s] giving up on this event", self.name)
                        self.end_at = 0
                        self.failures = 0
                    else:
                        self.retry_after = time.time() + wait

    _pending_triggers = None
    _pending_zones = None

    def _start(self, triggers):
        t0 = time.time()
        start_local = local_now(self.cfg)
        fname = f"{start_local:%H-%M-%S}_{slug(self.name)}_{uuid.uuid4().hex[:6]}.mp4"
        path = os.path.join(self.cfg["work_dir"], "rec", fname)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        cmd = [
            self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
            "-rtsp_transport", "tcp", "-timeout", "15000000",
            "-i", self.go2rtc.rtsp_url(self.device_id),
            "-map", "0:v:0", "-map", "0:a:0?",
            "-c:v", "copy",                       # no re-encode: light on CPU
            "-c:a", "aac", "-b:a", "64k",         # Opus -> AAC so iPad/Safari can play it
            "-movflags", "+faststart",
            "-t", str(self.cfg["max_clip_seconds"] + 10),
            path,
        ]
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.clip = {"path": path, "t0": t0, "start": start_local, "triggers": set(triggers),
                     "zones": set(self._pending_zones or ())}
        self._pending_zones = None

    def _stop_ffmpeg(self):
        try:
            self.proc.stdin.write(b"q")
            self.proc.stdin.flush()
            self.proc.wait(15)
        except Exception:
            self.proc.kill()
            self.proc.wait()

    def _finish(self):
        clip, self.clip = self.clip, None
        err = b""
        try:
            err = self.proc.stderr.read() or b""
        except Exception:
            pass
        self.proc = None
        path = clip["path"]
        size = os.path.getsize(path) if os.path.exists(path) else 0
        if size < 50_000:
            log.warning("[%s] clip empty/too small (%d bytes) %s", self.name, size,
                        err.decode(errors="replace")[-300:])
            if os.path.exists(path):
                os.remove(path)
            return False
        end_local = local_now(self.cfg)
        thumb = path[:-4] + ".jpg"
        for seek in ("2", "0"):   # short clips may not reach 2s
            subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
                            "-ss", seek, "-i", path, "-frames:v", "1", "-vf", "scale=480:-2",
                            "-q:v", "5", thumb], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
            if os.path.exists(thumb) and os.path.getsize(thumb) > 0:
                break
        trig = "person" if "person" in clip["triggers"] else sorted(clip["triggers"])[0]
        job = {
            "video": path,
            "thumb": thumb if os.path.exists(thumb) else None,
            "camera": self.name,
            "device_id": self.device_id,
            "start": clip["start"].isoformat(timespec="seconds"),
            "end": end_local.isoformat(timespec="seconds"),
            "day": clip["start"].strftime("%Y-%m-%d"),
            "trigger": trig,
            "zones": ",".join(sorted(clip["zones"]))[:80],
            "name": f"{clip['start']:%H-%M-%S}_{trig}.mp4",
        }
        with open(path[:-4] + ".json", "w") as f:
            json.dump(job, f)
        self.upload_q.put(path[:-4] + ".json")
        log.info("[%s] saved clip %.0fs, %.1f MB", self.name,
                 time.time() - clip["t0"], size / 1e6)
        return True

    def shutdown(self):
        with self.lock:
            if self.clip:
                self._stop_ffmpeg()
                self._finish()


# --------------------------------------------------------------------------- Google Drive

class Drive:
    def __init__(self, cfg, auth):
        self.cfg = cfg
        self.auth = auth
        self.folder_cache = {}
        self.lock = threading.Lock()

    def _q(self, q, fields="files(id,name,appProperties,createdTime)"):
        files, page = [], None
        while True:
            params = {"q": q, "fields": "nextPageToken," + fields, "pageSize": 1000,
                      "spaces": "drive"}
            if page:
                params["pageToken"] = page
            res = http("GET", f"{DRIVE_API}/files?" + urllib.parse.urlencode(params),
                       self.auth.token())
            files += res.get("files", [])
            page = res.get("nextPageToken")
            if not page:
                return files

    def folder(self, name, parent=None, props=None):
        key = (name, parent)
        with self.lock:
            if key in self.folder_cache:
                return self.folder_cache[key]
            esc = name.replace("\\", "\\\\").replace("'", "\\'")
            q = (f"name = '{esc}' and mimeType = 'application/vnd.google-apps.folder' "
                 f"and trashed = false and '{parent or 'root'}' in parents")
            found = self._q(q)
            if found:
                fid = found[0]["id"]
            else:
                meta = {"name": name, "mimeType": "application/vnd.google-apps.folder",
                        "parents": [parent or "root"]}
                if props:
                    meta["appProperties"] = props
                fid = http("POST", f"{DRIVE_API}/files?fields=id", self.auth.token(), meta)["id"]
            self.folder_cache[key] = fid
            return fid

    def root(self):
        return self.folder(self.cfg["drive_root_folder_name"], None, {"nestrec": "root"})

    def upload(self, path, name, parent, mime, props):
        meta = {"name": name, "parents": [parent], "appProperties": props}
        size = os.path.getsize(path)
        r, _ = http("POST", f"{DRIVE_UPLOAD}/files?uploadType=resumable&fields=id",
                    self.auth.token(), meta, raw=True,
                    headers={"X-Upload-Content-Type": mime,
                             "X-Upload-Content-Length": str(size)})
        session = r.headers["Location"]
        with open(path, "rb") as f:
            res = http("PUT", session, self.auth.token(), f, timeout=600,
                       headers={"Content-Type": mime, "Content-Length": str(size)})
        return res["id"]

    def load_settings(self):
        """Viewer settings (friendly camera names) saved by the viewer in Drive."""
        found = self._q("appProperties has { key='nestrec' and value='settings' } and trashed = false",
                        "files(id)")
        if not found:
            return {}
        _, content = http("GET", f"{DRIVE_API}/files/{found[0]['id']}?alt=media",
                          self.auth.token(), raw=True)
        return json.loads(content or b"{}")

    def settings_file(self):
        found = self._q("appProperties has { key='nestrec' and value='settings' } and trashed = false",
                        "files(id)")
        return found[0]["id"] if found else None

    def read_json(self, file_id):
        _, content = http("GET", f"{DRIVE_API}/files/{file_id}?alt=media", self.auth.token(), raw=True)
        return json.loads(content or b"{}")

    def write_json(self, file_id, data):
        http("PATCH", f"{DRIVE_UPLOAD}/files/{file_id}?uploadType=media", self.auth.token(),
             json.dumps(data, indent=2).encode(), headers={"Content-Type": "application/json"})

    def set_props(self, file_id, props, description=None):
        body = {"appProperties": props}
        if description is not None:
            body["description"] = description
        http("PATCH", f"{DRIVE_API}/files/{file_id}?fields=id", self.auth.token(), body)

    def download(self, file_id, path):
        req = urllib.request.Request(f"{DRIVE_API}/files/{file_id}?alt=media",
                                     headers={"Authorization": "Bearer " + self.auth.token()})
        with urllib.request.urlopen(req, timeout=300) as r, open(path, "wb") as f:
            shutil.copyfileobj(r, f, 1 << 20)

    def delete_permission(self, file_id, perm_id):
        try:
            http("DELETE", f"{DRIVE_API}/files/{file_id}/permissions/{perm_id}", self.auth.token())
        except HttpError as e:
            if e.status != 404:
                raise

    def delete(self, file_id):
        try:
            http("DELETE", f"{DRIVE_API}/files/{file_id}", self.auth.token())
        except HttpError as e:
            if e.status != 404:
                raise


class Uploader(threading.Thread):
    def __init__(self, cfg, drive, q, stop):
        super().__init__(daemon=True, name="uploader")
        self.cfg, self.drive, self.q, self.stop = cfg, drive, q, stop

    def run(self):
        # pick up anything left over from a previous run
        rec = os.path.join(self.cfg["work_dir"], "rec")
        if os.path.isdir(rec):
            for f in sorted(os.listdir(rec)):
                if f.endswith(".json"):
                    self.q.put(os.path.join(rec, f))
        while not self.stop.is_set():
            try:
                job_path = self.q.get(timeout=1)
            except queue.Empty:
                continue
            delay = 5
            while not self.stop.is_set():
                try:
                    self.upload(job_path)
                    break
                except Exception as e:
                    log.warning("upload failed (%s), retry in %ss", e, delay)
                    self.stop.wait(delay)
                    delay = min(delay * 2, 600)

    def upload(self, job_path):
        if not os.path.exists(job_path):
            return
        with open(job_path) as f:
            job = json.load(f)
        root = self.drive.root()
        cam = self.drive.folder(job["camera"], root, {"nestrec": "camera"})
        day = self.drive.folder(job["day"], cam, {"nestrec": "day", "day": job["day"]})
        base = {"camera": job["camera"], "start": job["start"], "day": job["day"]}
        thumb_id = ""
        if job.get("thumb") and os.path.exists(job["thumb"]):
            thumb_id = self.drive.upload(job["thumb"], job["name"][:-4] + ".jpg", day,
                                         "image/jpeg", dict(base, nestrec="thumb"))
        props = dict(base, nestrec="clip", end=job["end"], trigger=job["trigger"],
                     thumb=thumb_id)
        if job.get("zones"):
            props["zones"] = job["zones"]
        self.drive.upload(job["video"], job["name"], day, "video/mp4", props)
        for p in (job["video"], job.get("thumb"), job_path):
            if p and os.path.exists(p):
                os.remove(p)
        log.info("uploaded %s/%s/%s", job["camera"], job["day"], job["name"])


class Notifier:
    """Phone alerts through ntfy (https://ntfy.sh). Text only - no images or video."""

    def __init__(self, cfg):
        self.topic = (cfg.get("ntfy_topic") or "").strip()
        self.server = (cfg.get("ntfy_server") or "https://ntfy.sh").rstrip("/")
        self.alert_on = set(cfg.get("alert_on") or ["person"])
        self.cooldown = int(cfg.get("alert_cooldown_seconds") or 300)
        self.viewer = (cfg.get("viewer_url") or "").strip()
        self.names = {}          # friendly names set in the viewer
        self.last = {}

    def event(self, camera, kind, zones=()):
        if not self.topic or kind not in self.alert_on:
            return
        now = time.time()
        if now - self.last.get(camera, 0) < self.cooldown:
            return
        self.last[camera] = now
        where = f" ({', '.join(zones)})" if zones else ""
        label = {"person": "Person", "motion": "Motion", "chime": "Doorbell"}.get(kind, kind)
        msg = f"{label} at {self.names.get(camera, camera)}{where} - {time.strftime('%-I:%M %p')}"
        threading.Thread(target=self._send, args=(camera, msg), daemon=True).start()

    def _send(self, camera, msg):
        headers = {"Title": "Camera alert", "Tags": "rotating_light", "Priority": "high"}
        if self.viewer:
            headers["Click"] = self.viewer + "?live=" + urllib.parse.quote(camera)
            headers["Actions"] = ("view, Watch live, " + headers["Click"] + "; "
                                  "view, Recordings, " + self.viewer)
        try:
            req = urllib.request.Request(f"{self.server}/{self.topic}", data=msg.encode(),
                                         headers=headers, method="POST")
            urllib.request.urlopen(req, timeout=15).read()
            log.info("alert sent: %s", msg)
        except Exception as e:
            log.warning("alert failed: %s", e)


def cleanup(cfg, drive):
    """Delete day folders (and anything inside) older than retention_days."""
    cutoff = (local_now(cfg).date() - dt.timedelta(days=cfg["retention_days"])).isoformat()
    removed = 0
    days = drive._q("appProperties has { key='nestrec' and value='day' } and trashed = false")
    for f in days:
        day = (f.get("appProperties") or {}).get("day") or f["name"]
        if day < cutoff:
            drive.delete(f["id"])      # deleting a folder removes its contents too
            removed += 1
    # safety net for stray files (e.g. moved out of their folder)
    stamp = (dt.datetime.now(dt.timezone.utc)
             - dt.timedelta(days=cfg["retention_days"] + 1)).strftime("%Y-%m-%dT%H:%M:%S")
    # Kept clips live in the "Kept" folder (the viewer moves them there), so deleting
    # day folders never touches them; the safety net below skips them too.
    for kind in ("clip", "thumb"):
        for f in drive._q(f"appProperties has {{ key='nestrec' and value='{kind}' }} "
                          f"and not appProperties has {{ key='keep' and value='1' }} "
                          f"and createdTime < '{stamp}' and trashed = false"):
            drive.delete(f["id"])
            removed += 1
    log.info("cleanup: removed %d item(s) older than %s", removed, cutoff)
    return removed


# --------------------------------------------------------------------------- main

def build(cfg):
    nest_auth = OAuth(cfg["oauth_client_id"], cfg["oauth_client_secret"],
                      cfg["nest_refresh_token"], "nest")
    drive_auth = OAuth(cfg["oauth_client_id"], cfg["oauth_client_secret"],
                       cfg["drive_refresh_token"], "drive")
    return nest_auth, Drive(cfg, drive_auth)


def run(cfg):
    if not cfg["cameras"]:
        sys.exit("No cameras in config.json - run get_tokens.py or list-devices first.")
    for tool in (cfg["ffmpeg_path"],) + ((cfg["go2rtc_path"],) if cfg["manage_go2rtc"] else ()):
        if not shutil.which(tool) and not os.path.exists(tool):
            sys.exit(f"Can't find {tool}")
    os.makedirs(os.path.join(cfg["work_dir"], "rec"), exist_ok=True)

    nest_auth, drive = build(cfg)
    nest = Nest(cfg, nest_auth)
    stop = threading.Event()

    # Google only starts sending events after an API call, so list devices on startup.
    try:
        for d in nest.list_devices():
            tag = "recording" if d["id"] in cfg["cameras"] else "ignored"
            log.info("device %s  %-20s %s (%s)", d["id"][:10], d["name"], d["type"], tag)
    except Exception as e:
        log.error("could not list devices: %s", e)

    go2rtc = Go2rtc(cfg)
    go2rtc.start()

    upload_q = queue.Queue()
    recorders = {dev: CameraRecorder(cfg, dev, go2rtc, upload_q) for dev in cfg["cameras"]}

    notifier = Notifier(cfg)
    zone_cfg = cfg.get("zones") or {}

    def on_event(device_id, kind, zones):
        rec = recorders.get(device_id)
        if not rec:
            return
        log.info("[%s] event %s zones=%s", rec.name, kind, zones or "-")
        wanted = zone_cfg.get(rec.name)
        if wanted:
            if not set(zones) & set(wanted):
                log.info("[%s] %s outside chosen zones %s - ignored", rec.name, kind, wanted)
                return
        if kind in cfg["record_on"]:
            rec.trigger(kind, zones)
        notifier.event(rec.name, kind, zones)

    EventListener(cfg, nest_auth, on_event, stop).start()
    Uploader(cfg, drive, upload_q, stop).start()
    threading.Thread(target=jobs_loop, args=(cfg, drive, stop), daemon=True, name="jobs").start()

    def handle_sig(*_):
        stop.set()
    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    log.info("nestrec running: %d camera(s), %ss after motion, keep %s days",
             len(recorders), cfg["post_motion_seconds"], cfg["retention_days"])
    last_cleanup = 0
    last_names = 0
    while not stop.is_set():
        go2rtc.ensure()
        for r in recorders.values():
            try:
                r.tick()
            except Exception:
                log.exception("recorder tick failed")
        if time.time() - last_cleanup > 3600:
            last_cleanup = time.time()
            threading.Thread(target=lambda: _safe(cleanup, cfg, drive), daemon=True).start()
        if time.time() - last_names > 300:       # pick up renamed cameras within 5 minutes
            last_names = time.time()
            threading.Thread(target=lambda: _safe(refresh_names, drive, notifier), daemon=True).start()
        stop.wait(1)

    log.info("stopping...")
    for r in recorders.values():
        r.shutdown()
    go2rtc.stop()
    # give the uploader a moment to push the last clips; leftovers upload next start
    deadline = time.time() + 20
    while not upload_q.empty() and time.time() < deadline:
        time.sleep(1)


FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"


def make_evidence_copy(cfg, drive, job):
    """Trim a clip, stamp camera name + real date/time on every frame, fingerprint it."""
    import hashlib
    work = os.path.join(cfg["work_dir"], "export")
    os.makedirs(work, exist_ok=True)
    src, out = os.path.join(work, "in.mp4"), os.path.join(work, "out.mp4")
    drive.download(job["clip"], src)
    start = dt.datetime.fromisoformat(job["start"].replace("Z", "+00:00"))
    t0, t1 = max(0, float(job.get("from", 0))), float(job.get("to", 0) or 0)
    epoch = int(start.timestamp() + t0)
    label = re.sub(r"[^\w .,()-]", " ", job.get("label") or "Camera").strip()[:40]
    text = label + "   %{pts\\:localtime\\:" + str(epoch) + "}"
    font = f"fontfile={FONT}:" if os.path.exists(FONT) else ""
    vf = (f"drawtext={font}text='{text}':x=12:y=h-th-12:fontsize=h/22:fontcolor=white:"
          f"box=1:boxcolor=black@0.55:boxborderw=6")
    cmd = ["nice", "-n", "10", cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
           "-ss", str(t0), "-i", src]
    if t1 > t0:
        cmd += ["-t", str(t1 - t0)]
    cmd += ["-vf", vf, "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-c:a", "aac", "-b:a", "64k", "-movflags", "+faststart", out]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0 or not os.path.exists(out):
        raise RuntimeError("ffmpeg failed: " + r.stderr[-300:])
    h = hashlib.sha256()
    with open(out, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    digest = h.hexdigest()
    local = start.astimezone(local_now(cfg).tzinfo) + dt.timedelta(seconds=t0)
    name = f"{label} {local:%Y-%m-%d %H-%M-%S} evidence.mp4"
    exports = drive.folder("Exports", drive.root(), {"nestrec": "exports"})
    fid = drive.upload(out, name, exports, "video/mp4",
                       {"nestrec": "export", "sha256": digest, "source": job["clip"]})
    drive.set_props(fid, {"nestrec": "export", "sha256": digest, "source": job["clip"]},
                    description=(f"Evidence copy of {label}, starting {local:%Y-%m-%d %H:%M:%S %Z}, "
                                 f"{t1 - t0 if t1 > t0 else 'full'} s. Date/time stamp burned in.\n"
                                 f"SHA-256 fingerprint: {digest}\n"
                                 f"Check it with: sha256sum \"{name}\""))
    for pth in (src, out):
        if os.path.exists(pth):
            os.remove(pth)
    log.info("evidence copy made: %s (sha256 %s...)", name, digest[:12])
    return fid


def process_jobs(cfg, drive):
    """Requests the viewer leaves in Drive (one small JSON file each)."""
    jobs = drive._q("appProperties has { key='nestrec' and value='job' } and "
                    "appProperties has { key='status' and value='pending' } and trashed = false",
                    "files(id,name)")
    for j in jobs:
        try:
            job = drive.read_json(j["id"])
            drive.set_props(j["id"], {"nestrec": "job", "status": "working"})
            if job.get("kind") == "export":
                make_evidence_copy(cfg, drive, job)
            drive.delete(j["id"])
        except Exception as e:
            log.exception("job %s failed", j["name"])
            drive.set_props(j["id"], {"nestrec": "job", "status": "error", "error": str(e)[:90]})


def enforce_expiry(drive):
    """Stop shared clip links and guest access when their time is up."""
    now = dt.datetime.now(dt.timezone.utc)
    for f in drive._q("appProperties has { key='shared' and value='1' } and trashed = false",
                      "files(id,appProperties)"):
        p = f.get("appProperties") or {}
        try:
            until = dt.datetime.fromisoformat(p.get("shareUntil", "").replace("Z", "+00:00"))
        except ValueError:
            continue
        if until <= now:
            if p.get("sharePerm"):
                drive.delete_permission(f["id"], p["sharePerm"])
            drive.set_props(f["id"], {"shared": "0"})
            log.info("shared link expired for %s", f["id"])
    sid = drive.settings_file()
    if not sid:
        return
    settings = drive.read_json(sid)
    guests, keep = settings.get("guests") or [], []
    for g in guests:
        try:
            until = dt.datetime.fromisoformat(g["until"].replace("Z", "+00:00"))
        except (KeyError, ValueError):
            keep.append(g)
            continue
        if until <= now:
            if g.get("permId"):
                drive.delete_permission(drive.root(), g["permId"])
            log.info("guest access ended for %s", g.get("email"))
        else:
            keep.append(g)
    if len(keep) != len(guests):
        settings["guests"] = keep
        drive.write_json(sid, settings)


def jobs_loop(cfg, drive, stop):
    last_expiry = 0
    while not stop.is_set():
        _safe(process_jobs, cfg, drive)
        if time.time() - last_expiry > 600:
            last_expiry = time.time()
            _safe(enforce_expiry, drive)
        stop.wait(30)


def refresh_names(drive, notifier):
    notifier.names = (drive.load_settings() or {}).get("names", {})


def _safe(fn, *a):
    try:
        fn(*a)
    except Exception:
        log.exception("%s failed", fn.__name__)


def main():
    logging.basicConfig(level=os.environ.get("NESTREC_LOG", "INFO"),
                        format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    cfg = load_config()
    if cmd == "run":
        run(cfg)
    elif cmd == "list-devices":
        nest_auth, _ = build(cfg)
        for d in Nest(cfg, nest_auth).list_devices():
            mark = "*" if d["id"] in cfg["cameras"] else " "
            print(f"{mark} {d['name']:<24} {d['type']:<10} {','.join(d['protocols']):<10} {d['id']}")
        print("\n* = in config.json (will be recorded)")
    elif cmd == "test-drive":
        _, drive = build(cfg)
        root = drive.root()
        print("Drive OK - recordings folder id:", root)
    elif cmd == "test-alert":
        n = Notifier(cfg)
        if not n.topic:
            sys.exit("Set ntfy_topic in config.json first.")
        n._send(next(iter(cfg["cameras"].values()), "Camera"),
                "Test alert from your camera recorder")
    elif cmd == "cleanup":
        _, drive = build(cfg)
        cleanup(cfg, drive)
    else:
        print(__doc__)


if __name__ == "__main__":
    main()

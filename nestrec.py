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

    def binary(self):
        """The go2rtc we run: an official release the updater has tested, else the one installed."""
        try:
            with open(os.path.join(self.cfg["work_dir"], "go2rtc_choice.json")) as f:
                p = json.load(f).get("path")
            if p and os.access(p, os.X_OK):
                return p
        except (OSError, ValueError):
            pass
        return self.cfg["go2rtc_path"]

    def start(self):
        if not self.cfg["manage_go2rtc"]:
            return
        self.write_config()
        self.proc = subprocess.Popen([self.binary(), "-config", self.path])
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

    def __init__(self, cfg, device_id, go2rtc, upload_q, places=None, alert=None):
        self.cfg = cfg
        self.places = places
        self.alert = alert or (lambda *a: None)
        self.held = []            # alerts waiting for the "where is this camera" check
        self.checking = False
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
        self.cont = None          # ContinuousRecorder while this camera records 24/7

    # called from the event thread
    def trigger(self, kind, zones=()):
        pl = self.places
        if pl and pl.enabled:
            if pl.is_off(self.name) and time.time() - pl.last_probe.get(self.name, 0) < 120:
                log.info("[%s] %s ignored - camera is taken down", self.name, kind)
                return
            pid, _ = pl.where(self.name)
            if pid and pl.paused(pid):
                log.info("[%s] %s ignored - %s is paused", self.name, kind, pl.place_name(pid))
                return
        with self.lock:
            if self.cont:                         # 24/7: cut the clip out of the footage
                self.alert(self.name, kind, zones)
                self.cont.event(kind, zones)
                return
            if self.checking or (pl and pl.enabled and not self.clip and
                                 time.time() - pl.last_probe.get(self.name, 0) > 600):
                self.held.append((kind, tuple(zones)))      # sent once we know where it is
            else:
                self.alert(self.name, kind, zones)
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
            if self.cont:
                self.cont.poll()
                return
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
            # stamp frames with arrival time: the camera's own clock jumps when
            # the Nest stream is renewed every ~5 min, which broke playback
            "-use_wallclock_as_timestamps", "1",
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
                     "zones": set(self._pending_zones or ()), "discard": False}
        self._pending_zones = None
        if self.places and self.places.enabled and not self.checking and (
                self.held or time.time() - self.places.last_probe.get(self.name, 0) > 600):
            self.checking = True
            threading.Thread(target=self._check_place, args=(self.clip,), daemon=True).start()
        elif self.held:
            self._flush_alerts()

    def _check_place(self, clip):
        """A few seconds in, grab a frame from the stream and work out where we are."""
        verdict = "ok"
        try:
            time.sleep(5)
            frame = os.path.join(self.cfg["work_dir"], "places", f"probe_{slug(self.name)}.jpg")
            if grab_frame(self.cfg, self.go2rtc.rtsp_url(self.device_id), frame):
                verdict = self.places.check(self.name, frame, "start")
            else:
                log.warning("[%s] couldn't grab a frame to check the place", self.name)
        except Exception:
            log.exception("[%s] place check failed", self.name)
        with self.lock:
            self.checking = False
            if verdict == "off":
                clip["discard"] = True
                self.end_at = 0                       # stop now; nothing is kept
                self.held = []
                return
            self._flush_alerts()

    def _flush_alerts(self):
        held, self.held = self.held, []
        for kind, zones in held:
            self.alert(self.name, kind, zones)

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
        if clip.get("discard"):
            if os.path.exists(path):
                os.remove(path)
            log.info("[%s] clip dropped - camera taken down", self.name)
            return True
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
            "place": (self.places.where(self.name)[0] if self.places and self.places.enabled else "") or "",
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
            if self.cont:
                self.cont.stop()
            if self.clip:
                self._stop_ffmpeg()
                self._finish()


# --------------------------------------------------------------------------- 24/7 recording
#
# Plugged-in cameras can stream nonstop (tested: Google renews the stream every ~5 min
# with a ~1 s blip). For a camera at a place marked "has power" in the app:
#   * ffmpeg writes the stream into 1-minute pieces on the recorder's disk
#   * every 10 minutes the pieces are joined and uploaded ("24/7" footage, kept 7 days)
#   * motion events cut a clip out of the pieces, starting 1 minute BEFORE the motion
#     (kept 30 days like any clip)
#   * one picture a minute is saved for the daily time-lapse
#   * every ~20 s a picture is checked for people/cars/animals, so even a camera whose
#     Google motion events never arrive still gets clips

SEG_FMT = "%Y%m%d-%H%M%S"


class ContinuousRecorder:
    CHUNK = 600

    def __init__(self, cfg, rec, upload_q, places, detector):
        self.cfg, self.rec, self.upload_q, self.places, self.det = cfg, rec, upload_q, places, detector
        self.name = rec.name
        self.dir = os.path.join(cfg["work_dir"], "cont", slug(self.name))
        os.makedirs(self.dir, exist_ok=True)
        self.tl_dir = os.path.join(cfg["work_dir"], "timelapse", slug(self.name))
        self.proc = None
        self.failures = 0
        self.retry_after = 0.0
        self.windows = []            # motion windows: {"a","b","kinds","zones","seen"}
        self.done_chunks = set()
        self.last_probe = 0.0
        self.last_tl = 0.0
        self.last_seg_checked = ""
        self.prev_dets = []
        self.lead = int(cfg.get("lead_in_seconds", 60))
        self.started = 0.0

    # ---------------------------------------------------------------- stream
    @property
    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self):
        if self.running or time.time() < self.retry_after:
            return
        cmd = [self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
               "-rtsp_transport", "tcp", "-timeout", "15000000",
               "-use_wallclock_as_timestamps", "1",   # see Recorder: survive stream renewals
               "-i", self.rec.go2rtc.rtsp_url(self.rec.device_id),
               "-map", "0:v:0", "-map", "0:a:0?", "-c:v", "copy", "-c:a", "aac", "-b:a", "48k",
               "-f", "segment", "-segment_time", "60", "-segment_atclocktime", "1",
               "-reset_timestamps", "1", "-strftime", "1", "-segment_format", "mp4",
               os.path.join(self.dir, SEG_FMT + ".mp4")]
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE)
        self.started = time.time()
        log.info("[%s] 24/7 recording on", self.name)

    def stop(self, flush=True):
        if self.proc:
            try:
                self.proc.stdin.write(b"q"); self.proc.stdin.flush(); self.proc.wait(15)
            except Exception:
                self.proc.kill(); self.proc.wait()
            self.proc = None
            log.info("[%s] 24/7 recording off", self.name)
        if flush:
            now = time.time()
            for w in self.windows:
                w["b"] = min(w["b"], now)
            self.poll(final=True)

    # ---------------------------------------------------------------- pieces on disk
    def segments(self):
        """[(start_epoch, path)] of finished 1-minute pieces, oldest first."""
        out = []
        for f in sorted(os.listdir(self.dir)):
            if not f.endswith(".mp4"):
                continue
            try:
                t = time.mktime(time.strptime(f[:-4], SEG_FMT))
            except ValueError:
                continue
            out.append((t, os.path.join(self.dir, f)))
        if self.running and out:
            out = out[:-1]                 # newest is still being written
        return out

    def event(self, kind, zones=(), seen=False):
        now = time.time()
        post = self.cfg["post_motion_seconds"]
        for w in self.windows:
            if now - self.lead <= w["b"]:          # overlaps / continues an open window
                w["b"] = max(w["b"], now + post)
                w["kinds"].add(kind); w["zones"].update(zones); w["seen"] &= seen
                return
        self.windows.append({"a": now - self.lead, "first": now, "b": now + post, "kinds": {kind},
                             "zones": set(zones), "seen": seen})
        log.info("[%s] %s - clip from %ds before (24/7)", self.name, kind, self.lead)

    # ---------------------------------------------------------------- the 1-second loop
    def poll(self, final=False):
        now = time.time()
        if not final and not self.running:
            if self.proc is not None:
                err = (self.proc.stderr.read() or b"")[-300:].decode(errors="replace") if self.proc.stderr else ""
                self.failures += 1
                self.retry_after = now + min(5 * self.failures, 60)
                log.warning("[%s] 24/7 stream stopped (%s) - reconnecting", self.name, err.strip())
                self.proc = None
            self.start()
        elif self.running and now - self.started > 120:
            self.failures = 0
        segs = self.segments()
        if not segs:
            return
        last_end = segs[-1][0] + 60 if self.running else now + 1
        # 1. motion clips, cut once the footage they need exists (max 10 min each)
        for w in list(self.windows):
            if w["b"] - w["a"] > 600:
                part = dict(w, b=w["a"] + 600, kinds=set(w["kinds"]), zones=set(w["zones"]))
                w["a"] += 600
                self._cut(part, segs)
            elif w["b"] <= last_end or final:
                self.windows.remove(w)
                self._cut(w, segs)
        # 2. 10-minute footage files
        need_from = min([w["a"] for w in self.windows] + [now])
        groups = {}
        for t, p in segs:
            groups.setdefault(int(t // self.CHUNK * self.CHUNK), []).append((t, p))
        for b, items in sorted(groups.items()):
            if b in self.done_chunks:
                continue
            if b + self.CHUNK + 5 > last_end and not final:
                continue                           # chunk not complete yet
            self._chunk(b, items)
            self.done_chunks.add(b)
        # 3. tidy pieces that are uploaded and no longer needed for a clip
        for t, p in segs:
            chunk = int(t // self.CHUNK * self.CHUNK)
            if chunk in self.done_chunks and t + 60 < need_from - 5 and now - t > 15 * 60:
                os.remove(p)
        # 4. pictures: time-lapse, where-am-I, people/cars/animals
        newest = segs[-1]
        if newest[1] != self.last_seg_checked:
            self.last_seg_checked = newest[1]
            threading.Thread(target=_safe, args=(self._look, newest), daemon=True).start()

    # ---------------------------------------------------------------- outputs
    def _concat(self, items, out, ss=None, dur=None):
        lst = out + ".txt"
        with open(lst, "w") as f:
            for _, p in items:
                f.write(f"file '{p}'\n")
        cmd = [self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
               "-f", "concat", "-safe", "0"]
        if ss is not None:
            cmd += ["-ss", f"{max(0, ss):.2f}"]
        cmd += ["-i", lst]
        if dur is not None:
            cmd += ["-t", f"{dur:.2f}"]
        cmd += ["-c", "copy", "-movflags", "+faststart", out]
        r = subprocess.run(cmd, capture_output=True)
        os.remove(lst)
        return r.returncode == 0 and os.path.exists(out) and os.path.getsize(out) > 50_000

    def _chunk(self, b, items):
        start = dt.datetime.fromtimestamp(items[0][0]).astimezone()
        end = dt.datetime.fromtimestamp(items[-1][0] + 60).astimezone()
        out = os.path.join(self.cfg["work_dir"], "rec", f"{start:%H-%M-%S}_{slug(self.name)}_247.mp4")
        if not self._concat(items, out):
            log.warning("[%s] couldn't join 24/7 pieces for %s", self.name, start)
            return
        pid = self.places.where(self.name)[0] if self.places else ""
        thumb = out[:-4] + ".jpg"                 # one picture per 10 minutes for the timeline
        subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-ss", "2",
                        "-i", out, "-frames:v", "1", "-vf", "scale=320:-2", "-q:v", "6", thumb], capture_output=True)
        job = {"kind": "segment", "video": out, "thumb": thumb if os.path.exists(thumb) else None, "camera": self.name, "start": start.isoformat(timespec="seconds"),
               "end": end.isoformat(timespec="seconds"), "day": start.strftime("%Y-%m-%d"),
               "place": pid or "", "name": f"{start:%H-%M}_24-7.mp4"}
        with open(out[:-4] + ".json", "w") as f:
            json.dump(job, f)
        self.upload_q.put(out[:-4] + ".json")

    def _cut(self, w, segs):
        items = [(t, p) for t, p in segs if t + 60 > w["a"] and t < w["b"]]
        if not items:
            log.warning("[%s] no 24/7 footage for a %s event", self.name, "/".join(w["kinds"]))
            return
        a = max(w["a"], items[0][0])
        start = dt.datetime.fromtimestamp(a).astimezone()
        b = min(w["b"], items[-1][0] + 60)
        out = os.path.join(self.cfg["work_dir"], "rec", f"{start:%H-%M-%S}_{slug(self.name)}_{uuid.uuid4().hex[:6]}.mp4")
        if not self._concat(items, out, ss=a - items[0][0], dur=b - a):
            log.warning("[%s] couldn't cut event clip", self.name)
            return
        thumb = out[:-4] + ".jpg"
        at = max(0.0, min(self.lead, b - a - 1) + 1)
        for seek in (f"{at:.1f}", "0"):
            subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-ss", seek,
                            "-i", out, "-frames:v", "1", "-vf", "scale=480:-2", "-q:v", "5", thumb],
                           capture_output=True)
            if os.path.exists(thumb) and os.path.getsize(thumb) > 0:
                break
        kinds = w["kinds"]
        trig = "person" if "person" in kinds else "motion"
        tags = sorted(k for k in kinds if k not in ("person", "motion"))
        job = {"video": out, "thumb": thumb if os.path.exists(thumb) else None, "camera": self.name,
               "device_id": self.rec.device_id, "start": start.isoformat(timespec="seconds"),
               "end": dt.datetime.fromtimestamp(b).astimezone().isoformat(timespec="seconds"),
               "day": start.strftime("%Y-%m-%d"), "trigger": trig,
               "zones": ",".join(sorted(w["zones"]))[:80], "tags": ",".join(tags),
               "lead": str(int(max(0, w.get("first", w["a"] + self.lead) - a))),
               "place": (self.places.where(self.name)[0] if self.places else "") or "",
               "seen": "1" if w.get("seen") else "",
               "name": f"{start:%H-%M-%S}_{trig}.mp4"}
        with open(out[:-4] + ".json", "w") as f:
            json.dump(job, f)
        self.upload_q.put(out[:-4] + ".json")
        log.info("[%s] saved clip %.0fs (with %ds before the motion)", self.name, b - a, self.lead)

    def _look(self, seg):
        """Pictures from the newest finished minute."""
        t, path = seg
        now = time.time()
        # one picture a minute for the time-lapse, with the time stamped on it
        day = time.strftime("%Y-%m-%d", time.localtime(t))
        d = os.path.join(self.tl_dir, day)
        os.makedirs(d, exist_ok=True)
        stamp = time.strftime("%H\\:%M", time.localtime(t))
        font = f"fontfile={FONT}:" if os.path.exists(FONT) else ""
        subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-ss", "1",
                        "-i", path, "-frames:v", "1",
                        "-vf", f"drawtext={font}text='{stamp}':x=w-tw-10:y=h-th-10:fontsize=h/16:"
                               f"fontcolor=white:box=1:boxcolor=black@0.5:boxborderw=4",
                        "-q:v", "4", os.path.join(d, time.strftime("%H%M", time.localtime(t)) + ".jpg")],
                       capture_output=True)
        # where am I? (every 30 min)
        if self.places and self.places.enabled and now - self.last_probe > 1800:
            self.last_probe = now
            jpg = os.path.join(d, time.strftime("%H%M", time.localtime(t)) + ".jpg")
            raw = os.path.join(self.cfg["work_dir"], "places", f"probe_{slug(self.name)}.jpg")
            subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-ss", "1",
                            "-i", path, "-frames:v", "1", "-vf", "scale=480:-2", raw], capture_output=True)
            if os.path.exists(raw):
                self.places.check(self.name, raw, "start")
        # people / cars / animals, a few times per minute
        if self.det and self.det.ok:
            found = set()
            boxes = []
            img = os.path.join(self.dir, f"look_{uuid.uuid4().hex[:6]}.jpg")
            for ss in (5, 25, 45):
                if os.path.exists(img):
                    os.remove(img)
                r = subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
                                    "-ss", str(ss), "-i", path, "-frames:v", "1", img], capture_output=True)
                if r.returncode or not os.path.exists(img):
                    continue
                if os.path.getsize(img) < 2000:
                    continue
                for label, box in self.det.detect(img):
                    boxes.append((label, box))
            if os.path.exists(img):
                os.remove(img)
            new = [(l, b) for l, b in boxes if not any(l == pl and _iou(b, pb) > 0.5 for pl, pb in self.prev_dets)]
            self.prev_dets = boxes
            for label, _ in new:
                found.add(label)
            if found:
                kind = "person" if "person" in found else "motion"
                log.info("[%s] spotted %s", self.name, ", ".join(sorted(found)))
                h = getattr(self.places, "health", None)
                if h:
                    _safe(h.saw, self.name)
                with self.rec.lock:
                    self.event(kind, (), seen=True)
                    for w in self.windows:
                        w["kinds"].update(found - {"person"})


def _iou(a, b):
    ax1, ay1, ax2, ay2 = a; bx1, by1, bx2, by2 = b
    ix = max(0, min(ax2, bx2) - max(ax1, bx1)); iy = max(0, min(ay2, by2) - max(ay1, by1))
    inter = ix * iy
    u = (ax2 - ax1) * (ay2 - ay1) + (bx2 - bx1) * (by2 - by1) - inter
    return inter / u if u > 0 else 0


# --------------------------------------------------------------------------- people / cars / animals
#
# A small, free object detector (MobileNet-SSD trained on COCO) run with OpenCV on the
# recorder itself - nothing leaves your account. It tags clips "car" or "animal".
# (There's no free model that reliably spots parcels, so no "package" tag.)

COCO_TAGS = {1: "person", 2: "car", 3: "car", 4: "car", 6: "car", 8: "car",
             16: "animal", 17: "animal", 18: "animal", 19: "animal", 20: "animal", 21: "animal",
             22: "animal", 23: "animal", 24: "animal", 25: "animal"}
MODEL_DIR = os.path.join(HERE, "model")


class Detector:
    def __init__(self, cfg):
        self.ok = False
        self.lock = threading.Lock()
        self.min_conf = float(cfg.get("detect_confidence", 0.55))
        pb = os.path.join(MODEL_DIR, "frozen_inference_graph.pb")
        txt = os.path.join(MODEL_DIR, "ssd_mobilenet_v1_coco.pbtxt")
        if not (os.path.exists(pb) and os.path.exists(txt)):
            log.info("detector: model not installed - no car/animal tags")
            return
        try:
            import cv2
            self.cv2 = cv2
            self.net = cv2.dnn.readNetFromTensorflow(pb, txt)
            self.ok = True
            log.info("detector: ready (people, cars, animals)")
        except Exception as e:
            log.warning("detector: can't load (%s) - no car/animal tags", e)

    def detect(self, image_path):
        """-> [(label, (x1,y1,x2,y2) as fractions)]"""
        if not self.ok:
            return []
        img = self.cv2.imread(image_path)
        if img is None:
            return []
        with self.lock:
            self.net.setInput(self.cv2.dnn.blobFromImage(img, size=(300, 300), swapRB=True))
            out = self.net.forward()
        found = []
        for d in out[0, 0]:
            conf, cls = float(d[2]), int(d[1])
            if conf >= self.min_conf and cls in COCO_TAGS:
                x1, y1, x2, y2 = (float(v) for v in d[3:7])
                if (x2 - x1) * (y2 - y1) < 0.002:        # specks
                    continue
                found.append((COCO_TAGS[cls], (x1, y1, x2, y2)))
        return found

    def tags_for_clip(self, cfg, video, seconds):
        """Look at a few frames of a clip -> set of tags (car/animal/person)."""
        if not self.ok:
            return set()
        tags = set()
        img = video[:-4] + "_det.jpg"
        for frac in (0.2, 0.4, 0.6, 0.8):
            if os.path.exists(img):
                os.remove(img)
            subprocess.run([cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-ss",
                            f"{max(0, seconds * frac):.1f}", "-i", video, "-frames:v", "1", img],
                           capture_output=True)
            if os.path.exists(img):
                tags.update(l for l, _ in self.detect(img))
        if os.path.exists(img):
            os.remove(img)
        return tags


def make_timelapses(cfg, upload_q):
    """After midnight: yesterday's one-picture-a-minute -> a ~1 minute video per camera."""
    base = os.path.join(cfg["work_dir"], "timelapse")
    if not os.path.isdir(base):
        return
    today = local_now(cfg).strftime("%Y-%m-%d")
    for cam_slug in os.listdir(base):
        for day in sorted(os.listdir(os.path.join(base, cam_slug))):
            d = os.path.join(base, cam_slug, day)
            if day >= today or not os.path.isdir(d):
                continue
            frames = sorted(f for f in os.listdir(d) if f.endswith(".jpg"))
            cam = next((c for c in cfg["cameras"].values() if slug(c) == cam_slug), cam_slug)
            if len(frames) >= 30:
                out = os.path.join(cfg["work_dir"], "rec", f"timelapse_{cam_slug}_{day}.mp4")
                r = subprocess.run(["nice", "-n", "15", cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error",
                                    "-y", "-framerate", "24", "-pattern_type", "glob", "-i", os.path.join(d, "*.jpg"),
                                    "-c:v", "libx264", "-preset", "veryfast", "-crf", "26", "-pix_fmt", "yuv420p",
                                    "-movflags", "+faststart", out], capture_output=True)
                if r.returncode == 0 and os.path.exists(out):
                    job = {"kind": "timelapse", "video": out, "camera": cam, "day": day,
                           "start": f"{day}T00:00:00", "end": f"{day}T23:59:59",
                           "name": f"{day} time-lapse.mp4"}
                    with open(out[:-4] + ".json", "w") as f:
                        json.dump(job, f)
                    upload_q.put(out[:-4] + ".json")
                    log.info("[%s] time-lapse for %s: %d pictures", cam, day, len(frames))
            shutil.rmtree(d, ignore_errors=True)


# --------------------------------------------------------------------------- places
#
# Cameras rotate between fixed places (Front yard, Backyard, ...). Instead of
# trusting which camera is where, the recorder looks at a frame from each event
# and recognises the place from pictures you taught it in the app. It also notices
# when a camera is taken down (it doesn't see any known place) and pauses that
# camera's clips and alerts until it's back up.
#
# Who owns what (all small JSON files in the recordings folder):
#   viewer-settings.json  (app writes)      place names, pause, alert hours, sound
#   recorder-state.json   (recorder writes) where each camera is, reference pictures
#   job files             (app -> recorder) "add these pictures", "I mounted camera X"

PLACE_W, PLACE_H = 96, 54


def _np():
    try:
        import numpy
        return numpy
    except ImportError:
        return None


def frame_rgb(cfg, path):
    """Decode an image/video frame to a small RGB array with ffmpeg."""
    np = _np()
    r = subprocess.run([cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-i", path,
                        "-frames:v", "1", "-vf", f"scale={PLACE_W}:{PLACE_H}:flags=area",
                        "-f", "rawvideo", "-pix_fmt", "rgb24", "-"],
                       capture_output=True, timeout=30)
    if r.returncode != 0 or len(r.stdout) != PLACE_W * PLACE_H * 3:
        return None
    return np.frombuffer(r.stdout, dtype=np.uint8).reshape(PLACE_H, PLACE_W, 3).astype(np.float32)


def fingerprint(rgb):
    """Lighting-tolerant 'shape of the scene': normalised edge map + night flag."""
    np = _np()
    sat = (rgb.max(axis=2) - rgb.min(axis=2)).mean()
    night = bool(sat < 6.0)                       # infrared night vision is grey
    g = rgb.mean(axis=2)
    k = np.array([1, 4, 6, 4, 1], np.float32) / 16   # small blur: ignore noise/rain
    g = np.apply_along_axis(lambda m: np.convolve(m, k, "same"), 0, g)
    g = np.apply_along_axis(lambda m: np.convolve(m, k, "same"), 1, g)
    gx = np.zeros_like(g); gy = np.zeros_like(g)
    gx[:, 1:-1] = g[:, 2:] - g[:, :-2]
    gy[1:-1, :] = g[2:, :] - g[:-2, :]
    mag = np.sqrt(gx * gx + gy * gy)
    mag = np.sqrt(mag)                            # tame very strong edges (sun, lights)
    mag[:4, :] = 0; mag[-4:, :] = 0; mag[:, :4] = 0; mag[:, -4:] = 0
    low = (g - g.mean()) / (g.std() + 1e-6)       # coarse layout (sky/ground split)
    return {"edges": mag.astype(np.float32), "low": low.astype(np.float32), "night": night,
            "dark": float(g.mean())}


def similarity(a, b, shift=5):
    """Best normalised correlation of two edge maps allowing a small re-aim (shift)."""
    np = _np()
    A, B = a["edges"], b["edges"]
    best = -1.0
    m = shift + 4
    core = A[m:-m, m:-m]
    ca = core - core.mean(); na = np.sqrt((ca * ca).sum()) + 1e-6
    for dy in range(-shift, shift + 1, 1):
        for dx in range(-shift, shift + 1, 1):
            win = B[m + dy:PLACE_H - m + dy, m + dx:PLACE_W - m + dx]
            cb = win - win.mean()
            s = float((ca * cb).sum() / (na * (np.sqrt((cb * cb).sum()) + 1e-6)))
            if s > best:
                best = s
    la, lb = a["low"].ravel(), b["low"].ravel()
    layout = float((la * lb).mean())
    # edges carry most of the weight; layout helps tell apart two plain walls
    return 0.8 * best + 0.2 * max(layout, -0.5)


class Places:
    HI = 0.50          # confident: this is that place
    LO = 0.30          # below this for every place: doesn't look like any place
    MAX_REFS = 8

    def __init__(self, cfg, drive, notifier):
        self.cfg, self.drive, self.notifier = cfg, drive, notifier
        self.np = _np()
        self.lock = threading.RLock()
        self.dir = os.path.join(cfg["work_dir"], "places")
        os.makedirs(self.dir, exist_ok=True)
        self.HI = float(cfg.get("place_match_hi", self.HI))
        self.LO = float(cfg.get("place_match_lo", self.LO))
        self.settings = {}
        self.state = {"cameras": {}, "refs": {}, "moves": [], "devices": []}
        self.state_id = None
        self.fps = {}            # ref file id -> fingerprint
        self.dirty = False
        self.last_probe = {}     # camera -> time of last frame check
        self.health = None
        if not self.np:
            log.warning("places: python3-numpy not installed - place recognition is off")

    # ---------------------------------------------------------------- settings/state
    @property
    def enabled(self):
        return bool(self.np and self.places() and any(self.state["refs"].get(p["id"]) for p in self.places()))

    def places(self):
        return [p for p in (self.settings.get("places") or []) if p.get("id")]

    def place(self, pid):
        return next((p for p in self.places() if p["id"] == pid), None)

    def place_name(self, pid):
        p = self.place(pid)
        return (p or {}).get("name") or ""

    def load(self):
        """Read app settings + our own state from Drive (every minute)."""
        self.settings = self.drive.load_settings() or {}
        if self.state_id is None:
            found = self.drive._q("appProperties has { key='nestrec' and value='state' } and trashed = false",
                                  "files(id)")
            if found:
                self.state_id = found[0]["id"]
                try:
                    st = self.drive.read_json(self.state_id)
                    with self.lock:
                        self.state.update({k: st.get(k, v) for k, v in self.state.items()})
                except Exception:
                    log.exception("places: could not read state")
            for refs in self.state["refs"].values():
                for r in refs:
                    self._fp_for(r["id"])
            if self.state.get("ntfy") != self.cfg.get("ntfy_topic"):
                self.state["ntfy"] = self.cfg.get("ntfy_topic")   # app reads it from private Drive
                self.dirty = True
            devs = sorted(self.cfg["cameras"].values())
            if self.state.get("devices") != devs:          # so the app lists every camera
                self.state["devices"] = devs
                self.dirty = True
            for c in self.state["cameras"].values():
                if c.get("status") == "off" and c.get("how") == "replaced":
                    c.update(status="unknown", place=None)
                    self.dirty = True
        self.save()

    def save(self, force=False):
        if not (self.dirty or force):
            return
        with self.lock:
            self.state["updated"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
            self.state["moves"] = self.state["moves"][-30:]
            data = json.loads(json.dumps(self.state))
            self.dirty = False
        if not self.state_id:
            meta = {"name": "recorder-state.json", "mimeType": "application/json",
                    "parents": [self.drive.root()], "appProperties": {"nestrec": "state"}}
            res = http("POST", f"{DRIVE_API}/files?fields=id", self.drive.auth.token(), meta)
            self.state_id = res["id"]
        self.drive.write_json(self.state_id, data)

    def _fp_for(self, file_id):
        if file_id in self.fps:
            return self.fps[file_id]
        path = os.path.join(self.dir, file_id + ".jpg")
        if not os.path.exists(path):
            try:
                self.drive.download(file_id, path)
            except Exception as e:
                log.warning("places: can't fetch reference %s: %s", file_id, e)
                return None
        rgb = frame_rgb(self.cfg, path)
        fp = fingerprint(rgb) if rgb is not None else None
        self.fps[file_id] = fp
        return fp

    # ---------------------------------------------------------------- matching
    def classify(self, fp):
        """-> (place id or None, best score, scores by place)"""
        scores = {}
        for p in self.places():
            best = -1.0
            refs = self.state["refs"].get(p["id"]) or []
            same = [r for r in refs if r.get("night") == fp["night"]]
            for r in (same or refs):
                rfp = self._fp_for(r["id"])
                if rfp is None:
                    continue
                s = similarity(fp, rfp)
                if not same:
                    s -= 0.08                       # day picture vs night picture: less sure
                best = max(best, s)
            if refs:
                scores[p["id"]] = best
        if not scores:
            return None, -1.0, scores
        pid = max(scores, key=scores.get)
        return pid, scores[pid], scores

    def fully_taught(self):
        return all(any(not r.get("night") for r in self.state["refs"].get(p["id"]) or [])
                   for p in self.places())

    def has_refs_like(self, pid, night):
        return any(r.get("night") == night for r in self.state["refs"].get(pid) or [])

    def cam(self, camera):
        return self.state["cameras"].setdefault(camera, {"place": None, "status": "unknown"})

    def check(self, camera, frame_path, stage="start"):
        """Look at a frame from `camera`. Returns 'ok' (record), or 'off' (taken down)."""
        if not self.enabled:
            return "ok"
        rgb = frame_rgb(self.cfg, frame_path)
        if rgb is None:
            return "ok"
        fp = fingerprint(rgb)
        with self.lock:
            self.last_probe[camera] = time.time()
            c = self.cam(camera)
            pid, score, scores = self.classify(fp)
            cur = c.get("place")
            log.info("[%s] place check (%s, %s): %s", camera, stage, "night" if fp["night"] else "day",
                     ", ".join(f"{self.place_name(k)}={v:.2f}" for k, v in sorted(scores.items(), key=lambda x: -x[1])))
            c.update(score=round(score, 3), checked=_now_iso(), night=fp["night"])
            self.dirty = True
            manual_recent = c.get("how") == "manual" and _age(c.get("since")) < 48 * 3600

            if score >= self.HI and pid:
                c["confirmed"] = _now_iso()
                if pid != cur or c.get("status") != "mounted":
                    self._set(camera, pid, "auto", score)
                return "ok"
            if cur and manual_recent and c.get("status") == "mounted":
                # you told us where it is: learn this view (new angle, first night...)
                self._learn(cur, frame_path, fp, camera)
                return "ok"
            if score >= self.LO:
                return "ok"                         # unsure - keep what we had
            # doesn't look like any place we know
            if not self.fully_taught():
                return "ok"                         # maybe it's at a place with no pictures yet
            if stage == "clip":
                return "ok"                         # only the live check can pause a camera
            if cur and fp["night"] and not self.has_refs_like(cur, True):
                # it was seen here in daylight within 12 h, so this dark view is the same place
                if c.get("status") == "mounted" and _age(c.get("confirmed")) < 12 * 3600:
                    self._learn(cur, frame_path, fp, camera)   # first night at this place
                return "ok"
            if c.get("status") != "off":
                self._set(camera, None, "auto", score, status="off")
            return "off"

    def _learn(self, pid, frame_path, fp, camera):
        refs = self.state["refs"].setdefault(pid, [])
        same = [r for r in refs if r.get("night") == fp["night"]]
        for r in same:
            rfp = self._fp_for(r["id"])
            if rfp is not None and similarity(fp, rfp) >= self.HI + 0.15:
                return                              # already have a picture like this
        if len([r for r in refs if r.get("auto")]) >= self.MAX_REFS:
            autos = [r for r in refs if r.get("auto")]
            refs.remove(autos[0])
        fid = self._store_ref(frame_path, pid, fp["night"])
        if fid:
            refs.append({"id": fid, "night": fp["night"], "auto": True, "added": _now_iso(),
                         "camera": camera})
            self.dirty = True
            log.info("places: learned a new %s picture of %s", "night" if fp["night"] else "day",
                     self.place_name(pid))

    def _store_ref(self, image_path, pid, night):
        folder = self.drive.folder("Places", self.drive.root(), {"nestrec": "places"})
        jpg = os.path.join(self.dir, "new.jpg")
        subprocess.run([self.cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-i",
                        image_path, "-frames:v", "1", "-vf", "scale=480:-2", "-q:v", "4", jpg],
                       capture_output=True)
        if not os.path.exists(jpg):
            return None
        fid = self.drive.upload(jpg, f"{self.place_name(pid) or pid} {'night' if night else 'day'}.jpg",
                                folder, "image/jpeg",
                                {"nestrec": "placeref", "place": pid, "night": "1" if night else "0"})
        os.replace(jpg, os.path.join(self.dir, fid + ".jpg"))
        self.fps[fid] = fingerprint(frame_rgb(self.cfg, os.path.join(self.dir, fid + ".jpg")))
        return fid

    def _set(self, camera, pid, how, score, status="mounted"):
        c = self.cam(camera)
        before = c.get("place") if c.get("status") == "mounted" else None
        was = c.get("status", "unknown")
        c.update(place=pid, status=status, how=how, since=_now_iso(), score=round(score, 3))
        if status == "mounted" and pid:
            # whichever camera was here before has been swapped out
            for other, oc in self.state["cameras"].items():
                if other != camera and oc.get("place") == pid and oc.get("status") == "mounted":
                    oc.update(status="unknown", place=None, since=_now_iso(), how="replaced")
        self.state["moves"].append({"camera": camera, "from": before, "to": pid, "status": status,
                                    "how": how, "at": _now_iso()})
        self.dirty = True
        if how == "manual":
            return
        name = self.notifier.names.get(camera, camera)
        if status == "off":
            log.info("[%s] doesn't see any known place - taken down? clips paused", camera)
            self.notifier.info(f"{name} doesn't see any of your places, so it looks taken down "
                               f"(charging?). Its recording and alerts are paused until it's back up.",
                               "Camera taken down?", "battery")
        elif before != pid:
            where = self.place_name(pid)
            log.info("[%s] is now at %s", camera, where)
            if was == "off":
                self.notifier.info(f"{name} is back up at {where}. Recording and alerts are on again. "
                                   f"Wrong place? Fix it in the app.", f"Camera at {where}", "round_pushpin")
            elif before:
                self.notifier.info(f"{name} moved to {where}. Wrong? Fix it in the app.",
                                   f"Camera at {where}", "round_pushpin")

    # ---------------------------------------------------------------- per-place rules
    def where(self, camera):
        """(place id, place name) for a camera, or (None, '')"""
        c = self.state["cameras"].get(camera) or {}
        if c.get("status") == "mounted" and c.get("place"):
            return c["place"], self.place_name(c["place"])
        return None, ""

    def is_off(self, camera):
        return self.enabled and (self.state["cameras"].get(camera) or {}).get("status") == "off"

    def paused(self, pid):
        p = self.place(pid) or {}
        until = p.get("pauseUntil")
        if p.get("paused"):
            return True
        if until:
            try:
                return dt.datetime.fromisoformat(until.replace("Z", "+00:00")) > dt.datetime.now(dt.timezone.utc)
            except ValueError:
                return False
        return False

    def alert_allowed(self, pid):
        p = self.place(pid) or {}
        a = p.get("alerts") or {}
        mode = a.get("mode", "always")
        if mode == "off":
            return False
        if mode == "schedule":
            now = local_now(self.cfg)
            m = now.hour * 60 + now.minute
            f, t = _hm(a.get("from", "22:00")), _hm(a.get("to", "07:00"))
            return (f <= m < t) if f <= t else (m >= f or m < t)
        return True

    def sound(self, pid):
        return (self.place(pid) or {}).get("sound", True) is not False

    # ---------------------------------------------------------------- app requests
    def add_refs(self, pid, thumb_ids):
        added = 0
        for tid in thumb_ids:
            path = os.path.join(self.dir, "src.jpg")
            try:
                self.drive.download(tid, path)
            except Exception as e:
                log.warning("places: can't fetch picture %s: %s", tid, e)
                continue
            rgb = frame_rgb(self.cfg, path)
            if rgb is None:
                continue
            fp = fingerprint(rgb)
            fid = self._store_ref(path, pid, fp["night"])
            if fid:
                with self.lock:
                    self.state["refs"].setdefault(pid, []).append(
                        {"id": fid, "night": fp["night"], "auto": False, "added": _now_iso()})
                    self.dirty = True
                added += 1
        log.info("places: taught %d picture(s) of %s", added, self.place_name(pid))
        self.save()
        return added

    def drop_ref(self, pid, ref_id):
        with self.lock:
            refs = self.state["refs"].get(pid) or []
            self.state["refs"][pid] = [r for r in refs if r["id"] != ref_id]
            self.dirty = True
        try:
            self.drive.delete(ref_id)
        except Exception:
            pass
        self.save()

    def mount(self, camera, pid):
        with self.lock:
            if pid:
                self._set(camera, pid, "manual", 1.0)
            else:
                self._set(camera, None, "manual", 0.0, status="off")
        self.save()

    def backfill(self, limit=600):
        """Label past clips with their place, using their thumbnails."""
        if not self.enabled:
            return 0
        done = 0
        q = ("appProperties has { key='nestrec' and value='clip' } and "
             "not appProperties has { key='placed' and value='1' } and trashed = false")
        for f in self.drive._q(q, "files(id,appProperties)")[:limit]:
            p = f.get("appProperties") or {}
            props = {"placed": "1"}
            if p.get("thumb"):
                path = os.path.join(self.dir, "bf.jpg")
                try:
                    self.drive.download(p["thumb"], path)
                    rgb = frame_rgb(self.cfg, path)
                    if rgb is not None:
                        fp = fingerprint(rgb)
                        pid, score, _ = self.classify(fp)
                        if pid and score >= self.HI:
                            props["place"] = pid
                        elif score < self.LO and not fp["night"]:
                            props["place"] = "none"      # camera was down / indoors
                except Exception as e:
                    log.debug("backfill %s: %s", f["id"], e)
                    continue
            try:
                self.drive.set_props(f["id"], props)
                done += 1
            except Exception:
                pass
        if done:
            log.info("places: labelled %d past clip(s)", done)
        return done

    def unlabel_all(self):
        """After teaching changes, past clips get re-checked."""
        q = ("appProperties has { key='placed' and value='1' } and "
             "appProperties has { key='nestrec' and value='clip' } and trashed = false")
        for f in self.drive._q(q, "files(id)"):
            try:
                self.drive.set_props(f["id"], {"placed": "0", "place": None})
            except Exception:
                pass


def _now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _age(iso):
    try:
        return time.time() - dt.datetime.fromisoformat((iso or "").replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 1e12


def _hm(s):
    try:
        h, m = (s or "0:0").split(":")
        return int(h) * 60 + int(m)
    except ValueError:
        return 0


def grab_frame(cfg, rtsp_url, out_path):
    """One picture from the live stream that's already open for recording."""
    try:
        r = subprocess.run([cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
                            "-rtsp_transport", "tcp", "-timeout", "10000000", "-i", rtsp_url,
                            "-frames:v", "1", "-vf", "scale=480:-2", "-q:v", "4", out_path],
                           capture_output=True, timeout=25)
        return r.returncode == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0
    except subprocess.TimeoutExpired:
        return False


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
        # find our folder by its tag, so it still works after being moved (e.g. into "Shared")
        if getattr(self, "_root", None):
            return self._root
        found = self._q("appProperties has { key='nestrec' and value='root' } and trashed = false and "
                        "mimeType = 'application/vnd.google-apps.folder'", "files(id,createdTime)")
        if found:
            self._root = sorted(found, key=lambda f: f.get("createdTime", ""))[0]["id"]
        else:
            self._root = self.folder(self.cfg["drive_root_folder_name"], None, {"nestrec": "root"})
        return self._root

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

    def replace_content(self, file_id, path, mime="video/mp4"):
        """Swap a file's bytes in place (same id, same links)."""
        size = os.path.getsize(path)
        r, _ = http("PATCH", f"{DRIVE_UPLOAD}/files/{file_id}?uploadType=resumable&fields=id",
                    self.auth.token(), {}, raw=True,
                    headers={"X-Upload-Content-Type": mime, "X-Upload-Content-Length": str(size)})
        with open(path, "rb") as f:
            http("PUT", r.headers["Location"], self.auth.token(), f, timeout=900,
                 headers={"Content-Type": mime, "Content-Length": str(size)})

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
    def __init__(self, cfg, drive, q, stop, places=None, detector=None):
        super().__init__(daemon=True, name="uploader")
        self.cfg, self.drive, self.q, self.stop = cfg, drive, q, stop
        self.places = places
        self.det = detector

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
        if job.get("kind") in ("segment", "timelapse"):
            props = dict(base, nestrec=job["kind"], end=job["end"])
            if job.get("place"):
                props["place"] = job["place"]
            if job.get("thumb") and os.path.exists(job["thumb"]) and not job.get("thumb_id"):
                job["thumb_id"] = self.drive.upload(job["thumb"], job["name"][:-4] + ".jpg", day, "image/jpeg",
                                                    dict(base, nestrec="segthumb"))
                with open(job_path, "w") as f:
                    json.dump(job, f)
            if job.get("thumb_id"):
                props["thumb"] = job["thumb_id"]
            self.drive.upload(job["video"], job["name"], day, "video/mp4", props)
            for p in (job["video"], job.get("thumb") or "", job_path):
                if os.path.exists(p):
                    os.remove(p)
            log.info("uploaded %s %s/%s", job["kind"], job["camera"], job["name"])
            return
        thumb_id = ""
        if job.get("thumb") and os.path.exists(job["thumb"]):
            thumb_id = self.drive.upload(job["thumb"], job["name"][:-4] + ".jpg", day,
                                         "image/jpeg", dict(base, nestrec="thumb"))
        props = dict(base, nestrec="clip", end=job["end"], trigger=job["trigger"],
                     thumb=thumb_id)
        if job.get("zones"):
            props["zones"] = job["zones"]
        tags = set(filter(None, (job.get("tags") or "").split(",")))
        if self.det and self.det.ok and "tagged" not in job:
            try:
                secs = (dt.datetime.fromisoformat(job["end"]) - dt.datetime.fromisoformat(job["start"])).total_seconds()
                job["tagged"] = sorted(self.det.tags_for_clip(self.cfg, job["video"], secs))
            except Exception:
                log.exception("tagging failed")
                job["tagged"] = []
        tags.update(t for t in job.get("tagged", []) if t != "person")
        if tags:
            props["tags"] = ",".join(sorted(tags))
        if job.get("lead"):
            props["lead"] = str(job["lead"])
        if job.get("seen"):
            props["seen"] = "1"
        pl = self.places
        if pl and pl.enabled:
            if job.get("thumb") and os.path.exists(job["thumb"]) and not job.get("checked"):
                try:
                    pl.check(job["camera"], job["thumb"], "clip")
                except Exception:
                    log.exception("place check on clip failed")
                job["checked"] = True
            pid = job.get("place") or pl.where(job["camera"])[0]
            props["placed"] = "1"
            if pid:
                props["place"] = pid
        self.drive.upload(job["video"], job["name"], day, "video/mp4", props)
        for p in (job["video"], job.get("thumb"), job_path):
            if p and os.path.exists(p):
                os.remove(p)
        log.info("uploaded %s/%s/%s", job["camera"], job["day"], job["name"])


class Notifier:
    """Phone alerts through ntfy (https://ntfy.sh). Person alerts carry one snapshot
    picture (attachments on ntfy.sh expire after 3 hours); never video."""

    def __init__(self, cfg):
        self.topic = (cfg.get("ntfy_topic") or "").strip()
        self.server = (cfg.get("ntfy_server") or "https://ntfy.sh").rstrip("/")
        self.alert_on = set(cfg.get("alert_on") or ["person"])
        self.cooldown = int(cfg.get("alert_cooldown_seconds") or 300)
        self.viewer = (cfg.get("viewer_url") or "").strip()
        self.names = {}          # friendly names set in the viewer
        self.last = {}

    def event(self, camera, kind, zones=(), place="", sound=True, image=None):
        if not self.topic or kind not in self.alert_on:
            return
        now = time.time()
        key = place or camera
        if now - self.last.get(key, 0) < self.cooldown:
            return
        self.last[key] = now
        where = f" ({', '.join(zones)})" if zones else ""
        label = {"person": "Person", "motion": "Motion", "chime": "Doorbell"}.get(kind, kind)
        msg = f"{label} at {place or self.names.get(camera, camera)}{where} - {time.strftime('%-I:%M %p')}"
        threading.Thread(target=self._send, args=(camera, msg, sound, image), daemon=True).start()

    def info(self, msg, title="Cameras", tag="information_source"):
        if not self.topic:
            return
        headers = {"Title": title, "Tags": tag, "Priority": "default"}
        if self.viewer:
            headers["Click"] = self.viewer + "#cameras"
        threading.Thread(target=self._post, args=(msg, headers), daemon=True).start()

    def _post(self, msg, headers, quiet=False):
        try:
            req = urllib.request.Request(f"{self.server}/{self.topic}", data=msg.encode(),
                                         headers=headers, method="POST")
            urllib.request.urlopen(req, timeout=15).read()
            if not quiet:
                log.info("message sent: %s", msg)
        except Exception as e:
            log.warning("message failed: %s", e)

    def _send(self, camera, msg, sound=True, image=None):
        if callable(image):
            image = image()                      # grab the snapshot now (a few seconds)
        headers = {"Title": "Camera alert", "Tags": "rotating_light",
                   "Priority": "high" if sound else "low"}
        if self.viewer:
            headers["Click"] = self.viewer + "?live=" + urllib.parse.quote(camera)
            headers["Actions"] = ("view, Watch live, " + headers["Click"] + "; "
                                  "view, Recordings, " + self.viewer)
        try:
            if image and os.path.exists(image):
                with open(image, "rb") as f:
                    body = f.read()
                headers.update({"Filename": "snapshot.jpg", "X-Message": msg})
                req = urllib.request.Request(f"{self.server}/{self.topic}", data=body,
                                             headers=headers, method="PUT")
            else:
                req = urllib.request.Request(f"{self.server}/{self.topic}", data=msg.encode(),
                                             headers=headers, method="POST")
            urllib.request.urlopen(req, timeout=20).read()
            log.info("alert sent: %s%s", msg, " (with snapshot)" if image else "")
        except Exception as e:
            log.warning("alert failed: %s", e)
            if image:                            # never lose the alert over a picture
                self._send(camera, msg, sound, None)

    def deadman(self, minutes=45):
        """Keep pushing a scheduled 'recorder is down' alert into the future. If the
        recorder stops, nobody pushes it again and it's delivered."""
        if not self.topic:
            return
        msg = (f"The camera recorder hasn't checked in for {minutes} minutes, so recording and "
               f"alerts are probably off. It restarts itself after most problems; if this "
               f"doesn't clear, the cloud computer may be stopped.")
        headers = {"Title": "Camera recorder is down", "Tags": "warning", "Priority": "high",
                   "X-Sequence-ID": "nestrec-recorder-down", "X-Delay": f"{minutes}m"}
        self._post(msg, headers, quiet=True)

    def deadman_fired_since(self, since_epoch):
        """Was the 'recorder is down' alert delivered after `since_epoch`?"""
        try:
            url = f"{self.server}/{self.topic}/json?poll=1&since={int(since_epoch)}"
            with urllib.request.urlopen(url, timeout=20) as r:
                for line in r.read().decode().splitlines():
                    m = json.loads(line) if line.strip() else {}
                    if m.get("event") == "message" and m.get("title") == "Camera recorder is down":
                        return True
        except Exception as e:
            log.debug("deadman check: %s", e)
        return False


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
    keep247 = int(cfg.get("continuous_days", 7))
    stamp247 = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=keep247)).strftime("%Y-%m-%dT%H:%M:%S")
    for kind in ("segment", "segthumb"):
        for f in drive._q(f"appProperties has {{ key='nestrec' and value='{kind}' }} "
                          "and not appProperties has { key='keep' and value='1' } "
                          f"and createdTime < '{stamp247}' and trashed = false"):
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
    notifier = Notifier(cfg)
    places = Places(cfg, drive, notifier)
    global PLACES
    PLACES = places
    _safe(refresh_all, drive, notifier, places)

    by_name = {}

    def alert(camera, kind, zones):
        rec = by_name.get(camera)
        image = (lambda: snapshot_for(cfg, rec)) if (kind == "person" and rec and
                                                      cfg.get("alert_snapshots", True)) else None
        if places.enabled:
            pid, pname = places.where(camera)
            if places.is_off(camera):
                return
            if pid and (places.paused(pid) or not places.alert_allowed(pid)):
                log.info("[%s] %s alert skipped (%s alert settings)", camera, kind, pname)
                return
            notifier.event(camera, kind, zones, pname, places.sound(pid) if pid else True, image)
        else:
            notifier.event(camera, kind, zones, image=image)

    recorders = {dev: CameraRecorder(cfg, dev, go2rtc, upload_q, places, alert) for dev in cfg["cameras"]}
    detector = Detector(cfg)
    by_name.update({r.name: r for r in recorders.values()})
    health = Health(cfg, drive, notifier, places, recorders)
    updater = Go2rtcUpdater(cfg, go2rtc, recorders, places)
    places.health = health
    _safe(health.startup)

    def want_247(name):
        if name in (cfg.get("continuous_cameras") or []):
            return True
        pid, _ = places.where(name)
        p = places.place(pid) if pid else None
        return bool(p and p.get("power") and not places.paused(pid))

    def switch_247():
        for r in recorders.values():
            want = want_247(r.name)
            with r.lock:
                if want and not r.cont and not r.clip:
                    r.cont = ContinuousRecorder(cfg, r, upload_q, places, detector)
                    r.cont.start()
                elif not want and r.cont:
                    r.cont.stop()
                    r.cont = None
    zone_cfg = cfg.get("zones") or {}

    def on_event(device_id, kind, zones):
        rec = recorders.get(device_id)
        if not rec:
            return
        log.info("[%s] event %s zones=%s", rec.name, kind, zones or "-")
        _safe(health.saw, rec.name)
        wanted = zone_cfg.get(rec.name)
        if wanted:
            if not set(zones) & set(wanted):
                log.info("[%s] %s outside chosen zones %s - ignored", rec.name, kind, wanted)
                return
        if kind in cfg["record_on"]:
            rec.trigger(kind, zones)            # also sends the alert (after the place check)
        else:
            alert(rec.name, kind, zones)

    EventListener(cfg, nest_auth, on_event, stop).start()
    Uploader(cfg, drive, upload_q, stop, places, detector).start()
    threading.Thread(target=jobs_loop, args=(cfg, drive, stop), daemon=True, name="jobs").start()

    def handle_sig(*_):
        stop.set()
    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    log.info("nestrec running: %d camera(s), %ss after motion, keep %s days",
             len(recorders), cfg["post_motion_seconds"], cfg["retention_days"])
    last_cleanup = 0
    last_names = 0
    last_switch = 0
    last_health = 0
    last_tl_day = ""
    while not stop.is_set():
        go2rtc.ensure()
        if time.time() - last_switch > 30:
            last_switch = time.time()
            _safe(switch_247)
        ln = local_now(cfg)
        if ln.hour == 0 and ln.minute >= 15 and last_tl_day != ln.strftime("%Y-%m-%d"):
            last_tl_day = ln.strftime("%Y-%m-%d")
            threading.Thread(target=_safe, args=(make_timelapses, cfg, upload_q), daemon=True).start()
        for r in recorders.values():
            try:
                r.tick()
            except Exception:
                log.exception("recorder tick failed")
        if time.time() - last_cleanup > 3600:
            last_cleanup = time.time()
            threading.Thread(target=lambda: _safe(cleanup, cfg, drive), daemon=True).start()
            threading.Thread(target=lambda: (_safe(health.drive_space), _safe(health.weekly),
                                             _safe(updater.check)), daemon=True).start()
        if time.time() - last_health > 60:
            last_health = time.time()
            threading.Thread(target=_safe, args=(health.check,), daemon=True).start()
        if time.time() - last_names > 60:        # app changes (names, places) within a minute
            last_names = time.time()
            threading.Thread(target=lambda: _safe(refresh_all, drive, notifier, places), daemon=True).start()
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


class Go2rtcUpdater:
    """We run a preview build of go2rtc with the Nest fix (PR #2480) because official
    releases record empty video from these cameras. Once a day this checks for a new
    official release, tries it in a separate test instance on a real 20-second recording,
    and switches to it only if the video comes out properly. Nothing changes otherwise."""

    API = "https://api.github.com/repos/AlexxIT/go2rtc/releases/latest"

    def __init__(self, cfg, go2rtc, recorders, places):
        self.cfg, self.go2rtc, self.recs, self.places = cfg, go2rtc, recorders, places
        self.dir = os.path.join(cfg["work_dir"], "go2rtc-official")
        self.state_path = os.path.join(cfg["work_dir"], "go2rtc_choice.json")
        os.makedirs(self.dir, exist_ok=True)

    def _state(self):
        try:
            with open(self.state_path) as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    def _save(self, st):
        with open(self.state_path, "w") as f:
            json.dump(st, f, indent=2)
        if self.places:
            self.places.state["go2rtc"] = {k: st.get(k) for k in ("using", "tested", "result", "checked")}
            self.places.dirty = True

    def check(self):
        st = self._state()
        if time.time() - st.get("checked_at", 0) < 86400:
            return
        st["checked_at"] = time.time()
        st["checked"] = _now_iso()
        rel = json.loads(urllib.request.urlopen(urllib.request.Request(
            self.API, headers={"Accept": "application/vnd.github+json", "User-Agent": "nestrec"}),
            timeout=30).read())
        tag = rel.get("tag_name", "")
        st.setdefault("using", "preview build (Nest fix)")
        if not tag or tag in (st.get("tried") or []):
            self._save(st)
            return
        arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(os.uname().machine, "amd64")
        asset = next((a for a in rel.get("assets", []) if a.get("name") == f"go2rtc_linux_{arch}"), None)
        st.setdefault("tried", []).append(tag)
        if not asset:
            self._save(st)
            return
        path = os.path.join(self.dir, f"go2rtc_{tag}")
        urllib.request.urlretrieve(asset["browser_download_url"], path)
        os.chmod(path, 0o755)
        ok, why = self._test(path)
        st["tested"], st["result"] = tag, ("works" if ok else "still broken: " + why)
        log.info("go2rtc %s test: %s", tag, st["result"])
        if ok:
            st["path"], st["using"] = path, f"official {tag}"
            self._save(st)
            log.info("switching to official go2rtc %s", tag)
            self.go2rtc.stop()                  # main loop restarts it with the new binary
        else:
            os.remove(path)
            self._save(st)

    def _test(self, binary):
        """Run the candidate on spare ports with one camera and record 20 s."""
        rec = next((r for r in self.recs.values() if not r.cont and not r.clip), None) \
            or next(iter(self.recs.values()))
        c = self.cfg
        conf = os.path.join(self.dir, "test.yaml")
        q = urllib.parse.urlencode({"client_id": c["oauth_client_id"], "client_secret": c["oauth_client_secret"],
                                    "refresh_token": c["nest_refresh_token"],
                                    "project_id": c["device_access_project_id"], "device_id": rec.device_id})
        with open(conf, "w") as f:
            f.write('api:\n  listen: "127.0.0.1:11984"\nrtsp:\n  listen: "127.0.0.1:18554"\n'
                    'webrtc:\n  listen: ":18555"\nlog:\n  level: warn\n'
                    f"streams:\n  test: 'nest:?{q}'\n")
        os.chmod(conf, 0o600)
        out = os.path.join(self.dir, "test.mp4")
        proc = subprocess.Popen([binary, "-config", conf], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            time.sleep(3)
            subprocess.run([c["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-rtsp_transport", "tcp",
                            "-timeout", "15000000", "-i", "rtsp://127.0.0.1:18554/test", "-t", "20",
                            "-map", "0:v:0", "-c", "copy", out], capture_output=True, timeout=90)
            probe = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                                    "stream=width,height", "-of", "csv=p=0", out], capture_output=True, text=True)
            size = os.path.getsize(out) if os.path.exists(out) else 0
            dims = probe.stdout.strip()
            if size > 50_000 and dims and not dims.startswith("0"):
                return True, ""
            return False, f"{size // 1000} kB, size {dims or 'unknown'}"
        except subprocess.TimeoutExpired:
            return False, "timed out"
        finally:
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
            for p in (out, conf):
                if os.path.exists(p):
                    os.remove(p)


class Health:
    """Phase 4: cameras gone quiet, 24/7 streams down, Drive filling up, weekly summary,
    and the dead-man switch that reports the recorder itself being down."""

    def __init__(self, cfg, drive, notifier, places, recorders):
        self.cfg, self.drive, self.n, self.places, self.recs = cfg, drive, notifier, places, recorders
        self.path = os.path.join(cfg["work_dir"], "health.json")
        try:
            with open(self.path) as f:
                self.s = json.load(f)
        except (OSError, ValueError):
            self.s = {}
        self.s.setdefault("last_event", {})
        self.s.setdefault("quiet_alerted", {})
        self.s.setdefault("stream_alerted", {})
        self.last_beat = 0

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.s, f)
        os.replace(tmp, self.path)

    def saw(self, camera):
        """Any event or detection from this camera."""
        self.s["last_event"][camera] = time.time()
        if self.s["quiet_alerted"].pop(camera, None):
            self.n.info(f"{self.n.names.get(camera, camera)} is detecting things again.",
                        "Camera back", "white_check_mark")
        self.save()

    def startup(self):
        prev = self.s.get("last_beat", 0)
        if prev and self.cfg.get("ntfy_deadman") and self.n.deadman_fired_since(prev):
            down = (time.time() - prev) / 60
            self.n.info(f"The camera recorder is back up after about {down:.0f} minutes.",
                        "Recorder back up", "white_check_mark")
        self.beat()

    def beat(self):
        # ntfy.sh delivers scheduled messages even after they're replaced or cancelled
        # (tested 2026-11-28), so the dead-man switch is off unless a watchdog is added.
        if self.cfg.get("ntfy_deadman"):
            self.n.deadman(int(self.cfg.get("down_alert_minutes", 45)))
        self.s["last_beat"] = time.time()
        self.last_beat = time.time()
        self.save()

    def check(self):
        now = time.time()
        if now - self.last_beat > 900:
            self.beat()
        quiet_h = float(self.cfg.get("quiet_alert_hours", 36))
        for r in self.recs.values():
            cam, name = r.name, self.n.names.get(r.name, r.name)
            info = (self.places.state["cameras"].get(cam) or {}) if self.places else {}
            # 24/7 stream down for 15+ minutes
            c = r.cont
            if c is not None and not c.running and c.failures >= 3:
                c.down_since = getattr(c, "down_since", None) or now
                if now - c.down_since > 900 and not self.s["stream_alerted"].get(cam):
                    self.s["stream_alerted"][cam] = now
                    self.n.info(f"{name}'s 24/7 recording has been failing for 15 minutes. It keeps "
                                f"retrying; check the camera is online and plugged in.",
                                "24/7 recording stopped", "warning")
            elif c is not None and c.running:
                c.down_since = None
                if self.s["stream_alerted"].pop(cam, None):
                    self.n.info(f"{name}'s 24/7 recording is working again.", "24/7 back", "white_check_mark")
            # camera gone quiet (only cameras that normally send events and aren't taken down)
            last = self.s["last_event"].get(cam)
            if (last and info.get("status") != "off" and now - last > quiet_h * 3600
                    and not self.s["quiet_alerted"].get(cam)):
                self.s["quiet_alerted"][cam] = now
                self.n.info(f"{name} hasn't detected anything for {quiet_h:.0f} hours. Its battery "
                            f"may be flat, it may be offline, or it may have been knocked. "
                            f"If you took it down, mark it 'Taken down' in the app.",
                            "Camera gone quiet", "zzz")
        self.save()

    def drive_space(self):
        q = http("GET", f"{DRIVE_API}/about?fields=storageQuota", self.drive.auth.token())["storageQuota"]
        limit, usage = int(q.get("limit") or 0), int(q.get("usage") or 0)
        if not limit:
            return                                   # unlimited
        free = limit - usage
        low = free < max(0.10 * limit, 15e9)
        last = self.s.get("space_alerted", 0)
        if low and time.time() - last > 86400:
            self.s["space_alerted"] = time.time()
            self.n.info(f"Google Drive is nearly full: {free / 1e9:.0f} GB free of {limit / 1e9:.0f} GB. "
                        f"When it's full, new recordings can't be saved. Delete kept clips or turn off "
                        f"24/7 recording somewhere.", "Drive almost full", "floppy_disk")
            self.save()
        elif not low and last:
            self.s.pop("space_alerted", None)
            self.save()

    def weekly(self):
        ln = local_now(self.cfg)
        if not (ln.weekday() == 6 and ln.hour >= 18):     # Sunday evening
            return
        week = ln.strftime("%G-W%V")
        if self.s.get("digest_week") == week:
            return
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S")
        clips = self.drive._q("appProperties has { key='nestrec' and value='clip' } and "
                              f"createdTime > '{since}' and trashed = false", "files(appProperties)")
        by, people, hours, tags = {}, 0, [0] * 24, {}
        for f in clips:
            p = f.get("appProperties") or {}
            where = (self.places.place_name(p.get("place")) if self.places and p.get("place") else "") \
                or self.n.names.get(p.get("camera"), p.get("camera", "?"))
            by[where] = by.get(where, 0) + 1
            people += p.get("trigger") == "person"
            try:
                hours[dt.datetime.fromisoformat(p["start"]).hour] += 1
            except (KeyError, ValueError):
                pass
            for t in filter(None, (p.get("tags") or "").split(",")):
                tags[t] = tags.get(t, 0) + 1
        lines = [f"{len(clips)} events this week, {people} with people."]
        if by:
            lines.append("By place: " + ", ".join(f"{k} {v}" for k, v in sorted(by.items(), key=lambda x: -x[1])) + ".")
        if any(hours):
            h = hours.index(max(hours))
            lines.append(f"Busiest hour: {dt.time(h).strftime('%-I %p')}.")
        if tags:
            lines.append("Also spotted: " + ", ".join(f"{k} {v}" for k, v in tags.items()) + ".")
        down = [self.n.names.get(c, c) for c, i in (self.places.state["cameras"].items() if self.places else [])
                if i.get("status") == "off"]
        if down:
            lines.append("Taken down: " + ", ".join(down) + ".")
        quiet = [self.n.names.get(c, c) for c in self.s["quiet_alerted"]]
        if quiet:
            lines.append("Gone quiet: " + ", ".join(quiet) + ".")
        headers = {"Title": "Your cameras this week", "Tags": "bar_chart", "Priority": "low"}
        if self.n.viewer:
            headers["Click"] = self.n.viewer + "#summary"
        if self.n.topic:
            self.n._post(" ".join(lines), headers)
        self.s["digest_week"] = week
        self.save()


def snapshot_for(cfg, rec):
    """A picture for a person alert: the place-check frame if it's fresh, else grab one."""
    frame = os.path.join(cfg["work_dir"], "places", f"probe_{slug(rec.name)}.jpg")
    if os.path.exists(frame) and time.time() - os.path.getmtime(frame) < 30:
        return frame
    snap = os.path.join(cfg["work_dir"], f"snap_{slug(rec.name)}.jpg")
    time.sleep(2)
    return snap if grab_frame(cfg, rec.go2rtc.rtsp_url(rec.device_id), snap) else None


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
            kind = job.get("kind")
            if kind == "export":
                make_evidence_copy(cfg, drive, job)
            elif kind in ("addrefs", "dropref", "mount") and PLACES:
                PLACES.load()
                if kind == "addrefs":
                    PLACES.add_refs(job["place"], job.get("thumbs") or [])
                elif kind == "dropref":
                    PLACES.drop_ref(job["place"], job["ref"])
                else:
                    PLACES.mount(job["camera"], job.get("place"))
                if kind != "mount":
                    PLACES.unlabel_all()          # re-check past clips with the new pictures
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
    last_backfill = 0
    while not stop.is_set():
        _safe(process_jobs, cfg, drive)
        if PLACES and PLACES.enabled and time.time() - last_backfill > 300:
            last_backfill = time.time()
            _safe(PLACES.backfill)
            _safe(PLACES.save)
        if time.time() - last_expiry > 600:
            last_expiry = time.time()
            _safe(enforce_expiry, drive)
        stop.wait(30)


PLACES = None


def refresh_names(drive, notifier):
    notifier.names = (drive.load_settings() or {}).get("names", {})


def refresh_all(drive, notifier, places):
    places.load()
    notifier.names = places.settings.get("names", {})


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
    elif cmd == "check-clips":
        # inspect recent clips/24-7 files on Drive: track lengths, gaps, file layout
        _, drive = build(cfg)
        n = int(sys.argv[2]) if len(sys.argv) > 2 else 12
        kind = sys.argv[3] if len(sys.argv) > 3 else "clip"
        files = drive._q(f"appProperties has {{ key='nestrec' and value='{kind}' }} and trashed = false",
                         "files(id,name,size,appProperties,createdTime)")
        files = sorted(files, key=lambda f: f.get("createdTime", ""))[-n:]
        tmp = os.path.join(cfg["work_dir"], "check.mp4")
        for f in files:
            p = f.get("appProperties") or {}
            drive.download(f["id"], tmp)
            with open(tmp, "rb") as fh:
                head = fh.read(64 * 1024)
            layout = "moov-first" if head.find(b"moov") != -1 and (head.find(b"mdat") == -1 or head.find(b"moov") < head.find(b"mdat")) else "moov-LAST"
            st = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "stream=codec_type,codec_name,duration,nb_frames,start_time",
                                 "-show_entries", "format=duration", "-of", "json", tmp], capture_output=True, text=True)
            j = json.loads(st.stdout or "{}")
            streams = "; ".join(f"{x.get('codec_type')}:{x.get('codec_name')} {float(x.get('duration') or 0):.0f}s "
                                f"start {float(x.get('start_time') or 0):.1f} frames {x.get('nb_frames')}" for x in j.get("streams", []))
            pk = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "packet=pts_time",
                                 "-of", "csv=p=0", tmp], capture_output=True, text=True).stdout.split()
            ts = [float(x) for x in pk if x not in ("", "N/A")]
            gaps = [(round(b2 - a2, 1), round(a2, 1)) for a2, b2 in zip(ts, ts[1:]) if b2 - a2 > 1.5]
            back = sum(1 for a2, b2 in zip(ts, ts[1:]) if b2 < a2)
            print(f"{p.get('start','')[5:16]} {p.get('camera','')[:14]:14} {p.get('trigger', kind):7} "
                  f"{int(f.get('size', 0)) // 1000000:3}MB fmt {float(j.get('format', {}).get('duration') or 0):5.0f}s "
                  f"{layout} | {streams} | video gaps {gaps[:3]} backwards {back}")
        if os.path.exists(tmp):
            os.remove(tmp)
    elif cmd == "wipe-footage":
        # move every recording made before now to the Drive trash (keeps settings and taught places)
        _, drive = build(cfg)
        before = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        total = 0
        for kind in ("clip", "thumb", "segment", "segthumb", "timelapse", "export", "kept", "day"):
            files = drive._q(f"appProperties has {{ key='nestrec' and value='{kind}' }} and "
                             f"createdTime < '{before}' and trashed = false", "files(id)")
            for f in files:
                try:
                    http("PATCH", f"{DRIVE_API}/files/{f['id']}?fields=id", drive.auth.token(), {"trashed": True})
                    total += 1
                except Exception as e:
                    print("  could not trash", f["id"], e)
            print(f"{kind}: {len(files)}", flush=True)
        print("trashed", total)
    elif cmd == "repair-clips":
        # rebuild clips whose video clock is broken (plays ~1 s, or claims hours)
        _, drive = build(cfg)
        days = float(sys.argv[2]) if len(sys.argv) > 2 else 8
        dry = "dry" in sys.argv[3:]
        kinds = [k for k in ("clip", "segment") if k in sys.argv[3:]] or ["clip"]
        since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S")
        wd = os.path.join(cfg["work_dir"], "repair")
        os.makedirs(wd, exist_ok=True)
        src, raw, out = (os.path.join(wd, x) for x in ("in.mp4", "v.h264", "out.mp4"))
        fixed = bad = 0
        for kind in kinds:
            files = drive._q(f"appProperties has {{ key='nestrec' and value='{kind}' }} and "
                             f"createdTime > '{since}' and trashed = false",
                             "files(id,name,size,appProperties,createdTime)")
            for f in sorted(files, key=lambda f: f.get("createdTime", "")):
                p = f.get("appProperties") or {}
                try:
                    want = (dt.datetime.fromisoformat(p["end"]) - dt.datetime.fromisoformat(p["start"])).total_seconds()
                except Exception:
                    continue
                if want < 5:
                    continue
                try:
                    drive.download(f["id"], src)
                except Exception as e:
                    print("  download failed", f["name"], e); continue
                j = json.loads(subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                                               "stream=codec_type,duration,nb_frames", "-of", "json", src],
                                              capture_output=True, text=True).stdout or "{}")
                st = {x.get("codec_type"): x for x in j.get("streams", [])}
                v = st.get("video")
                if not v:
                    continue
                vd, nf = float(v.get("duration") or 0), int(v.get("nb_frames") or 0)
                if 0.6 * want <= vd <= 1.6 * want + 30 or nf < 10:
                    continue
                bad += 1
                fps = max(1.0, min(60.0, nf / want))
                a = st.get("audio")
                ad = float(a.get("duration") or 0) if a else 0
                keep_audio = a and 0.85 * want <= ad <= 1.15 * want + 10
                print(f"{p.get('camera','')[:16]:16} {p.get('start','')[5:16]} {kind:7} plays {vd:.0f}s of {want:.0f}s "
                      f"-> rebuilding at {fps:.1f} fps{' with sound' if keep_audio else ''}", flush=True)
                if dry:
                    continue
                r1 = subprocess.run([cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y", "-i", src,
                                     "-map", "0:v:0", "-c", "copy", "-bsf:v", "h264_mp4toannexb", "-f", "h264", raw],
                                    capture_output=True)
                cmd = [cfg["ffmpeg_path"], "-hide_banner", "-loglevel", "error", "-y",
                       "-fflags", "+genpts", "-r", f"{fps:.3f}", "-f", "h264", "-i", raw]
                if keep_audio:
                    cmd += ["-i", src, "-map", "0:v:0", "-map", "1:a:0"]
                cmd += ["-c", "copy", "-movflags", "+faststart", out]
                r2 = subprocess.run(cmd, capture_output=True)
                ok = r1.returncode == 0 and r2.returncode == 0 and os.path.exists(out) and os.path.getsize(out) > 50_000
                nd = float(subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                                           "stream=duration", "-of", "csv=p=0", out], capture_output=True,
                                          text=True).stdout.strip() or 0) if ok else 0
                if not ok or abs(nd - want) > 0.25 * want + 5:
                    print("   could not rebuild", (r2.stderr or r1.stderr or b"")[-200:], nd); continue
                drive.replace_content(f["id"], out)
                fixed += 1
                print(f"   fixed: now {nd:.0f}s", flush=True)
        for x in (src, raw, out):
            if os.path.exists(x):
                os.remove(x)
        print(f"done: {bad} broken, {fixed} fixed")
    elif cmd == "test-snapshot":
        n = Notifier(cfg)
        img = sys.argv[2] if len(sys.argv) > 2 else None
        n._send(list(cfg["cameras"].values())[0], "Test person alert with a snapshot", True, img)
    elif cmd == "places-test":
        # how well do the taught pictures recognise recent clips?
        _, drive = build(cfg)
        pl = Places(cfg, drive, Notifier({}))
        pl.load()
        if not pl.enabled:
            sys.exit("No places taught yet (or python3-numpy missing).")
        n = int(sys.argv[2]) if len(sys.argv) > 2 else 15
        for cam in cfg["cameras"].values():
            print(f"\n== {cam}")
            q = (f"appProperties has {{ key='nestrec' and value='thumb' }} and "
                 f"appProperties has {{ key='camera' and value='{cam}' }} and trashed = false")
            files = sorted(drive._q(q, "files(id,name,appProperties)"),
                           key=lambda f: (f.get("appProperties") or {}).get("start", ""))[-n:]
            for f in files:
                path = os.path.join(pl.dir, "t.jpg")
                drive.download(f["id"], path)
                fp = fingerprint(frame_rgb(cfg, path))
                pid, score, scores = pl.classify(fp)
                verdict = (pl.place_name(pid) if score >= pl.HI else
                           "unsure" if score >= pl.LO else "NO PLACE")
                print(f"  {(f.get('appProperties') or {}).get('start','')[5:16]} "
                      f"{'night' if fp['night'] else 'day  '} -> {verdict:<18} "
                      + "  ".join(f"{pl.place_name(k)[:12]}={v:.2f}" for k, v in scores.items()))
    elif cmd == "cleanup":
        _, drive = build(cfg)
        cleanup(cfg, drive)
    else:
        print(__doc__)


if __name__ == "__main__":
    main()

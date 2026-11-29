#!/usr/bin/env bash
# Installs nestrec on a fresh Debian/Ubuntu machine (e.g. a Google Cloud e2-micro VM).
# Run from the folder containing nestrec.py:   sudo bash install.sh
set -euo pipefail

TZ_NAME="${TZ_NAME:-America/Vancouver}"   # folder names use this time zone
APP=/opt/nestrec
GO2RTC_VERSION="${GO2RTC_VERSION:-latest}"
# Official go2rtc releases (up to at least v1.9.14) record EMPTY video from Nest battery
# cameras. Until the fix (https://github.com/AlexxIT/go2rtc/pull/2480) is released we
# build go2rtc from that pull request. The recorder tests each new official release by
# itself and switches over once one works, so this can stay as is.
GO2RTC_FROM_PR="${GO2RTC_FROM_PR:-2480}"     # set to "" to install the official release

echo "==> Packages"
apt-get update -qq
apt-get install -y -qq ffmpeg python3 python3-numpy python3-opencv fonts-dejavu-core curl ca-certificates git

echo "==> Time zone: $TZ_NAME"
timedatectl set-timezone "$TZ_NAME" || true

echo "==> Swap (the free VM only has 1 GB of RAM)"
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 1G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

echo "==> go2rtc"
case "$(uname -m)" in
  x86_64) ARCH=amd64 ;; aarch64) ARCH=arm64 ;; armv7l) ARCH=arm ;; *) echo "unknown arch"; exit 1 ;;
esac
if [ "$GO2RTC_VERSION" = latest ]; then
  URL="https://github.com/AlexxIT/go2rtc/releases/latest/download/go2rtc_linux_${ARCH}"
else
  URL="https://github.com/AlexxIT/go2rtc/releases/download/${GO2RTC_VERSION}/go2rtc_linux_${ARCH}"
fi
if [ -n "$GO2RTC_FROM_PR" ]; then
  echo "    building from pull request #$GO2RTC_FROM_PR (needs Go; takes a few minutes)"
  GOVER=1.23.4
  if ! /usr/local/go/bin/go version 2>/dev/null | grep -q "go$GOVER"; then
    curl -fsSL "https://go.dev/dl/go${GOVER}.linux-${ARCH}.tar.gz" | tar -C /usr/local -xz
  fi
  rm -rf /tmp/go2rtc-src
  git clone -q https://github.com/AlexxIT/go2rtc.git /tmp/go2rtc-src
  ( cd /tmp/go2rtc-src && git fetch -q origin "pull/${GO2RTC_FROM_PR}/head:nestfix" && git checkout -q nestfix \
    && GOFLAGS=-buildvcs=false /usr/local/go/bin/go build -ldflags "-s -w" -o /usr/local/bin/go2rtc . )
else
  curl -fsSL "$URL" -o /usr/local/bin/go2rtc
fi
chmod +x /usr/local/bin/go2rtc

echo "==> Object detector (cars/animals tags; optional)"
mkdir -p "$APP/model"
if [ ! -f "$APP/model/frozen_inference_graph.pb" ]; then
  ( cd /tmp && curl -fsSL http://download.tensorflow.org/models/object_detection/ssd_mobilenet_v1_coco_2017_11_17.tar.gz | tar xz \
    && cp ssd_mobilenet_v1_coco_2017_11_17/frozen_inference_graph.pb "$APP/model/" \
    && curl -fsSL https://raw.githubusercontent.com/opencv/opencv_extra/4.x/testdata/dnn/ssd_mobilenet_v1_coco_2017_11_17.pbtxt \
       -o "$APP/model/ssd_mobilenet_v1_coco.pbtxt" ) || echo "    (detector download failed - tags off)"
fi

echo "==> App files -> $APP"
id nestrec >/dev/null 2>&1 || useradd --system --home "$APP" --shell /usr/sbin/nologin nestrec
mkdir -p "$APP/work"
cp nestrec.py get_tokens.py "$APP/"
[ -f "$APP/config.json" ] || cp config.example.json "$APP/config.json"
chown -R nestrec:nestrec "$APP"
chmod 600 "$APP/config.json"

echo "==> systemd service"
cat > /etc/systemd/system/nestrec.service <<EOF
[Unit]
Description=Nest motion recorder -> Google Drive
After=network-online.target
Wants=network-online.target

[Service]
User=nestrec
WorkingDirectory=$APP
ExecStart=/usr/bin/python3 $APP/nestrec.py run
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload

cat <<EOF

Installed. Next:
  1. sudo nano $APP/config.json          # paste your IDs (README step 5)
  2. sudo -u nestrec python3 $APP/get_tokens.py
  3. sudo -u nestrec python3 $APP/nestrec.py test-drive
  4. sudo systemctl enable --now nestrec
  5. journalctl -u nestrec -f            # watch it work
EOF

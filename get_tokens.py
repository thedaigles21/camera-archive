#!/usr/bin/env python3
"""
One-time setup: sign in to Google twice and save the tokens into config.json.

  1. Nest sign-in  -> lets the recorder see your cameras and their motion events
  2. Drive sign-in -> lets the recorder upload into a "Nest Recordings" folder
                      (drive.file scope: it can only see files it created itself)

Then it lists your cameras and asks which ones to record.

Run:  python3 get_tokens.py
"""
import json
import os
import sys
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import nestrec  # noqa: E402

REDIRECT = "https://www.google.com"
NEST_SCOPES = "https://www.googleapis.com/auth/sdm.service https://www.googleapis.com/auth/pubsub"
DRIVE_SCOPES = "https://www.googleapis.com/auth/drive.file"


def ask_code(url, what):
    print("\n" + "=" * 70)
    print(f"{what}: open this link in a browser and sign in with the Google")
    print("account that owns the cameras / the Drive:\n")
    print(url)
    print("\nAfter you approve, Google sends you to a google.com page that may show")
    print("an error - that's expected. Copy the WHOLE address from the address bar")
    print("and paste it here.")
    pasted = input("\nPaste the address (or just the code): ").strip()
    if pasted.startswith("http"):
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(pasted).query)
        if "code" not in qs:
            sys.exit("That address has no ?code= in it - try again.")
        return qs["code"][0]
    return pasted


def exchange(cfg, code):
    form = urllib.parse.urlencode({
        "client_id": cfg["oauth_client_id"],
        "client_secret": cfg["oauth_client_secret"],
        "code": code,
        "grant_type": "authorization_code",
        "redirect_uri": REDIRECT,
    })
    res = nestrec.http("POST", nestrec.TOKEN_URL, body=form,
                       headers={"Content-Type": "application/x-www-form-urlencoded"})
    if "refresh_token" not in res:
        sys.exit("Google didn't return a refresh token. Remove the app's access at "
                 "https://myaccount.google.com/permissions and run this again.")
    return res["refresh_token"]


def main():
    cfg = nestrec.load_config()
    for key in ("oauth_client_id", "oauth_client_secret", "device_access_project_id"):
        if not cfg.get(key) or "PASTE" in str(cfg.get(key)):
            sys.exit(f"Fill in {key} in config.json first (see README step 2-3).")

    base = {
        "redirect_uri": REDIRECT,
        "access_type": "offline",
        "prompt": "consent",
        "client_id": cfg["oauth_client_id"],
        "response_type": "code",
    }

    if not cfg.get("nest_refresh_token") or "--redo" in sys.argv:
        url = (f"https://nestservices.google.com/partnerconnections/"
               f"{cfg['device_access_project_id']}/auth?"
               + urllib.parse.urlencode(dict(base, scope=NEST_SCOPES)))
        print("\nTip: on the Nest permissions screen, turn ON every camera you want "
              "to record and allow camera events.")
        cfg["nest_refresh_token"] = exchange(cfg, ask_code(url, "STEP 1 of 2 - Nest"))
        nestrec.save_config(cfg)
        print("Nest access saved.")

    if not cfg.get("drive_refresh_token") or "--redo" in sys.argv:
        url = ("https://accounts.google.com/o/oauth2/v2/auth?"
               + urllib.parse.urlencode(dict(base, scope=DRIVE_SCOPES)))
        cfg["drive_refresh_token"] = exchange(cfg, ask_code(url, "STEP 2 of 2 - Google Drive"))
        nestrec.save_config(cfg)
        print("Drive access saved.")

    nest_auth, _ = nestrec.build(cfg)
    devices = nestrec.Nest(cfg, nest_auth).list_devices()
    cams = [d for d in devices if d["type"] in ("CAMERA", "DOORBELL", "DISPLAY")]
    if not cams:
        sys.exit("No cameras found. Re-run with --redo and make sure you tick the "
                 "cameras on the Nest permissions screen.")
    print("\nCameras on your account:")
    for i, d in enumerate(cams, 1):
        print(f"  {i}. {d['name']}  ({d['type']}, {','.join(d['protocols'])})")
    pick = input("\nWhich to record? e.g. 1,2,3  (Enter = all): ").strip()
    idx = range(len(cams)) if not pick else [int(x) - 1 for x in pick.split(",") if x.strip()]
    cfg["cameras"] = {}
    for i in idx:
        d = cams[i]
        default = d["name"]
        name = input(f"  Name for '{default}' (Enter to keep): ").strip() or default
        cfg["cameras"][d["id"]] = name
    nestrec.save_config(cfg)
    print("\nSaved %d camera(s) to config.json. Setup done." % len(cfg["cameras"]))


if __name__ == "__main__":
    main()

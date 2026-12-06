from datetime import datetime, timezone, timedelta
import json
import logging
import os
import sys
import threading
import time
from flask import Flask, jsonify, request
import requests
import websocket

from thuat_toan_v3 import calculate_statistics, predict_next_session

logging.getLogger("werkzeug").setLevel(logging.ERROR)

app = Flask(__name__)
app.json.ensure_ascii = False
app.json.sort_keys = False

# Cấu hình 789club / e368
WS_URL = os.environ.get("WS_URL", "wss://ws-mini.atpman.net/websocket")
AUTH_API_URL = os.environ.get("AUTH_API_URL", "https://api.atpman.net/id")
ORIGIN = os.environ.get("WS_ORIGIN", "https://play.789club.tickets")
USER_AGENT = os.environ.get("WS_USER_AGENT", "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36")
UPSTREAM_HISTORY_URL = os.environ.get("UPSTREAM_HISTORY_URL", "").strip()

DB_FILE = os.environ.get("SESSIONS_DB_FILE", "sessions.json")
MAX_SESSIONS = 1000
CMD_MSG = [6, "MiniGame", "taixiuCommonPlugin", {"cmd": 2100}]
VN_TZ = timezone(timedelta(hours=7))

data_lock = threading.Lock()
auth_lock = threading.Lock()
ws_lock = threading.Lock()

DEFAULT_INFO_OBJ = {
    "ipAddress": "2001:ee0:22b:b608:d1f4:ec2f:f235:745b",
    "wsToken": "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJnZW5kZXIiOjAsImNhblZpZXdTdGF0IjpmYWxzZSwiZGlzcGxheU5hbWUiOiJqb3lib3kzNiIsImJvdCI6MCwiaXNNZXJjaGFudCI6ZmFsc2UsInZlcmlmaWVkQmFua0FjY291bnQiOmZhbHNlLCJwbGF5RXZlbnRMb2JieSI6ZmFsc2UsImN1c3RvbWVySWQiOjY4ODU3Njg1LCJhZmZJZCI6Ijc4OSIsImJhbm5lZCI6ZmFsc2UsImJyYW5kIjoiNzg5LmNsdWIiLCJlbWFpbCI6IiIsInRpbWVzdGFtcCI6MTc5NjU0NTg2NDExNywibG9ja0dhbWVzIjpbXSwiYW1vdW50IjowLCJsb2NrQ2hhdCI6ZmFsc2UsInBob25lVmVyaWZpZWQiOmZhbHNlLCJpcEFkZHJlc3MiOiIyMDAxOmVlMDoyMmI6YjYwODpkMWY0OmVjMmY6ZjIzNTo3NDViIiwibXV0ZSI6ZmFsc2UsImF2YXRhciI6Imh0dHBzOi8vYXBpLnhldWkuaW8vaW1hZ2VzL2F2YXRhci9hdmF0YXJfMDkucG5nIiwicGxhdGZvcm1JZCI6NSwidXNlcklkIjoiMDRlM2U3NGYtMDQ0ZC00ZTExLWExMmEtMDc2YzQxYzQzOGE4IiwiZW1haWxWZXJpZmllZCI6bnVsbCwicmVnVGltZSI6MTc3OTEwOTY0NDA2OSwicGhvbmUiOiIiLCJkZXBvc2l0Ijp0cnVlLCJ1c2VybmFtZSI6IlM4X21xdWFuaXVlbTA5In0.78ghzrV9N2LxduGEjoKqmQdZjXB4Zn1g6bKy831JuYk",
    "locale": "vi",
    "userId": "04e3e74f-044d-4e11-a12a-076c41c438a8",
    "username": "S8_mquaniuem09",
    "timestamp": 1796545864123,
    "refreshToken": "977471f72c8d4e0e9364f142fbcea13e.9666a7f0d35f4386b89f9281b83963e8",
}

DEFAULT_SIGNATURE = (
    "379E309D075E05039287E7E1EC8CC8C2C5E6E5261EDA475905E47106A408AAE501D3D81EA9F0C915"
    "922A7500047A5A3264A96752778884039D1FD44642000ECE62C42F5FC2BD27478FF9EA69820FC61F20"
    "D9DA0EB13420D34DB4EDAA9246C28788A4ABDD878BF0049B4632EAF48E99542619E184E5563820554B7FEFB70B358C"
)


def now_vn_str():
    return datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def normalize_info_str(info_val):
    if isinstance(info_val, str) and info_val.strip():
        return info_val.strip()
    if isinstance(info_val, dict):
        return json.dumps(info_val, separators=(",", ":"))
    return ""


def get_initial_expire_in():
    raw = os.environ.get("AUTH_EXPIRE_IN", "1796547064123")
    try:
        return int(raw)
    except (ValueError, TypeError):
        return 1796547064123


def get_initial_platform_id():
    raw = os.environ.get("AUTH_PLATFORM_ID", "5")
    try:
        return int(raw)
    except (ValueError, TypeError):
        return 5


AUTH_PAYLOAD = {
    "info": normalize_info_str(os.environ.get("AUTH_INFO")) or json.dumps(DEFAULT_INFO_OBJ, separators=(",", ":")),
    "signature": os.environ.get("AUTH_SIGNATURE", DEFAULT_SIGNATURE).strip(),
    "expire_in": get_initial_expire_in(),
}

REFRESH_CONFIG = {
    "enabled": os.environ.get("AUTH_REFRESH_ENABLED", "1").strip() not in ("0", "false", "False", "no"),
    "command": "loginToken",
    "deviceId": os.environ.get("AUTH_DEVICE_ID", "nzkbjxzma10Xe398fVVf").strip(),
    "hash": os.environ.get("AUTH_HASH", "c9cd872a203a6b01c7692fb1d744e2d0").strip(),
    "platformId": get_initial_platform_id(),
    "refreshToken": os.environ.get("AUTH_REFRESH_TOKEN", DEFAULT_INFO_OBJ["refreshToken"]).strip(),
}

active_ws = None
state = {
    "ws_connected": False,
    "auth_ok": True,
    "last_error": None,
    "updated_at": None,
    "last_refresh_at": None,
    "ws_attempts": 0,
}


def apply_new_auth(info_val, signature, expire_in=None, refresh_token=None):
    info_str = normalize_info_str(info_val)
    if not info_str or not isinstance(signature, str) or not signature.strip():
        return False

    with auth_lock:
        AUTH_PAYLOAD["info"] = info_str
        AUTH_PAYLOAD["signature"] = signature.strip()
        if expire_in is not None:
            AUTH_PAYLOAD["expire_in"] = expire_in
        if isinstance(refresh_token, str) and refresh_token.strip():
            REFRESH_CONFIG["refreshToken"] = refresh_token.strip()

    state["auth_ok"] = True
    state["last_error"] = None
    state["last_refresh_at"] = int(time.time())
    set_active_ws(None)
    return True


def refresh_auth_from_upstream():
    with auth_lock:
        if not REFRESH_CONFIG.get("enabled"):
            return False
        payload = {
            "command": REFRESH_CONFIG["command"],
            "deviceId": REFRESH_CONFIG["deviceId"],
            "hash": REFRESH_CONFIG["hash"],
            "platformId": REFRESH_CONFIG["platformId"],
            "refreshToken": REFRESH_CONFIG["refreshToken"],
            "timestamp": str(int(time.time() * 1000)),
        }

    try:
        resp = requests.post(
            AUTH_API_URL,
            json=payload,
            headers={
                "Origin": ORIGIN,
                "Referer": f"{ORIGIN}/",
                "User-Agent": USER_AGENT,
                "Content-Type": "application/json",
            },
            timeout=10,
        )
        resp.raise_for_status()
        body = resp.json()
        data = body.get("data") if isinstance(body, dict) else None
        if not isinstance(data, dict):
            return False

        info_obj = data.get("info")
        if isinstance(info_obj, dict) and data.get("wsToken") and not info_obj.get("wsToken"):
            info_obj["wsToken"] = data["wsToken"]

        ok = apply_new_auth(
            info_obj,
            data.get("signature"),
            expire_in=data.get("expireIn"),
            refresh_token=data.get("refreshToken"),
        )
        if ok:
            print("[AUTH] Refreshed token from upstream successfully", flush=True)
        return ok
    except Exception as exc:
        state["last_error"] = f"refresh_failed: {str(exc)[:180]}"
        print(f"[AUTH] Refresh failed: {exc}", flush=True)
        return False


def build_auth_msg():
    with auth_lock:
        payload = {
            "info": AUTH_PAYLOAD["info"],
            "signature": AUTH_PAYLOAD["signature"],
        }
    return json.dumps([1, "MiniGame", "", "", payload], separators=(",", ":"))


def set_active_ws(ws):
    global active_ws
    with ws_lock:
        old = active_ws
        active_ws = ws
    if old is not None and old is not ws:
        try:
            old.close()
        except Exception:
            pass


def format_line(item):
    sid = item["GameSessionID"]
    d1, d2, d3 = item["Dice1"], item["Dice2"], item["Dice3"]
    total = item["DiceSum"]
    win_type = "Tài" if item["LocationIDWin"] == 2 else "Xỉu"
    return f"#{sid}: {d1}-{d2}-{d3} ({total}) -> {win_type}"


def load_data():
    if not os.path.exists(DB_FILE):
        return []
    try:
        with open(DB_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def print_existing_sessions():
    with data_lock:
        items = load_data()
    for item in reversed(items):
        print(format_line(item), flush=True)


def save_session(sid, d1, d2, d3, thoi_gian=None):
    try:
        sid, d1, d2, d3 = int(sid), int(d1), int(d2), int(d3)
    except (ValueError, TypeError):
        return False

    if sid <= 0 or any(x < 1 or x > 6 for x in (d1, d2, d3)):
        return False

    total = d1 + d2 + d3
    item = {
        "Dice1": d1,
        "Dice2": d2,
        "Dice3": d3,
        "DiceSum": total,
        "GameSessionID": sid,
        "LocationIDWin": 2 if total >= 11 else 1,
        "thoi_gian": thoi_gian or now_vn_str(),
    }

    with data_lock:
        items = load_data()
        if any(int(x.get("GameSessionID", 0)) == sid for x in items):
            return False

        items.append(item)
        items.sort(key=lambda x: int(x["GameSessionID"]), reverse=True)
        items = items[:MAX_SESSIONS]

        tmp_file = f"{DB_FILE}.tmp"
        with open(tmp_file, "w", encoding="utf-8") as f:
            json.dump(items, f, ensure_ascii=False, indent=2)
        os.replace(tmp_file, DB_FILE)

    print(format_line(item), flush=True)
    return True


def scan_payload(obj):
    if isinstance(obj, list):
        for item in obj:
            scan_payload(item)
    elif isinstance(obj, dict):
        sid = (
            obj.get("GameSessionID")
            or obj.get("sessionId")
            or obj.get("session_id")
            or obj.get("sid")
            or obj.get("phien")
        )

        dices = None
        if isinstance(obj.get("dices"), list) and len(obj["dices"]) == 3:
            dices = obj["dices"]
        elif isinstance(obj.get("dice"), list) and len(obj["dice"]) == 3:
            dices = obj["dice"]
        elif isinstance(obj.get("xuc_xac"), list) and len(obj["xuc_xac"]) == 3:
            dices = obj["xuc_xac"]
        elif all(k in obj for k in ("Dice1", "Dice2", "Dice3")):
            dices = [obj["Dice1"], obj["Dice2"], obj["Dice3"]]
        elif all(k in obj for k in ("dice1", "dice2", "dice3")):
            dices = [obj["dice1"], obj["dice2"], obj["dice3"]]
        elif all(k in obj for k in ("xuc_xac1", "xuc_xac2", "xuc_xac3")):
            dices = [obj["xuc_xac1"], obj["xuc_xac2"], obj["xuc_xac3"]]
        elif all(k in obj for k in ("d1", "d2", "d3")):
            dices = [obj["d1"], obj["d2"], obj["d3"]]

        if sid is not None and dices is not None:
            ts = obj.get("thoi_gian") or obj.get("created_at") or obj.get("time")
            save_session(sid, dices[0], dices[1], dices[2], thoi_gian=ts)

        for val in obj.values():
            if isinstance(val, (dict, list)):
                scan_payload(val)


def check_auth_error(text):
    lowered = text.lower()
    if "token không hợp lệ" in lowered or "đăng nhập lại" in lowered or "invalid token" in lowered:
        state["auth_ok"] = False
        state["last_error"] = text[:200]
        print(f"[AUTH] Token rejected by server: {text[:150]}", flush=True)


def on_open(ws):
    state["ws_connected"] = True
    state["updated_at"] = int(time.time())
    print("[WS] Connected -> sending AUTH_MSG", flush=True)
    try:
        ws.send(build_auth_msg())
    except Exception as exc:
        state["last_error"] = f"ws_send_auth: {str(exc)[:160]}"
        print(f"[WS] Send auth error: {exc}", flush=True)
        return

    cmd_payload = json.dumps(CMD_MSG, separators=(",", ":"))

    def send_cmds():
        time.sleep(0.5)
        while active_ws is ws and ws.sock and ws.sock.connected:
            try:
                ws.send(cmd_payload)
            except Exception:
                break
            for _ in range(150):
                if active_ws is not ws or not (ws.sock and ws.sock.connected):
                    return
                time.sleep(0.1)

    threading.Thread(target=send_cmds, daemon=True).start()


def on_message(ws, msg):
    text = msg.decode("utf-8", errors="replace") if isinstance(msg, bytes) else str(msg)
    state["updated_at"] = int(time.time())
    try:
        check_auth_error(text)
        scan_payload(json.loads(text))
    except Exception:
        pass


def on_error(ws, err):
    state["last_error"] = str(err)[:200]
    print(f"[WS] Error: {err}", flush=True)


def on_close(ws, code, reason):
    if active_ws is ws:
        state["ws_connected"] = False
    print(f"[WS] Closed: code={code}, reason={reason}", flush=True)


def fetch_upstream_history_once():
    if not UPSTREAM_HISTORY_URL:
        return
    try:
        r = requests.get(UPSTREAM_HISTORY_URL, timeout=10)
        r.raise_for_status()
        scan_payload(r.json())
    except Exception as exc:
        state["last_error"] = f"upstream_http: {str(exc)[:160]}"


def upstream_http_worker():
    if not UPSTREAM_HISTORY_URL:
        return
    while True:
        fetch_upstream_history_once()
        time.sleep(5)


def ws_worker():
    backoff = 3
    while True:
        state["ws_attempts"] += 1
        if not state["auth_ok"]:
            refreshed = refresh_auth_from_upstream()
            if refreshed:
                backoff = 3
                continue

        print(f"[WS] Connecting attempt #{state['ws_attempts']} -> {WS_URL}", flush=True)
        ws = websocket.WebSocketApp(
            WS_URL,
            header=[f"Origin: {ORIGIN}", f"User-Agent: {USER_AGENT}"],
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        set_active_ws(ws)
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as exc:
            state["last_error"] = f"ws_run: {str(exc)[:180]}"
            print(f"[WS] run_forever exception: {exc}", flush=True)

        with ws_lock:
            if active_ws is ws:
                state["ws_connected"] = False

        time.sleep(max(backoff, 10) if not state["auth_ok"] else backoff)
        backoff = min(backoff * 2 if backoff < 24 else 24, 24)


def _is_tai(item):
    tong = int(item.get("DiceSum", 0))
    return item.get("LocationIDWin") == 2 or tong >= 11


def _to_code(item):
    return "TAI" if _is_tai(item) else "XIU"


def _to_char(item):
    return "T" if _is_tai(item) else "X"


def format_history_item(item):
    d1, d2, d3 = int(item["Dice1"]), int(item["Dice2"]), int(item["Dice3"])
    tong = int(item.get("DiceSum", d1 + d2 + d3))
    ket_qua = "Tài" if _is_tai(item) else "Xỉu"
    return {
        "phien": str(item["GameSessionID"]),
        "xuc_xac": [d1, d2, d3],
        "xuc_xac1": d1,
        "xuc_xac2": d2,
        "xuc_xac3": d3,
        "tong": tong,
        "ket_qua": ket_qua,
        "thoi_gian": item.get("thoi_gian") or now_vn_str(),
    }


def _call_predictor(ordered_asc):
    pred = predict_next_session(list(reversed(ordered_asc)))
    raw_du_doan = str(pred.get("du_doan", "TAI")).upper()
    if "XIU" in raw_du_doan or "XỈU" in raw_du_doan:
        du_doan = "XIU"
        ti_le = float(pred.get("xac_suat_xiu", pred.get("ti_le", 50.0)))
    else:
        du_doan = "TAI"
        ti_le = float(pred.get("xac_suat_tai", pred.get("ti_le", 50.0)))
    return du_doan, round(ti_le, 1)


def build_dudoan_from_app(sessions):
    if not sessions:
        return {
            "phien": 0,
            "ket_qua": "XỈU",
            "chi_tiet": "0-0-0",
            "tong": 0,
            "phien du doan": 1,
            "du_doan": "TAI",
            "ti_le": 50.0,
            "cau": "",
        }

    ordered_asc = sorted(sessions, key=lambda x: int(x.get("GameSessionID", 0)))
    latest = ordered_asc[-1]

    sid = int(latest["GameSessionID"])
    d1, d2, d3 = int(latest["Dice1"]), int(latest["Dice2"]), int(latest["Dice3"])
    tong = int(latest.get("DiceSum", d1 + d2 + d3))
    ket_qua = "TÀI" if _is_tai(latest) else "XỈU"

    du_doan, ti_le = _call_predictor(ordered_asc)
    cau = "".join(_to_char(x) for x in ordered_asc[-15:])

    return {
        "phien": sid,
        "ket_qua": ket_qua,
        "chi_tiet": f"{d1}-{d2}-{d3}",
        "tong": tong,
        "phien du doan": sid + 1,
        "du_doan": du_doan,
        "ti_le": ti_le,
        "cau": cau,
    }


def build_thongke_from_app(sessions, limit=250):
    if not sessions:
        return {
            "tong_phien": 0,
            "dung": 0,
            "sai": 0,
            "ty_le_dung": 0.0,
            "danh_sach": [],
        }

    ordered_asc = sorted(sessions, key=lambda x: int(x.get("GameSessionID", 0)))
    subset = ordered_asc[-limit:]
    _ = calculate_statistics(subset, limit=min(limit, len(subset)))

    danh_sach_asc = []
    dung = 0
    sai = 0

    for idx in range(1, len(subset)):
        hist_before = subset[:idx]
        actual_item = subset[idx]
        pred_code, ti_le = _call_predictor(hist_before)
        actual_code = _to_code(actual_item)
        sid = int(actual_item["GameSessionID"])

        if pred_code == actual_code:
            dung += 1
            kq_str = f"{actual_code} ✅️"
        else:
            sai += 1
            kq_str = f"{actual_code} ❌"

        danh_sach_asc.append({
            "phien du doan": sid,
            "du_doan": pred_code,
            "ti_le": ti_le,
            "kết quả": kq_str,
        })

    next_pred, next_tile = _call_predictor(subset)
    next_sid = int(subset[-1]["GameSessionID"]) + 1
    danh_sach_asc.append({
        "phien du doan": next_sid,
        "du_doan": next_pred,
        "ti_le": next_tile,
        "kết quả": "Đang chờ ⏳",
    })

    evaluated = dung + sai
    tong_phien = len(danh_sach_asc)
    ty_le_dung = round((dung / evaluated) * 100.0, 1) if evaluated > 0 else 0.0

    return {
        "tong_phien": tong_phien,
        "dung": dung,
        "sai": sai,
        "ty_le_dung": ty_le_dung,
        "danh_sach": list(reversed(danh_sach_asc)),
    }


@app.route("/")
def index():
    return jsonify({
        "brand": "789club",
        "source": "e368",
        "status": "ok",
        "endpoints": ["/api/history", "/api/dudoan", "/api/thongke", "/api/health", "/api/auth"],
    })


@app.route("/api/history")
def api_history():
    try:
        limit = int(request.args.get("limit", MAX_SESSIONS))
    except ValueError:
        limit = MAX_SESSIONS
    limit = min(max(limit, 1), MAX_SESSIONS)

    with data_lock:
        items = load_data()
    return jsonify([format_history_item(x) for x in items[:limit]])


@app.route("/api/dudoan")
def api_dudoan():
    with data_lock:
        items = load_data()
    return jsonify(build_dudoan_from_app(items))


@app.route("/api/thongke")
def api_thongke():
    try:
        limit = int(request.args.get("limit", 250))
    except ValueError:
        limit = 250
    limit = min(max(limit, 1), MAX_SESSIONS)

    with data_lock:
        items = load_data()
    return jsonify(build_thongke_from_app(items, limit=limit))


@app.route("/api/health")
def api_health():
    with data_lock:
        items = load_data()
    with auth_lock:
        expire_in = AUTH_PAYLOAD.get("expire_in")
    return jsonify({
        "brand": "789club",
        "source": "e368",
        "ws_connected": state["ws_connected"],
        "ws_attempts": state["ws_attempts"],
        "auth_ok": state["auth_ok"],
        "expire_in": expire_in,
        "saved_count": len(items),
        "max_sessions": MAX_SESSIONS,
        "latest_session": format_history_item(items[0]) if items else None,
        "last_error": state["last_error"],
        "last_refresh_at": state["last_refresh_at"],
        "updated_at": state["updated_at"],
    })


@app.route("/api/auth", methods=["POST"])
def api_auth():
    body = request.get_json(silent=True) or {}
    if isinstance(body, list) and len(body) >= 5 and isinstance(body[4], dict):
        info = body[4].get("info")
        signature = body[4].get("signature")
        expire_in = None
        refresh_token = None
    elif isinstance(body, dict) and isinstance(body.get("data"), dict):
        data = body["data"]
        info = data.get("info")
        signature = data.get("signature")
        expire_in = data.get("expireIn")
        refresh_token = data.get("refreshToken")
    elif isinstance(body, dict):
        info = body.get("info")
        signature = body.get("signature")
        expire_in = body.get("expireIn") or body.get("expire_in")
        refresh_token = body.get("refreshToken")
    else:
        info = None
        signature = None
        expire_in = None
        refresh_token = None

    if not apply_new_auth(info, signature, expire_in=expire_in, refresh_token=refresh_token):
        return jsonify({"ok": False, "error": "Thiếu hoặc sai định dạng info/signature"}), 400

    return jsonify({"ok": True, "reconnecting": True})


_workers_started = False
_workers_lock = threading.Lock()


def start_background_worker():
    global _workers_started
    with _workers_lock:
        if _workers_started:
            return
        _workers_started = True
    print_existing_sessions()
    threading.Thread(target=ws_worker, daemon=True).start()
    if UPSTREAM_HISTORY_URL:
        threading.Thread(target=upstream_http_worker, daemon=True).start()


start_background_worker()


if __name__ == "__main__":
    if "flask.cli" in sys.modules:
        sys.modules["flask.cli"].show_server_banner = lambda *x: None
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, use_reloader=False)

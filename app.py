import gc
import csv
import json
import math
import os
import concurrent.futures
import threading
import time
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, render_template_string, request, send_file
from build_lookup import check_lookup_expiry, refresh_lookup_if_needed
from google.transit import gtfs_realtime_pb2
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def load_env(path: Path = Path(".env")):
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


load_env()
NTA_API_KEY = os.environ.get("NTA_API_KEY", "")
GIST_ID = os.environ.get("GIST_ID", "").strip()
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()

VEHICLE_POSITIONS_URL = "https://api.nationaltransport.ie/gtfsr/v2/Vehicles"
TRIP_UPDATES_URL = "https://api.nationaltransport.ie/gtfsr/v2/TripUpdates"
IRISH_RAIL_URL = (
    "http://api.irishrail.ie/realtime/realtime.asmx/"
    "getStationDataByNameXML?StationDesc=Maynooth"
)

LOOKUP_FILE = Path("data/maynooth_lookup.json")
EVENTS_CSV = Path("data/baseline_events.csv")
TRANSFERS_CSV = Path("data/transfer_alerts.csv")
CROWD_CSV = Path("data/crowd_reports.csv")
SUMMARY_CSV = Path("data/daily_summary.csv")

STATION_BUS_STOP_IDS = {"8260DB003917", "8260DB007779", "8260B1354601"}
CAMPUS_STOP_IDS = {"8260B1031601", "8260B1034301", "8260PB10049"}
WALK_BUFFER_MINS = 3
MIN_SAFE_TRANSFER_MINS = 5
MAX_VALID_DELAY_MINS = 45
STALE_GPS_THRESHOLD_SECONDS = 300
CACHE_TTL_SECONDS = 45
TZ = ZoneInfo("Europe/Dublin")

app = Flask(__name__)

LOOKUP_LOCK = threading.Lock()
LAST_GTFS_CHECK = 0.0

try:
    refresh_lookup_if_needed(force=False)
except Exception as exc:
    print(f"Startup GTFS refresh note: {exc}")

with LOOKUP_FILE.open("r", encoding="utf-8") as f:
    LOOKUP = json.load(f)


def maybe_refresh_gtfs(force: bool = False) -> dict:
    global LOOKUP, LAST_GTFS_CHECK
    now_ts = time.time()
    if not force and (now_ts - LAST_GTFS_CHECK < 21600):
        expired, reason = check_lookup_expiry()
        return {"refreshed": False, "reason": reason}
    LAST_GTFS_CHECK = now_ts
    res = refresh_lookup_if_needed(force=force)
    if res.get("refreshed") and LOOKUP_FILE.exists():
        with LOOKUP_FILE.open("r", encoding="utf-8") as f:
            fresh = json.load(f)
        with LOOKUP_LOCK:
            LOOKUP = fresh
        print(f"Hot-reloaded LOOKUP ({res.get('stop_times_count')} rows, end={res.get('feed_info', {}).get('feed_end_date')}).")
    return res


def build_http_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=1,
        backoff_factor=1,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


HTTP = build_http_session()
CACHE_LOCK = threading.Lock()
CSV_LOCK = threading.Lock()
CACHE = {"timestamp": 0.0, "payload": None, "cooldown_until": 0.0}
LAST_GIST_SYNC = 0.0

BOOT_TIME = datetime.now(TZ)
CROWD_TALLY: dict[str, dict[str, int]] = {}
CROWD_FULL_TIMES: dict[str, list[float]] = {}
CROWD_ARRIVED_TIMES: dict[str, list[float]] = {}
_FULL_EXPIRY_SECS = 480.0


def _crowd_tally_snapshot(key: str, now_ts: float | None = None) -> dict:
    if now_ts is None:
        now_ts = time.time()
    base = CROWD_TALLY.get(key, {"ARRIVED": 0, "GHOST": 0, "FULL": 0})
    cutoff = now_ts - _FULL_EXPIRY_SECS
    active_full = [t for t in list(CROWD_FULL_TIMES.get(key, ())) if t >= cutoff]
    active_arr = [t for t in list(CROWD_ARRIVED_TIMES.get(key, ())) if t >= cutoff]
    full_last = max(active_full) if active_full else 0.0
    arr_last = max(active_arr) if active_arr else 0.0
    exp_ts = full_last + _FULL_EXPIRY_SECS if active_full else 0.0
    return {
        "ARRIVED": int(base.get("ARRIVED", 0)),
        "GHOST": int(base.get("GHOST", 0)),
        "FULL": int(base.get("FULL", 0)),
        "FULL_ACTIVE": len(active_full),
        "FULL_EXPIRES_AT": int(exp_ts * 1000) if exp_ts else 0,
        "FULL_LAST_AT": int(full_last * 1000) if full_last else 0,
        "ARRIVED_ACTIVE": len(active_arr),
        "ARRIVED_LAST_AT": int(arr_last * 1000) if arr_last else 0,
    }
SEEN_EVENTS: set[tuple[str, str, str]] = set()
SEEN_TRANSFERS: set[tuple[str, str, str]] = set()
SEEN_EVALUATED_TRIPS: set[tuple[str, str]] = set()
SEEN_GHOST_TRIPS: set[tuple[str, str]] = set()
SEEN_DELAY_TRIPS: set[tuple[str, str]] = set()
SUMMARY_STATE: dict[tuple[str, str, str], dict] = {}


_LAST_GIST_FILE_HASHES: dict[str, str] = {}


def _gist_text_hash(text: str) -> str:
    import hashlib
    return hashlib.sha256(text.replace("\r\n", "\n").encode("utf-8")).hexdigest()


def _parse_csv_clean(text: str) -> tuple[list[str], list[list[str]]]:
    import io
    cleaned = text.lstrip("\ufeff")
    if not cleaned.strip():
        return [], []
    reader = csv.reader(io.StringIO(cleaned, newline=""))
    hdr = [h.strip() for h in next(reader, [])]
    if not hdr:
        return [], []
    width = len(hdr)
    rows = [r for r in reader if len(r) == width]
    return hdr, rows


def _dump_csv_text(hdr: list[str], rows: list[list[str]]) -> str:
    import io
    buf = io.StringIO(newline="")
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(hdr)
    writer.writerows(rows)
    return buf.getvalue()


def _merge_csv_texts(fname: str, local_text: str, remote_text: str) -> tuple[str, bool]:
    r_hdr, r_rows = _parse_csv_clean(remote_text)
    if not r_hdr:
        return local_text, False
    l_hdr, l_rows = _parse_csv_clean(local_text)
    if not l_hdr:
        return _dump_csv_text(r_hdr, r_rows), True
    if l_hdr != r_hdr:
        print(f"Gist merge skipped for {fname}: header mismatch.")
        return local_text, False

    if fname == "daily_summary.csv":
        idx_ev = l_hdr.index("total_evaluated") if "total_evaluated" in l_hdr else -1
        idx_upd = l_hdr.index("updated_at") if "updated_at" in l_hdr else -1
        merged = {}
        for row in l_rows + r_rows:
            key = (row[0].strip(), row[1].strip(), row[2].strip())
            cur = merged.get(key)
            if cur is None:
                merged[key] = row
                continue
            ev_new = int(float(row[idx_ev] or 0)) if idx_ev >= 0 else 0
            ev_cur = int(float(cur[idx_ev] or 0)) if idx_ev >= 0 else 0
            upd_new = row[idx_upd] if idx_upd >= 0 else ""
            upd_cur = cur[idx_upd] if idx_upd >= 0 else ""
            if ev_new > ev_cur or (ev_new == ev_cur and upd_new > upd_cur):
                merged[key] = row
        out_rows = sorted(merged.values(), key=lambda r: (r[0], r[1], r[2]))
    elif fname == "baseline_events.csv":
        seen = {tuple(r): r for r in l_rows + r_rows}
        out_rows = sorted(seen.values(), key=lambda r: (r[0], r[1], r[5] if len(r) > 5 else ""))
    elif fname == "transfer_alerts.csv":
        seen = {tuple(r): r for r in l_rows + r_rows}
        out_rows = sorted(seen.values(), key=lambda r: (0 if r[0].strip() else 1, r[0], r[2] if len(r) > 2 else ""))
    elif fname == "crowd_reports.csv":
        seen = {tuple(r): r for r in l_rows + r_rows}
        out_rows = sorted(seen.values(), key=lambda r: r[0])
    else:
        seen = {tuple(r): r for r in l_rows + r_rows}
        out_rows = list(seen.values())

    merged_text = _dump_csv_text(l_hdr, out_rows)
    changed = _gist_text_hash(merged_text) != _gist_text_hash(local_text)
    return merged_text, changed


def _write_text_atomic(path: Path, text: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(text, encoding="utf-8")
    os.replace(tmp_path, path)


def sync_from_gist():
    if not (GIST_ID and GITHUB_TOKEN):
        return
    try:
        headers = {
            "Authorization": f"Bearer {GITHUB_TOKEN}",
            "Accept": "application/vnd.github+json",
        }
        resp = HTTP.get(f"https://api.github.com/gists/{GIST_ID}", headers=headers, timeout=12)
        if not resp.ok:
            return
        files = resp.json().get("files", {})
        for fname in ("baseline_events.csv", "transfer_alerts.csv", "crowd_reports.csv", "daily_summary.csv"):
            fmeta = files.get(fname, {})
            if not fmeta:
                continue
            remote_content = fmeta.get("content", "")
            if fmeta.get("truncated") and fmeta.get("raw_url"):
                raw_resp = HTTP.get(fmeta["raw_url"], timeout=15)
                if raw_resp.ok:
                    remote_content = raw_resp.text
                else:
                    print(f"Gist raw fetch skipped for {fname}: HTTP {raw_resp.status_code}")
                    continue
            if not remote_content.strip():
                continue
            local_path = Path("data") / fname
            with CSV_LOCK:
                local_text = local_path.read_text(encoding="utf-8") if local_path.exists() else ""
                merged_text, changed = _merge_csv_texts(fname, local_text, remote_content)
                if changed:
                    _write_text_atomic(local_path, merged_text)
                    print(f"Merged {fname} from Gist ({len(merged_text.splitlines())} lines).")
            if _gist_text_hash(merged_text) == _gist_text_hash(remote_content):
                _LAST_GIST_FILE_HASHES[fname] = _gist_text_hash(remote_content)
    except Exception as exc:
        print(f"Gist restore note: {exc}")


def sync_to_gist(force: bool = False, only_files: list[str] | None = None):
    global LAST_GIST_SYNC
    if not (GIST_ID and GITHUB_TOKEN):
        return
    now_ts = time.time()
    is_partial = only_files is not None
    if not force and not is_partial and (now_ts - LAST_GIST_SYNC < 3600):
        return
    target_files = tuple(only_files) if is_partial else ("baseline_events.csv", "transfer_alerts.csv", "crowd_reports.csv", "daily_summary.csv")
    try:
        payload_files = {}
        pending_hashes = {}
        for fname in target_files:
            fpath = Path("data") / fname
            if not fpath.exists() or fpath.stat().st_size == 0:
                continue
            with CSV_LOCK:
                content = fpath.read_text(encoding="utf-8")
            if len(content.encode("utf-8")) > 8 * 1024 * 1024:
                print(f"Gist upload skipped for {fname}: exceeds 8 MB guard.")
                continue
            hdr, _ = _parse_csv_clean(content)
            if not hdr:
                continue
            digest = _gist_text_hash(content)
            if _LAST_GIST_FILE_HASHES.get(fname) != digest:
                payload_files[fname] = {"content": content}
                pending_hashes[fname] = digest
        if not payload_files:
            if not is_partial:
                LAST_GIST_SYNC = now_ts
            return
        headers = {
            "Authorization": f"Bearer {GITHUB_TOKEN}",
            "Accept": "application/vnd.github+json",
        }
        resp = HTTP.patch(
            f"https://api.github.com/gists/{GIST_ID}",
            headers=headers,
            json={"files": payload_files},
            timeout=12,
        )
        if not is_partial:
            LAST_GIST_SYNC = now_ts
        if resp.ok:
            _LAST_GIST_FILE_HASHES.update(pending_hashes)
        else:
            print(f"Gist backup HTTP {resp.status_code}; backing off 60 min.")
    except Exception as exc:
        if not is_partial:
            LAST_GIST_SYNC = now_ts
        print(f"Gist backup note: {exc}")


def load_initial_state():
    if CROWD_CSV.exists():
        with CROWD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                key = f"{row.get('service_date', '')}|{row.get('trip_id', '')}"
                CROWD_TALLY.setdefault(key, {"ARRIVED": 0, "GHOST": 0, "FULL": 0})
                verdict = row.get("verdict", "")
                if verdict in CROWD_TALLY[key]:
                    CROWD_TALLY[key][verdict] += 1
                    if verdict in ("FULL", "ARRIVED"):
                        raw_ts = (row.get("logged_at") or "").strip()
                        if raw_ts:
                            try:
                                dt_ts = datetime.strptime(raw_ts[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
                                target_map = CROWD_FULL_TIMES if verdict == "FULL" else CROWD_ARRIVED_TIMES
                                target_map.setdefault(key, []).append(dt_ts.timestamp())
                            except Exception:
                                pass
                elif verdict == "UNDO_ARRIVED":
                    CROWD_TALLY[key]["ARRIVED"] = max(0, CROWD_TALLY[key]["ARRIVED"] - 1)
                    if CROWD_ARRIVED_TIMES.get(key):
                        CROWD_ARRIVED_TIMES[key].pop()
                        if not CROWD_ARRIVED_TIMES[key]:
                            CROWD_ARRIVED_TIMES.pop(key, None)
                elif verdict == "UNDO_GHOST":
                    CROWD_TALLY[key]["GHOST"] = max(0, CROWD_TALLY[key]["GHOST"] - 1)
                elif verdict == "UNDO_FULL":
                    CROWD_TALLY[key]["FULL"] = max(0, CROWD_TALLY[key]["FULL"] - 1)
                    if CROWD_FULL_TIMES.get(key):
                        CROWD_FULL_TIMES[key].pop()
                        if not CROWD_FULL_TIMES[key]:
                            CROWD_FULL_TIMES.pop(key, None)
        _cutoff_boot = time.time() - _FULL_EXPIRY_SECS
        for _tmap in (CROWD_FULL_TIMES, CROWD_ARRIVED_TIMES):
            for _fk in list(_tmap.keys()):
                _kept = sorted(t for t in _tmap[_fk] if t >= _cutoff_boot)
                if _kept:
                    _tmap[_fk] = _kept
                else:
                    _tmap.pop(_fk, None)

    if EVENTS_CSV.exists():
        with EVENTS_CSV.open("r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                SEEN_EVENTS.add((
                    row.get("service_date", ""),
                    row.get("trip_id", ""),
                    row.get("alert_type", ""),
                ))

    if TRANSFERS_CSV.exists():
        with TRANSFERS_CSV.open("r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                SEEN_TRANSFERS.add((
                    row.get("logged_at", "")[:10],
                    row.get("bus_trip_id", ""),
                    row.get("train_code", ""),
                ))

    for s_date, tid, at in SEEN_EVENTS:
        if at in ("SILENT_GHOST_RISK", "OFFICIAL_CANCELED", "STALLED_GHOST_RISK", "STALE_GPS_ZOMBIE"):
            SEEN_GHOST_TRIPS.add((s_date, tid))
        elif at in ("HEAVY_DELAY", "KINEMATIC_DELAY_HIDDEN"):
            SEEN_DELAY_TRIPS.add((s_date, tid))

    if SUMMARY_CSV.exists():
        with SUMMARY_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                s_key = (
                    row.get("service_date", ""),
                    row.get("route", "Unknown"),
                    row.get("operator", "") or "Unlabeled",
                )
                raw_gtfs = str(row.get("gtfs_rt_expected", "True")).lower() == "true"
                raw_eval = int(row.get("total_evaluated", 0) or 0)
                raw_gh = int(row.get("ghost_or_cancel", 0) or 0)
                raw_dl = int(row.get("heavy_delays", 0) or 0)
                SUMMARY_STATE[s_key] = {
                    "gtfs_rt_expected": raw_gtfs,
                    "total_evaluated": raw_eval,
                    "ghost_or_cancel": raw_gh,
                    "heavy_delays": raw_dl,
                    "updated_at": (row.get("updated_at") or "").strip(),
                    "_last_sig": (raw_gtfs, raw_eval, raw_gh, raw_dl),
                    "restored_on_boot": True,
                }


sync_from_gist()
load_initial_state()


def append_csv_safe(path: Path, default_fieldnames: list[str], row: dict):
    with CSV_LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        file_exists = path.exists() and path.stat().st_size > 0
        if file_exists:
            with path.open("r", encoding="utf-8-sig", newline="") as f:
                existing_headers = next(csv.reader(f), None)
            fieldnames = existing_headers if existing_headers else default_fieldnames
        else:
            fieldnames = default_fieldnames

        filtered_row = {k: row.get(k, "") for k in fieldnames}
        with path.open("a", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
            if not file_exists:
                writer.writeheader()
            writer.writerow(filtered_row)


def flush_daily_summary(now: datetime):
    if not SUMMARY_STATE:
        return
    fieldnames = [
        "service_date", "route", "operator", "gtfs_rt_expected",
        "total_evaluated", "ghost_or_cancel", "heavy_delays",
        "clean_trips", "ghost_rate_pct", "otp_pct", "updated_at"
    ]
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    for (s_date, rt, op), st in sorted(SUMMARY_STATE.items()):
        gtfs_exp = bool(st.get("gtfs_rt_expected", True))
        total_eval = max(
            int(st.get("total_evaluated", 0)),
            int(st.get("ghost_or_cancel", 0)) + int(st.get("heavy_delays", 0)),
        )
        ghosts = int(st.get("ghost_or_cancel", 0))
        delays = int(st.get("heavy_delays", 0))
        clean = max(0, total_eval - ghosts - delays)
        ghost_pct = round((ghosts / total_eval) * 100, 1) if total_eval > 0 else 0.0
        otp_pct = round((clean / total_eval) * 100, 1) if total_eval > 0 else 0.0
        cur_sig = (gtfs_exp, total_eval, ghosts, delays)
        prev_upd = (st.get("updated_at") or "").strip()
        if prev_upd and st.get("_last_sig") == cur_sig:
            row_updated_at = prev_upd
        else:
            row_updated_at = now_str
            st["updated_at"] = row_updated_at
            st["_last_sig"] = cur_sig
        rows.append({
            "service_date": s_date,
            "route": rt,
            "operator": op,
            "gtfs_rt_expected": gtfs_exp,
            "total_evaluated": total_eval,
            "ghost_or_cancel": ghosts,
            "heavy_delays": delays,
            "clean_trips": clean,
            "ghost_rate_pct": ghost_pct,
            "otp_pct": otp_pct,
            "updated_at": row_updated_at,
        })

    with CSV_LOCK:
        SUMMARY_CSV.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = SUMMARY_CSV.with_suffix(".csv.tmp")
        with tmp_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp_path, SUMMARY_CSV)


def compute_phase2_analytics() -> dict:
    route_stats = defaultdict(lambda: {"ghosts": 0, "canceled": 0, "delays": 0, "total": 0})
    operator_stats = defaultdict(lambda: {"ghosts": 0, "canceled": 0, "delays": 0, "total": 0})
    totals = {
        "total_events": 0,
        "silent_ghosts": 0,
        "official_canceled": 0,
        "stalled_ghosts": 0,
        "late_avl_recoveries": 0,
        "heavy_delays": 0,
        "kinematic_delays": 0,
        "transfer_risks": 0,
        "crowd_total": 0,
        "crowd_confirmed_ghosts": 0,
        "crowd_gps_faults": 0,
        "crowd_verified_arrived": 0,
        "crowd_full_pass_ups": 0,
        "total_evaluated": 0,
        "clean_trips": 0,
        "ghost_rate_pct": 0.0,
        "otp_pct": 0.0,
        "undated_transfer_risks": 0,
    }
    daily_map = {}

    def _day_bucket(sd_val: str) -> dict | None:
        sd_s = (sd_val or "").strip()[:10]
        if len(sd_s) != 10 or sd_s[4] != "-" or sd_s[7] != "-":
            return None
        b = daily_map.get(sd_s)
        if b is None:
            b = {
                "ev": 0, "gh": 0, "dl": 0, "cl": 0,
                "sg": 0, "oc": 0, "st": 0, "tr": 0,
                "ct": 0, "cg": 0, "cf": 0, "ca": 0, "cu": 0,
                "routes": {}, "ops": {},
            }
            daily_map[sd_s] = b
        return b

    if EVENTS_CSV.exists():
        with EVENTS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                rt = row.get("route", "Unknown")
                op = (row.get("operator") or "").strip() or "Unlabeled (Legacy)"
                at = row.get("alert_type", "")
                db = _day_bucket(row.get("service_date", ""))
                totals["total_events"] += 1
                route_stats[rt]["total"] += 1
                operator_stats[op]["total"] += 1

                if at == "SILENT_GHOST_RISK":
                    totals["silent_ghosts"] += 1
                    if db is not None:
                        db["sg"] += 1
                    route_stats[rt]["ghosts"] += 1
                    operator_stats[op]["ghosts"] += 1
                elif at == "OFFICIAL_CANCELED":
                    totals["official_canceled"] += 1
                    if db is not None:
                        db["oc"] += 1
                    route_stats[rt]["canceled"] += 1
                    operator_stats[op]["canceled"] += 1
                elif at in ("STALLED_GHOST_RISK", "STALE_GPS_ZOMBIE"):
                    totals["stalled_ghosts"] += 1
                    if db is not None:
                        db["st"] += 1
                    route_stats[rt]["ghosts"] += 1
                    operator_stats[op]["ghosts"] += 1
                elif at == "LATE_AVL_RECOVERY":
                    totals["late_avl_recoveries"] += 1
                elif at in ("HEAVY_DELAY", "KINEMATIC_DELAY_HIDDEN"):
                    totals["heavy_delays"] += 1
                    if at == "KINEMATIC_DELAY_HIDDEN":
                        totals["kinematic_delays"] += 1
                    route_stats[rt]["delays"] += 1
                    operator_stats[op]["delays"] += 1

    if TRANSFERS_CSV.exists():
        with TRANSFERS_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                totals["transfer_risks"] += 1
                db = _day_bucket(row.get("logged_at", ""))
                if db is not None:
                    db["tr"] += 1
                else:
                    totals["undated_transfer_risks"] += 1

    if CROWD_CSV.exists():
        with CROWD_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                verdict = row.get("verdict", "")
                api_st = row.get("api_status", "")
                is_gps_fault = api_st in ("SILENT_GHOST_RISK", "SCHEDULED", "STALLED_GHOST")
                db = _day_bucket(row.get("service_date") or row.get("logged_at", ""))
                if verdict == "GHOST":
                    totals["crowd_total"] += 1
                    totals["crowd_confirmed_ghosts"] += 1
                    if db is not None:
                        db["ct"] += 1
                        db["cg"] += 1
                elif verdict == "ARRIVED":
                    totals["crowd_total"] += 1
                    if db is not None:
                        db["ct"] += 1
                    if is_gps_fault:
                        totals["crowd_gps_faults"] += 1
                        if db is not None:
                            db["cf"] += 1
                    else:
                        totals["crowd_verified_arrived"] += 1
                        if db is not None:
                            db["ca"] += 1
                elif verdict == "UNDO_GHOST":
                    totals["crowd_total"] = max(0, totals["crowd_total"] - 1)
                    totals["crowd_confirmed_ghosts"] = max(0, totals["crowd_confirmed_ghosts"] - 1)
                    if db is not None:
                        db["ct"] = max(0, db["ct"] - 1)
                        db["cg"] = max(0, db["cg"] - 1)
                elif verdict == "FULL":
                    totals["crowd_total"] += 1
                    totals["crowd_full_pass_ups"] += 1
                    if db is not None:
                        db["ct"] += 1
                        db["cu"] += 1
                elif verdict == "UNDO_ARRIVED":
                    totals["crowd_total"] = max(0, totals["crowd_total"] - 1)
                    if db is not None:
                        db["ct"] = max(0, db["ct"] - 1)
                    if is_gps_fault:
                        totals["crowd_gps_faults"] = max(0, totals["crowd_gps_faults"] - 1)
                        if db is not None:
                            db["cf"] = max(0, db["cf"] - 1)
                    else:
                        totals["crowd_verified_arrived"] = max(0, totals["crowd_verified_arrived"] - 1)
                        if db is not None:
                            db["ca"] = max(0, db["ca"] - 1)
                elif verdict == "UNDO_FULL":
                    totals["crowd_total"] = max(0, totals["crowd_total"] - 1)
                    totals["crowd_full_pass_ups"] = max(0, totals["crowd_full_pass_ups"] - 1)
                    if db is not None:
                        db["ct"] = max(0, db["ct"] - 1)
                        db["cu"] = max(0, db["cu"] - 1)

    # Preserve raw alert-row totals separately as diagnostics
    totals["raw_ghost_events"] = (
        totals["silent_ghosts"] + totals["official_canceled"] + totals["stalled_ghosts"]
    )
    totals["raw_heavy_delay_events"] = totals["heavy_delays"]

    route_eval_map = defaultdict(int)
    route_ghost_map = defaultdict(int)
    route_delay_map = defaultdict(int)
    route_clean_map = defaultdict(int)
    op_eval_map = defaultdict(int)
    op_ghost_map = defaultdict(int)
    op_delay_map = defaultdict(int)
    summary_ghost_total = 0
    summary_delay_total = 0

    for (s_date, rt, op), st in SUMMARY_STATE.items():
        gh = int(st.get("ghost_or_cancel", 0))
        dl = int(st.get("heavy_delays", 0))
        ev = max(int(st.get("total_evaluated", 0)), gh + dl)
        cl = max(0, ev - gh - dl)
        totals["total_evaluated"] += ev
        totals["clean_trips"] += cl
        summary_ghost_total += gh
        summary_delay_total += dl
        route_eval_map[rt] += ev
        route_ghost_map[rt] += gh
        route_delay_map[rt] += dl
        route_clean_map[rt] += cl
        op_eval_map[op] += ev
        op_ghost_map[op] += gh
        op_delay_map[op] += dl
        db = _day_bucket(s_date)
        if db is not None:
            db["ev"] += ev
            db["gh"] += gh
            db["dl"] += dl
            db["cl"] += cl
            r_arr = db["routes"].setdefault(rt, [0, 0, 0, 0])
            r_arr[0] += ev
            r_arr[1] += gh
            r_arr[2] += dl
            r_arr[3] += cl
            o_arr = db["ops"].setdefault(op, [0, 0, 0])
            o_arr[0] += ev
            o_arr[1] += gh
            o_arr[2] += dl

    ranked_routes = []
    for rt, r_ev in route_eval_map.items():
        if r_ev <= 0:
            continue
        r_gh = route_ghost_map[rt]
        r_dl = route_delay_map[rt]
        r_cl = route_clean_map[rt]
        ranked_routes.append({
            "route": rt,
            "ghosts": r_gh,
            "delays": r_dl,
            "total": r_ev,
            "evaluated": r_ev,
            "ghost_rate_pct": round((r_gh / r_ev) * 100, 1),
            "otp_pct": round((r_cl / r_ev) * 100, 1),
        })
    ranked_routes.sort(key=lambda x: x["evaluated"], reverse=True)

    totals["ghost_or_cancel"] = summary_ghost_total
    totals["heavy_delays"] = summary_delay_total
    combined_ev = totals["total_evaluated"]
    if combined_ev > 0:
        totals["ghost_rate_pct"] = round((summary_ghost_total / combined_ev) * 100, 1)
        totals["otp_pct"] = round((totals["clean_trips"] / combined_ev) * 100, 1)

    ranked_operators = sorted(
        [
            {
                "operator": op,
                "ghosts": op_ghost_map[op],
                "delays": op_delay_map[op],
                "total": op_ev,
            }
            for op, op_ev in op_eval_map.items()
            if op_ev > 0
        ],
        key=lambda x: x["total"],
        reverse=True,
    )

    return {
        "totals": totals,
        "routes": ranked_routes,
        "operators": ranked_operators,
        "route_map": dict(route_stats),
        "daily": dict(sorted(daily_map.items())),
    }


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def compute_kinematic_delay(
    info: dict,
    tid: str,
    fb_key: tuple[str, str],
    now: datetime,
    live_gps_coords: dict[str, tuple[float, float]],
    live_gps_coords_fallback: dict[tuple[str, str], tuple[float, float]],
) -> tuple[float | None, float | None, float]:
    bus_coords = live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key)
    stop_meta = LOOKUP.get("stops", {}).get(info["stop_id"], {})
    s_lat = stop_meta.get("stop_lat")
    s_lon = stop_meta.get("stop_lon")
    if not bus_coords or s_lat is None or s_lon is None:
        return None, None, 0.0

    b_lat, b_lon = float(bus_coords[0]), float(bus_coords[1])
    s_lat_f, s_lon_f = float(s_lat), float(s_lon)
    # Reject corrupted / Null Island (0, 0) GPS pings outside Ireland
    if not (51.0 <= b_lat <= 55.6 and -11.0 <= b_lon <= -5.0):
        return None, None, 0.0
    if not (51.0 <= s_lat_f <= 55.6 and -11.0 <= s_lon_f <= -5.0):
        return None, None, 0.0

    dist_km = haversine_km(b_lat, b_lon, s_lat_f, s_lon_f)
    if dist_km > 35.0:
        # Beyond 35 km straight-line (e.g. Ballina/Mullingar intercity runs), skip kinematic delay heuristic
        return round(dist_km, 2), None, 0.0

    # Urban approach <= 15 km at ~20 km/h (3.0 min/km); beyond 15 km blend ~50 km/h (1.2 min/km)
    if dist_km < 0.15:
        gps_eta_mins = 0.0
    elif dist_km <= 15.0:
        gps_eta_mins = max(1.0, dist_km * 3.0)
    else:
        gps_eta_mins = 45.0 + (dist_km - 15.0) * 1.2

    sched_mins_left = (info["arr_dt"] - now).total_seconds() / 60.0

    if dist_km < 0.8 or not (-5.0 <= sched_mins_left <= 45.0):
        return round(dist_km, 2), round(gps_eta_mins, 1), 0.0

    raw_hidden = max(0.0, round(gps_eta_mins - sched_mins_left, 1))
    hidden_delay = raw_hidden if raw_hidden <= 120.0 else 0.0
    return round(dist_km, 2), round(gps_eta_mins, 1), hidden_delay


def resolve_stop_delay(tu_info: dict | None, stop_id: str, stop_sequence: int | None = None) -> float:
    if not tu_info:
        return 0.0
    stop_delays = tu_info.get("stop_delays", {})
    if stop_id and stop_id in stop_delays:
        return stop_delays[stop_id]
    seq_delays = tu_info.get("seq_delays", [])
    if stop_sequence is not None and seq_delays:
        best_preceding = None
        for seq, d_min in seq_delays:
            if seq == stop_sequence:
                return d_min
            if seq < stop_sequence:
                best_preceding = d_min
            else:
                break
        if best_preceding is not None:
            return best_preceding
    first_delay = tu_info.get("first_delay")
    return first_delay if first_delay is not None else 0.0


def build_bus_diagnostic(b: dict) -> str:
    status = b.get("status", "SCHEDULED")
    mins_away = max(0, int(b.get("mins_away", 0) or 0))
    delay_mins = float(b.get("delay_mins", 0) or 0)
    dist_km = b.get("distance_km")
    gps_eta = b.get("gps_eta_mins")
    mso = max(12, int(b.get("mins_since_origin", 12) or 12))
    ta = b.get("transfer_alert")

    if status == "CANCELED":
        return "Bus company canceled this trip."
    if status == "CROWD_CONFIRMED_GHOST":
        return "Students at the stop reported this bus never showed up."
    if status == "GPS_FAULT_VERIFIED":
        return "Students confirmed this bus arrived (its GPS tracker is just off)."
    if ta:
        buf = ta.get("buffer_mins", 1)
        dest = ta.get("train_dest", "Dublin")
        return f"Bus delay leaves only {buf} min to walk to the station - you may miss the {dest} train."
    if status == "SILENT_GHOST_RISK":
        return f"No live GPS signal {mso}+ min after start time - high chance this bus won't show."
    if status == "STALE_GPS":
        return "Bus GPS hasn't moved in over 5 min - may be stuck or parked."
    if status == "STALLED_GHOST":
        return "App ETA is stuck (+45m late) - treat as a likely no-show."
    if status == "UNTRACKED_OPERATOR":
        return "This route doesn't share live GPS - go by the timetable."
    if dist_km is not None and gps_eta is not None and gps_eta >= mins_away + 5:
        return f"Timetable says {mins_away} min, but live GPS shows it {dist_km} km away (~{gps_eta} min drive)."
    if status == "HEAVY_DELAY" or delay_mins >= 8:
        dist_txt = f" ({dist_km} km away)" if dist_km is not None else ""
        return f"Running {round(delay_mins, 1)} min late in traffic{dist_txt}."
    if status == "GPS_LIVE":
        dist_txt = f"{dist_km} km away" if dist_km is not None else "on route"
        delay_txt = f"+{round(delay_mins, 1)} min late" if delay_mins > 0 else "on time"
        return f"Live GPS on ({dist_txt}, {delay_txt})."
    if b.get("trip_started"):
        mso_raw = int(b.get("mins_since_origin", 0) or 0)
        delay_txt = f" (+{round(delay_mins, 1)} min on timetable)" if delay_mins > 0 else ""
        if mso_raw > 0:
            return f"Past start time ({mso_raw} min ago) - no live GPS signal yet{delay_txt}; go by the timetable."
        return f"Due to start now - no live GPS signal yet{delay_txt}; go by the timetable."
    return "Scheduled bus - hasn't left its starting stop yet."


def parse_gtfs_time(service_date: datetime, time_str: str) -> datetime | None:
    if not time_str:
        return None
    parts = time_str.strip().split(":")
    if len(parts) != 3:
        return None
    hours, minutes, seconds = int(parts[0]), int(parts[1]), int(parts[2])
    base = datetime(service_date.year, service_date.month, service_date.day, tzinfo=TZ)
    return base + timedelta(hours=hours, minutes=minutes, seconds=seconds)


def get_active_service_ids(service_date: datetime) -> set[str]:
    date_str = service_date.strftime("%Y%m%d")
    weekday_idx = service_date.weekday()
    active = set()

    for svid, rule in LOOKUP.get("calendar", {}).items():
        if rule["start_date"] <= date_str <= rule["end_date"]:
            if rule["days"][weekday_idx] == 1:
                active.add(svid)

    for svid, exceptions in LOOKUP.get("calendar_dates", {}).items():
        for exc in exceptions:
            if exc["date"] == date_str:
                if exc["exception_type"] == "1":
                    active.add(svid)
                elif exc["exception_type"] == "2":
                    active.discard(svid)
    return active


def fetch_gtfs_rt(url: str) -> gtfs_realtime_pb2.FeedMessage:
    headers = {"x-api-key": NTA_API_KEY, "Cache-Control": "no-cache"}
    resp = HTTP.get(url, headers=headers, timeout=(10, 25))
    resp.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(resp.content)
    return feed


def fetch_trains(now: datetime) -> list[dict]:
    resp = HTTP.get(IRISH_RAIL_URL, timeout=(10, 20))
    resp.raise_for_status()
    root = ET.fromstring(resp.text)
    ns = {"ir": "http://api.irishrail.ie/realtime/"}
    trains = []

    for tr in root.findall("ir:objStationData", ns):
        loc_type = tr.findtext("ir:LocationType", default="", namespaces=ns).strip()
        exp_depart = tr.findtext("ir:Expdepart", default="00:00", namespaces=ns).strip()
        if loc_type == "D" or exp_depart == "00:00":
            continue

        dest = tr.findtext("ir:Destination", default="Unknown", namespaces=ns).strip()
        train_code = tr.findtext("ir:Traincode", default="", namespaces=ns).strip()
        late_mins = int(tr.findtext("ir:Late", default="0", namespaces=ns) or 0)
        due_in = int(tr.findtext("ir:Duein", default="0", namespaces=ns) or 0)

        hh, mm = map(int, exp_depart.split(":"))
        dep_dt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if dep_dt < now - timedelta(hours=2):
            dep_dt += timedelta(days=1)

        trains.append({
            "train_code": train_code,
            "destination": dest,
            "exp_depart": exp_depart,
            "exp_depart_dt": dep_dt,
            "due_in": due_in,
            "late_mins": late_mins,
        })

    trains.sort(key=lambda x: x["due_in"])
    return trains


WARMING_IN_PROGRESS = False


WARMING_IN_PROGRESS = False


def _warm_cache_background():
    global WARMING_IN_PROGRESS
    try:
        get_live_snapshot(force_refresh=True)
    except Exception as exc:
        CACHE["last_error"] = f"{type(exc).__name__}: {exc}"
        print(f"Background warmup error: {CACHE['last_error']}")
    finally:
        WARMING_IN_PROGRESS = False


def get_live_snapshot(force_refresh: bool = False) -> dict:
    global WARMING_IN_PROGRESS
    now_ts = time.time()
    if not force_refresh and CACHE["payload"] and (now_ts - CACHE["timestamp"] < CACHE_TTL_SECONDS):
        return CACHE["payload"]

    if not force_refresh and CACHE["payload"] is None:
        if not WARMING_IN_PROGRESS and not CACHE_LOCK.locked():
            WARMING_IN_PROGRESS = True
            threading.Thread(target=_warm_cache_background, daemon=True).start()
        last_err = CACHE.get("last_error")
        warn_msg = (
            f"Retrying live TFI & Irish Rail feeds ({last_err})..."
            if last_err
            else "Warming live TFI GTFS-RT & Irish Rail feeds -- updating automatically in a few seconds..."
        )
        return {
            "updated_at": datetime.now(TZ).strftime("%H:%M:%S"),
            "warming_up": True,
            "warning": warn_msg,
            "trains": [],
            "buses": [],
            "stops": LOOKUP.get("stops", {}),
            "analytics": compute_phase2_analytics(),
            "stats": {"active_gps_national": 0, "ghost_or_cancel": 0, "transfer_risks": 0},
        }

    acquired = CACHE_LOCK.acquire(blocking=False)
    if not acquired:
        if CACHE["payload"]:
            return CACHE["payload"]
        return {
            "updated_at": datetime.now(TZ).strftime("%H:%M:%S"),
            "warming_up": True,
            "warning": "Refreshing live TFI GTFS-RT & Irish Rail feeds -- updating automatically...",
            "trains": [],
            "buses": [],
            "stops": LOOKUP.get("stops", {}),
            "analytics": compute_phase2_analytics(),
            "stats": {"active_gps_national": 0, "ghost_or_cancel": 0, "transfer_risks": 0},
        }

    try:
        now_ts = time.time()
        if not force_refresh and CACHE["payload"] and (now_ts - CACHE["timestamp"] < CACHE_TTL_SECONDS):
            return CACHE["payload"]

        if now_ts < CACHE["cooldown_until"]:
            wait_secs = int(CACHE["cooldown_until"] - now_ts)
            if CACHE["payload"]:
                stale = dict(CACHE["payload"])
                stale["warning"] = f"NTA rate-limit cooldown ({wait_secs}s left) • showing cached snapshot"
                return stale
            return {
                "updated_at": datetime.now(TZ).strftime("%H:%M:%S"),
                "warning": f"NTA API cooling down after rate limit • retrying in {wait_secs}s",
                "trains": [],
                "buses": [],
                "analytics": compute_phase2_analytics(),
                "stats": {"active_gps_national": 0, "ghost_or_cancel": 0, "transfer_risks": 0},
            }

        now = datetime.now(TZ)
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                fut_vp = pool.submit(fetch_gtfs_rt, VEHICLE_POSITIONS_URL)
                fut_tu = pool.submit(fetch_gtfs_rt, TRIP_UPDATES_URL)
                fut_tr = pool.submit(fetch_trains, now)
                vp_feed = fut_vp.result()
                tu_feed = fut_tu.result()
                try:
                    trains = fut_tr.result()
                except Exception:
                    trains = []
        except requests.exceptions.RequestException as exc:
            CACHE["last_error"] = f"{type(exc).__name__}: {exc}"
            if not isinstance(exc, requests.exceptions.HTTPError):
                if CACHE["payload"]:
                    stale = dict(CACHE["payload"])
                    stale["warning"] = f"Upstream TFI feed delay ({type(exc).__name__}) -- showing cached snapshot"
                    return stale
                return {
                    "updated_at": now.strftime("%H:%M:%S"),
                    "warming_up": True,
                    "warning": f"Upstream TFI feed timeout ({type(exc).__name__}) -- retrying automatically...",
                    "trains": [],
                    "buses": [],
                    "stops": LOOKUP.get("stops", {}),
                    "analytics": compute_phase2_analytics(),
                    "stats": {"active_gps_national": 0, "ghost_or_cancel": 0, "transfer_risks": 0},
                }
            status_code = exc.response.status_code if exc.response is not None else 0
            retry_after = 65
            if status_code == 429 and exc.response is not None:
                raw_ra = exc.response.headers.get("Retry-After", "")
                if raw_ra.isdigit():
                    retry_after = max(30, int(raw_ra) + 5)
            CACHE["cooldown_until"] = time.time() + retry_after
            if CACHE["payload"]:
                stale = dict(CACHE["payload"])
                stale["warning"] = f"NTA rate limit (HTTP {status_code}) - paused for {retry_after}s"
                return stale
            return {
                "updated_at": now.strftime("%H:%M:%S"),
                "warning": f"NTA rate limit (HTTP {status_code}) - cooling down for {retry_after}s",
                "trains": [],
                "buses": [],
                "analytics": compute_phase2_analytics(),
                "stats": {"active_gps_national": 0, "ghost_or_cancel": 0, "transfer_risks": 0},
            }

        today_services = get_active_service_ids(now)
        yesterday = now - timedelta(days=1)
        yesterday_services = get_active_service_ids(yesterday)

        live_gps_trips = set()
        live_gps_fallback = set()
        stale_gps_trips = set()
        stale_gps_fallback = set()
        live_gps_routes = set()
        live_gps_coords: dict[str, tuple[float, float]] = {}
        live_gps_bearings = {}
        live_gps_coords_fallback: dict[tuple[str, str], tuple[float, float]] = {}
        live_gps_bearings_fallback = {}
        feed_ts = int(vp_feed.header.timestamp) if vp_feed.header.HasField("timestamp") else int(now_ts)

        for entity in vp_feed.entity:
            if not entity.HasField("vehicle"):
                continue
            veh = entity.vehicle
            t = veh.trip
            if t.route_id:
                live_gps_routes.add(t.route_id)

            ping_ts = int(veh.timestamp) if (veh.HasField("timestamp") and veh.timestamp > 0) else feed_ts
            is_stale = (ping_ts > 0) and ((now_ts - ping_ts) > STALE_GPS_THRESHOLD_SECONDS)

            if is_stale:
                if t.trip_id:
                    stale_gps_trips.add(t.trip_id)
                if t.route_id and t.start_time:
                    stale_gps_fallback.add((t.route_id, t.start_time))
                continue

            coords = None
            bearing = None
            if veh.HasField("position"):
                lat = float(veh.position.latitude)
                lon = float(veh.position.longitude)
                if lat != 0.0 or lon != 0.0:
                    coords = (lat, lon)
                try:
                    if veh.position.HasField("bearing"):
                        b_val = float(veh.position.bearing)
                        if 0.0 <= b_val <= 360.0:
                            bearing = round(b_val, 1)
                except (ValueError, AttributeError):
                    pass
            if t.trip_id:
                live_gps_trips.add(t.trip_id)
                if coords:
                    live_gps_coords[t.trip_id] = coords
                if bearing is not None:
                    live_gps_bearings[t.trip_id] = bearing
            if t.route_id and t.start_time:
                fb = (t.route_id, t.start_time)
                live_gps_fallback.add(fb)
                if coords:
                    live_gps_coords_fallback[fb] = coords
                if bearing is not None:
                    live_gps_bearings_fallback[fb] = bearing

        trip_updates = {}
        trip_updates_fallback = {}
        for entity in tu_feed.entity:
            if not entity.HasField("trip_update"):
                continue
            tu = entity.trip_update
            t = tu.trip
            rel = gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship.Name(
                t.schedule_relationship
            )
            first_delay = None
            stop_delays = {}
            seq_delays = []
            for stu in tu.stop_time_update:
                d_sec = None
                if stu.HasField("arrival") and stu.arrival.HasField("delay"):
                    d_sec = stu.arrival.delay
                elif stu.HasField("departure") and stu.departure.HasField("delay"):
                    d_sec = stu.departure.delay
                if d_sec is not None:
                    d_min = round(d_sec / 60, 1)
                    if first_delay is None:
                        first_delay = d_min
                    if stu.stop_id:
                        stop_delays[stu.stop_id] = d_min
                    if stu.HasField("stop_sequence"):
                        seq_delays.append((int(stu.stop_sequence), d_min))

            seq_delays.sort(key=lambda x: x[0])
            payload = {
                "status": rel,
                "first_delay": first_delay,
                "stop_delays": stop_delays,
                "seq_delays": seq_delays,
            }
            if t.trip_id:
                trip_updates[t.trip_id] = payload
            if t.route_id and t.start_time:
                trip_updates_fallback[(t.route_id, t.start_time)] = payload

        # trains already fetched concurrently above

        # 1. Background Phase 2 Logging (Trip-level ghosts + Dedicated Station-stop transfers)
        active_window_trips = {}
        station_stop_visits = []
        seen_station_visit = set()

        for item in LOOKUP["maynooth_stop_times"]:
            svid = item["service_id"]
            if svid in today_services:
                s_date = now
            elif now.hour < 4 and svid in yesterday_services:
                s_date = yesterday
            else:
                continue

            origin_dt = parse_gtfs_time(s_date, item["origin_departure_time"])
            arr_dt = parse_gtfs_time(s_date, item["arrival_time"])
            if not origin_dt or not arr_dt:
                continue

            s_date_str = s_date.strftime("%Y-%m-%d")
            tid = item["trip_id"]
            enriched = {
                **item,
                "service_date": s_date_str,
                "origin_dt": origin_dt,
                "arr_dt": arr_dt,
            }

            if tid not in active_window_trips or arr_dt < active_window_trips[tid]["arr_dt"]:
                active_window_trips[tid] = enriched

            if (
                item["stop_id"] in STATION_BUS_STOP_IDS
                and item.get("stop_role") != "ORIGIN"
                and item.get("drop_off_type", "0") != "1"
            ):
                sv_key = (s_date_str, tid, item["stop_id"])
                if sv_key not in seen_station_visit:
                    seen_station_visit.add(sv_key)
                    station_stop_visits.append(enriched)

        for info in station_stop_visits:
            tid = info["trip_id"]
            fb_key = (info["route_id"], info["origin_departure_time"])
            tu_info = trip_updates.get(tid) or trip_updates_fallback.get(fb_key)
            api_delay_mins = resolve_stop_delay(tu_info, info["stop_id"], info.get("stop_sequence"))
            _, _, kin_delay_mins = compute_kinematic_delay(
                info, tid, fb_key, now, live_gps_coords, live_gps_coords_fallback
            )
            is_zombie = api_delay_mins > MAX_VALID_DELAY_MINS
            delay_mins = api_delay_mins if is_zombie else max(api_delay_mins, kin_delay_mins)
            pred_arr_dt = info["arr_dt"] + timedelta(minutes=delay_mins)

            if (
                not is_zombie
                and delay_mins >= 2
                and -2 <= (pred_arr_dt - now).total_seconds() / 60.0 <= 45
            ):
                for tr in trains:
                    sched_buf = (tr["exp_depart_dt"] - info["arr_dt"]).total_seconds() / 60.0 - WALK_BUFFER_MINS
                    live_buf = (tr["exp_depart_dt"] - pred_arr_dt).total_seconds() / 60.0 - WALK_BUFFER_MINS
                    if sched_buf >= 3 and -5 <= live_buf < MIN_SAFE_TRANSFER_MINS:
                        t_key = (info["service_date"], tid, tr["train_code"])
                        if t_key not in SEEN_TRANSFERS:
                            SEEN_TRANSFERS.add(t_key)
                            append_csv_safe(
                                TRANSFERS_CSV,
                                [
                                    "logged_at", "route", "bus_trip_id", "bus_sched_arr",
                                    "bus_delay_mins", "train_dest", "train_code",
                                    "train_exp_dep", "live_buffer_mins"
                                ],
                                {
                                    "logged_at": now.strftime("%Y-%m-%d %H:%M:%S"),
                                    "route": info["route_short_name"],
                                    "bus_trip_id": tid,
                                    "bus_sched_arr": info["arrival_time"],
                                    "bus_delay_mins": delay_mins,
                                    "train_dest": tr["destination"],
                                    "train_code": tr["train_code"],
                                    "train_exp_dep": tr["exp_depart"],
                                    "live_buffer_mins": round(live_buf, 1),
                                },
                            )

        summary_dirty = False
        for tid, info in active_window_trips.items():
            mins_since_origin = (now - info["origin_dt"]).total_seconds() / 60.0
            mins_until_stop = (info["arr_dt"] - now).total_seconds() / 60.0
            fb_key = (info["route_id"], info["origin_departure_time"])

            tu_info = trip_updates.get(tid) or trip_updates_fallback.get(fb_key)
            has_gps = (tid in live_gps_trips) or (fb_key in live_gps_fallback)
            is_stale_gps = ((tid in stale_gps_trips) or (fb_key in stale_gps_fallback)) and not has_gps
            is_stale_gps = ((tid in stale_gps_trips) or (fb_key in stale_gps_fallback)) and not has_gps
            delay_mins = resolve_stop_delay(tu_info, info["stop_id"], info.get("stop_sequence"))
            is_zombie = delay_mins > MAX_VALID_DELAY_MINS

            if has_gps and (info["service_date"], tid, "SILENT_GHOST_RISK") in SEEN_EVENTS:
                rec_key = (info["service_date"], tid, "LATE_AVL_RECOVERY")
                if rec_key not in SEEN_EVENTS:
                    SEEN_EVENTS.add(rec_key)
                    append_csv_safe(
                        EVENTS_CSV,
                        [
                            "logged_at", "service_date", "route", "operator", "headsign",
                            "trip_id", "alert_type", "origin_dep", "sched_maynooth_arr",
                            "delay_mins", "has_gps", "stop_name", "stop_role"
                        ],
                        {
                            "logged_at": now.strftime("%Y-%m-%d %H:%M:%S"),
                            "service_date": info["service_date"],
                            "route": info["route_short_name"],
                            "operator": info.get("agency_name", ""),
                            "headsign": info["headsign"],
                            "trip_id": tid,
                            "alert_type": "LATE_AVL_RECOVERY",
                            "origin_dep": info["origin_departure_time"],
                            "sched_maynooth_arr": info["arrival_time"],
                            "delay_mins": delay_mins,
                            "has_gps": True,
                            "stop_name": info["stop_name"],
                            "stop_role": info.get("stop_role", ""),
                        },
                    )

            if mins_since_origin < 10 or mins_until_stop < -10:
                continue

            is_rt_tracked = bool(info.get("gtfs_rt_expected", True)) or (info["route_id"] in live_gps_routes)
            s_key = (
                info["service_date"],
                info["route_short_name"],
                (info.get("agency_name") or "").strip() or "Unlabeled",
            )
            bucket = SUMMARY_STATE.setdefault(
                s_key,
                {
                    "gtfs_rt_expected": is_rt_tracked,
                    "total_evaluated": 0,
                    "ghost_or_cancel": 0,
                    "heavy_delays": 0,
                    "restored_on_boot": False,
                },
            )
            ev_trip_key = (info["service_date"], tid)
            if ev_trip_key not in SEEN_EVALUATED_TRIPS:
                SEEN_EVALUATED_TRIPS.add(ev_trip_key)
                if not bucket.get("restored_on_boot") or info["arr_dt"] > BOOT_TIME:
                    bucket["total_evaluated"] += 1
                    summary_dirty = True
            alert_type = None
            if tu_info and tu_info["status"] == "CANCELED":
                alert_type = "OFFICIAL_CANCELED"
            elif is_zombie:
                alert_type = "STALLED_GHOST_RISK"
            elif is_stale_gps:
                alert_type = "STALE_GPS_ZOMBIE"
            elif not has_gps and tu_info is None:
                if is_rt_tracked:
                    alert_type = "SILENT_GHOST_RISK"
            elif 10 <= delay_mins <= 180:
                alert_type = "HEAVY_DELAY"
            elif delay_mins <= 180:
                _, _, kin_delay_mins = compute_kinematic_delay(
                    info, tid, fb_key, now, live_gps_coords, live_gps_coords_fallback
                )
                if 10 <= kin_delay_mins <= 120 and delay_mins < 5:
                    alert_type = "KINEMATIC_DELAY_HIDDEN"
                    delay_mins = kin_delay_mins

            if alert_type:
                e_key = (info["service_date"], tid, alert_type)
                if e_key not in SEEN_EVENTS:
                    SEEN_EVENTS.add(e_key)
                    trip_pair = (info["service_date"], tid)
                    if alert_type in ("SILENT_GHOST_RISK", "OFFICIAL_CANCELED", "STALLED_GHOST_RISK", "STALE_GPS_ZOMBIE"):
                        if trip_pair not in SEEN_GHOST_TRIPS:
                            SEEN_GHOST_TRIPS.add(trip_pair)
                            bucket["ghost_or_cancel"] += 1
                            if trip_pair in SEEN_DELAY_TRIPS:
                                SEEN_DELAY_TRIPS.discard(trip_pair)
                                if bucket.get("heavy_delays", 0) > 0:
                                    bucket["heavy_delays"] -= 1
                            summary_dirty = True
                    elif alert_type in ("HEAVY_DELAY", "KINEMATIC_DELAY_HIDDEN"):
                        if trip_pair not in SEEN_DELAY_TRIPS and trip_pair not in SEEN_GHOST_TRIPS:
                            SEEN_DELAY_TRIPS.add(trip_pair)
                            bucket["heavy_delays"] += 1
                            summary_dirty = True
                    append_csv_safe(
                        EVENTS_CSV,
                        [
                            "logged_at", "service_date", "route", "operator", "headsign",
                            "trip_id", "alert_type", "origin_dep", "sched_maynooth_arr",
                            "delay_mins", "has_gps", "stop_name", "stop_role"
                        ],
                        {
                            "logged_at": now.strftime("%Y-%m-%d %H:%M:%S"),
                            "service_date": info["service_date"],
                            "route": info["route_short_name"],
                            "operator": info.get("agency_name", ""),
                            "headsign": info["headsign"],
                            "trip_id": tid,
                            "alert_type": alert_type,
                            "origin_dep": info["origin_departure_time"],
                            "sched_maynooth_arr": info["arrival_time"],
                            "delay_mins": delay_mins,
                            "has_gps": has_gps,
                            "stop_name": info["stop_name"],
                            "stop_role": info.get("stop_role", ""),
                        },
                    )

        if summary_dirty:
            flush_daily_summary(now)

        # 2. Build Phase 3 UI Cards
        analytics = compute_phase2_analytics()
        route_map = analytics["route_map"]

        upcoming_buses = []
        seen_trip_stop = set()

        for item in LOOKUP["maynooth_stop_times"]:
            svid = item["service_id"]
            if svid in today_services:
                s_date = now
            elif now.hour < 4 and svid in yesterday_services:
                s_date = yesterday
            else:
                continue

            origin_dt = parse_gtfs_time(s_date, item["origin_departure_time"])
            arr_dt = parse_gtfs_time(s_date, item["arrival_time"])
            if not origin_dt or not arr_dt:
                continue

            tid = item["trip_id"]
            fb_key = (item["route_id"], item["origin_departure_time"])
            tu_info = trip_updates.get(tid) or trip_updates_fallback.get(fb_key)
            has_gps = (tid in live_gps_trips) or (fb_key in live_gps_fallback)
            is_stale_gps = ((tid in stale_gps_trips) or (fb_key in stale_gps_fallback)) and not has_gps
            bus_coords = live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key)
            stop_meta = LOOKUP.get("stops", {}).get(item["stop_id"], {})
            s_lat = stop_meta.get("stop_lat")
            s_lon = stop_meta.get("stop_lon")
            distance_km = None
            gps_eta_mins = None
            if bus_coords and s_lat is not None and s_lon is not None:
                distance_km = round(haversine_km(bus_coords[0], bus_coords[1], float(s_lat), float(s_lon)), 2)
                gps_eta_mins = 0 if distance_km < 0.15 else max(1, round(distance_km * 3.0))

            delay_mins = resolve_stop_delay(tu_info, item["stop_id"], item.get("stop_sequence"))
            is_zombie = delay_mins > MAX_VALID_DELAY_MINS
            pred_arr_dt = arr_dt if is_zombie else arr_dt + timedelta(minutes=delay_mins)
            mins_away = round((pred_arr_dt - now).total_seconds() / 60.0)

            if mins_away < -4 or mins_away > 75:
                continue

            dedup_key = (tid, item["stop_id"])
            if dedup_key in seen_trip_stop:
                continue
            seen_trip_stop.add(dedup_key)

            is_rt_tracked = bool(item.get("gtfs_rt_expected", True)) or (item["route_id"] in live_gps_routes)
            mins_since_origin = (now - origin_dt).total_seconds() / 60.0
            if tu_info and tu_info["status"] == "CANCELED":
                status = "CANCELED"
            elif is_zombie:
                status = "STALLED_GHOST"
            elif is_stale_gps:
                status = "STALE_GPS"
            elif not has_gps and tu_info is None and not is_rt_tracked:
                status = "UNTRACKED_OPERATOR"
            elif not has_gps and tu_info is None and mins_since_origin >= 10:
                status = "SILENT_GHOST_RISK"
            elif delay_mins >= 8:
                status = "HEAVY_DELAY"
            elif has_gps:
                status = "GPS_LIVE"
            else:
                status = "SCHEDULED"

            transfer_alert = None
            if (
                item["stop_id"] in STATION_BUS_STOP_IDS
                and item.get("stop_role") != "ORIGIN"
                and item.get("drop_off_type", "0") != "1"
                and status not in ("CANCELED", "STALLED_GHOST")
            ):
                for idx, tr in enumerate(trains):
                    sched_buf = (tr["exp_depart_dt"] - arr_dt).total_seconds() / 60.0 - WALK_BUFFER_MINS
                    live_buf = (tr["exp_depart_dt"] - pred_arr_dt).total_seconds() / 60.0 - WALK_BUFFER_MINS
                    if sched_buf >= 3 and -4 <= live_buf < MIN_SAFE_TRANSFER_MINS:
                        next_tr = next(
                            (t2 for t2 in trains[idx + 1 :] if t2["exp_depart_dt"] > tr["exp_depart_dt"]),
                            None,
                        )
                        transfer_alert = {
                            "train_dest": tr["destination"],
                            "train_dep": tr["exp_depart"],
                            "buffer_mins": round(live_buf, 1),
                            "backup_train": (
                                f"Next train to {next_tr['destination']} departs at {next_tr['exp_depart']}"
                                if next_tr
                                else None
                            ),
                        }
                        break

            stop_zone = (
                "station"
                if item["stop_id"] in STATION_BUS_STOP_IDS
                else ("campus" if item["stop_id"] in CAMPUS_STOP_IDS else "town")
            )

            s_date_str = s_date.strftime("%Y-%m-%d")
            tally = _crowd_tally_snapshot(f"{s_date_str}|{tid}")
            rt = item["route_short_name"]
            r_hist = route_map.get(rt, {"ghosts": 0, "canceled": 0, "delays": 0})

            upcoming_buses.append({
                "trip_id": tid,
                "service_date": s_date_str,
                "route": rt,
                "operator": item.get("agency_name", "") or "TFI Operator",
                "is_rt_tracked": is_rt_tracked,
                "headsign": item["headsign"],
                "stop_id": item["stop_id"],
                "stop_name": item["stop_name"],
                "stop_zone": stop_zone,
                "stop_role": item.get("stop_role", ""),
                "maynooth_flow": item.get("maynooth_flow", "THROUGH"),
                "pickup_type": item.get("pickup_type", "0"),
                "drop_off_type": item.get("drop_off_type", "0"),
                "sched_time": item["arrival_time"][:5],
                "pred_time": pred_arr_dt.strftime("%H:%M"),
                "mins_away": mins_away,
                "delay_mins": delay_mins,
                "has_gps": has_gps,
                "distance_km": distance_km,
                "gps_eta_mins": gps_eta_mins,
                "bus_lat": round((live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key))[0], 6) if (live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key)) else None,
                "bus_lon": round((live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key))[1], 6) if (live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key)) else None,
                "bus_bearing": _resolve_bus_bearing(tid, live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key), live_gps_bearings[tid] if tid in live_gps_bearings else live_gps_bearings_fallback.get(fb_key)),
                "bus_shape_dist_km": _compute_shape_dist_km(tid, live_gps_coords.get(tid) or live_gps_coords_fallback.get(fb_key)),
                "mins_since_origin": max(0, int(round(mins_since_origin))),
                "trip_started": mins_since_origin >= 0,
                "status": status,
                "transfer_alert": transfer_alert,
                "crowd": dict(tally),
                "history": {
                    "ghosts": r_hist["ghosts"] + r_hist["canceled"],
                    "delays": r_hist["delays"],
                },
                "backup_bus": None,
            })

        upcoming_buses.sort(key=lambda x: x["mins_away"])

        for i, bus in enumerate(upcoming_buses):
            if bus["status"] in ("CANCELED", "SILENT_GHOST_RISK", "STALLED_GHOST", "STALE_GPS"):
                backup = next(
                    (
                        b2
                        for b2 in upcoming_buses[i + 1 :]
                        if b2["route"] == bus["route"]
                        and b2["stop_id"] == bus["stop_id"]
                        and b2["status"] not in ("CANCELED", "SILENT_GHOST_RISK", "STALLED_GHOST", "STALE_GPS")
                    ),
                    None,
                )
                if backup:
                    bus["backup_bus"] = f"Next {backup['route']} arrives at {backup['pred_time']} (in {backup['mins_away']} min)"

        serializable_trains = [
            {k: v for k, v in tr.items() if k != "exp_depart_dt"} for tr in trains[:6]
        ]

        result = {
            "updated_at": now.strftime("%H:%M:%S"),
            "service_date": now.strftime("%Y-%m-%d"),
            "warning": None,
            "trains": serializable_trains,
            "crowd_tallies": {k: _crowd_tally_snapshot(k) for k in CROWD_TALLY},
            "buses": [{**b, "diagnostic": build_bus_diagnostic(b)} for b in upcoming_buses[:40]],
            "stops": LOOKUP.get("stops", {}),
            "analytics": analytics,
            "stats": {
                "active_gps_national": len(live_gps_trips),
                "ghost_or_cancel": sum(
                    1 for b in upcoming_buses if b["status"] in ("CANCELED", "SILENT_GHOST_RISK", "STALLED_GHOST", "STALE_GPS")
                ),
                "transfer_risks": sum(1 for b in upcoming_buses if b["transfer_alert"]),
            },
        }
        CACHE["timestamp"] = time.time()
        CACHE["payload"] = result
        del vp_feed, tu_feed
        gc.collect()
        return result
    finally:
        if CACHE_LOCK.locked():
            CACHE_LOCK.release()


def background_logger_worker():
    time.sleep(1)
    while True:
        try:
            get_live_snapshot(force_refresh=True)
        except Exception as exc:
            print(f"[{datetime.now(TZ).strftime('%H:%M:%S')}] Background poll note: {exc}")
        sync_to_gist(force=False)
        time.sleep(90)


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'><rect width='32' height='32' rx='8' fill='%230284c7'/><text x='16' y='22' font-size='16' font-family='sans-serif' font-weight='bold' fill='white' text-anchor='middle'>CG</text></svg>">
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Maynooth Connection Guard</title>
  <style>
    :root {
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #f8fafc; --muted: #a8b8cd;
      --green: #22c55e; --amber: #f59e0b; --red: #ef4444; --blue: #38bdf8;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { background: var(--bg); color: var(--text); padding: 14px; max-width: 680px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }
    h1 { font-size: 1.2rem; font-weight: 700; }
    .sub { font-size: 0.78rem; color: var(--muted); }
    .warn-banner {
      background: rgba(245,158,11,0.18); border: 1px solid rgba(245,158,11,0.45);
      color: #fde68a; padding: 8px 12px; border-radius: 8px; font-size: 0.8rem; margin-bottom: 12px; display: none;
    }
    .pill-bar { display: flex; gap: 8px; margin-bottom: 14px; overflow-x: auto; padding-bottom: 2px; }
    .pill {
      background: var(--card); border: 1px solid var(--border); color: var(--text);
      padding: 6px 12px; border-radius: 999px; font-size: 0.82rem; cursor: pointer; white-space: nowrap;
    }
    .pill.active { background: var(--blue); color: #0f172a; font-weight: 700; border-color: var(--blue); }
    .section-title { font-size: 0.9rem; font-weight: 700; text-transform: none; letter-spacing: -0.01em; color: #cbd5e1; margin: 16px 0 8px; }
    .train-strip { display: grid; grid-template-columns: repeat(auto-fill, minmax(225px, 1fr)); gap: 8px; margin-bottom: 14px; }
    .train-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 10px; }
    .train-dest { font-weight: 700; font-size: 0.92rem; }
    .train-meta { font-size: 0.8rem; color: var(--muted); margin-top: 4px; }
    .bus-card {
      background: var(--card); border: 1px solid var(--border); border-radius: 12px;
      padding: 12px; margin-bottom: 10px;
    }
    .bus-top { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .route-badge {
      background: #0284c7; color: white; font-weight: 800; font-size: 0.95rem;
      padding: 4px 10px; border-radius: 8px; min-width: 52px; text-align: center;
    }
    .map-card {
      background: var(--card); border: 1px solid var(--border); border-radius: 14px;
      padding: 12px; margin-bottom: 14px;
    }
    .map-header {
      display: flex; justify-content: space-between; align-items: center;
      gap: 8px; margin-bottom: 8px; flex-wrap: wrap;
    }
    .map-title { font-weight: 700; font-size: 0.92rem; }
    .map-controls { display: flex; gap: 6px; align-items: center; }
    .map-btn {
      background: rgba(148,163,184,0.14); color: var(--text); border: 1px solid var(--border);
      border-radius: 8px; padding: 4px 9px; font-size: 0.74rem; font-weight: 600; cursor: pointer;
    }
    #commuteMap { height: 265px; width: 100%; border-radius: 10px; z-index: 1; background: #0b1220; }
    .bus-pin {
      color: #fff; font-weight: 800; font-size: 11px; padding: 3px 7px; border-radius: 999px;
      border: 2px solid #0f172a; box-shadow: 0 2px 6px rgba(0,0,0,0.45); white-space: nowrap;
      text-align: center;
    }
    .stop-pin {
      background: #1e293b; color: #38bdf8; font-weight: 700; font-size: 10px;
      padding: 2px 6px; border-radius: 6px; border: 1.5px solid #38bdf8; white-space: nowrap;
    }
    .diag-box {
      margin-top: 8px; padding: 7px 10px; border-radius: 8px; font-size: 0.8rem; line-height: 1.35;
      background: rgba(15,23,42,0.65); border-left: 3px solid #38bdf8; color: #e2e8f0;
    }
    .diag-box.diag-warn { border-left-color: var(--amber); background: rgba(245,158,11,0.10); }
    .diag-box.diag-bad { border-left-color: var(--red); background: rgba(239,68,68,0.12); }
    .bus-card.card-highlight {
      border-color: #38bdf8 !important; box-shadow: 0 0 0 2px rgba(56,189,248,0.35);
    }
    body, button, input, select, textarea { font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; -webkit-font-smoothing: antialiased; }
    .eta-mins, .eta-clock, .kpi-val, .route-badge { font-family: 'Plus Jakarta Sans', sans-serif; font-variant-numeric: tabular-nums; letter-spacing: -0.01em; }
    .pill-bar { scrollbar-width: none; -ms-overflow-style: none; }
    .pill-bar::-webkit-scrollbar { display: none; }
    .bus-info { flex: 1; }
    .bus-head { font-weight: 600; font-size: 0.95rem; }
    .bus-stop { font-size: 0.78rem; color: var(--muted); margin-top: 2px; }
    .role-note { color: #fbbf24; font-weight: 600; }
    .eta { text-align: right; }
    .eta-mins { font-size: 1.05rem; font-weight: 800; }
    .eta-clock { font-size: 0.75rem; color: var(--muted); }
    .tags { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; align-items: center; }
    .tag { font-size: 0.72rem; font-weight: 700; padding: 3px 8px; border-radius: 6px; }
    .tag-live { background: rgba(34,197,94,0.18); color: var(--green); }
    .tag-sched { background: rgba(148,163,184,0.18); color: var(--muted); }
    .tag-delay { background: rgba(245,158,11,0.2); color: var(--amber); }
    .tag-ghost { background: rgba(239,68,68,0.22); color: var(--red); }
    .tag-hist { background: rgba(56,189,248,0.14); color: #7dd3fc; font-weight: 600; }
    .transfer-box {
      margin-top: 8px; padding: 8px 10px; border-radius: 8px; font-size: 0.8rem;
      background: rgba(239,68,68,0.15); border: 1px solid rgba(239,68,68,0.45); color: #fecaca;
    }
    .backup-box {
      margin-top: 8px; padding: 7px 10px; border-radius: 8px; font-size: 0.78rem;
      background: rgba(56,189,248,0.14); border: 1px solid rgba(56,189,248,0.35); color: #bae6fd;
    }
    .verify-row { display: flex; gap: 8px; margin-top: 10px; }
    .btn {
      flex: 1; padding: 8px; border-radius: 8px; border: 1px solid var(--border);
      background: #0f172a; color: var(--text); font-size: 0.8rem; font-weight: 600; cursor: pointer;
    }
    .btn:disabled { opacity: 0.4; cursor: not-allowed; }
    .btn-voted { border-color: var(--blue); color: var(--blue); }
    .btn-ok:not(:disabled):hover { border-color: var(--green); color: var(--green); }
    .btn-bad:not(:disabled):hover { border-color: var(--red); color: var(--red); }
    .kpi-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; margin-bottom: 14px; }
    .kpi-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 12px; }
    .kpi-val { font-size: 1.4rem; font-weight: 800; color: var(--blue); }
    .kpi-lbl { font-size: 0.76rem; color: var(--muted); margin-top: 2px; }
    .chart-card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 12px; margin-bottom: 12px; }
    .bar-row { margin-bottom: 10px; }
    .bar-head { display: flex; justify-content: space-between; font-size: 0.8rem; margin-bottom: 4px; }
    .bar-track { background: #0f172a; height: 10px; border-radius: 999px; overflow: hidden; display: flex; }
    .bar-ghost { background: var(--red); height: 100%; }
    .bar-delay { background: var(--amber); height: 100%; }
    .toast {
      position: fixed; bottom: 16px; left: 50%; transform: translateX(-50%);
      background: #22c55e; color: #052e16; font-weight: 700; padding: 8px 16px;
      border-radius: 999px; font-size: 0.82rem; display: none; z-index: 50;
    }
      .hero-banner {
      border-radius: 14px;
      padding: 14px 16px;
      margin-bottom: 14px;
      border: 1px solid var(--border);
      border-left-width: 5px;
      background: var(--card);
    }
    .hero-banner.hero-safe {
      border-color: rgba(34, 197, 94, 0.35);
      border-left-color: var(--green);
      background: var(--card);
    }
    .hero-banner.hero-warn {
      border-color: rgba(245, 158, 11, 0.40);
      border-left-color: var(--amber);
      background: var(--card);
    }
    .hero-banner.hero-risk {
      border-color: rgba(239, 68, 68, 0.45);
      border-left-color: var(--red);
      background: var(--card);
    }
    .hero-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 6px;
    }
    .hero-pill {
      display: inline-block;
      font-size: 0.72rem;
      font-weight: 800;
      letter-spacing: 0.05em;
      padding: 3px 8px;
      border-radius: 6px;
      text-transform: uppercase;
    }
    .hero-safe .hero-pill { background: rgba(34, 197, 94, 0.22); color: #86efac; }
    .hero-warn .hero-pill { background: rgba(245, 158, 11, 0.24); color: #fcd34d; }
    .hero-risk .hero-pill { background: rgba(239, 68, 68, 0.25); color: #fca5a5; }
    .hero-meta {
      font-size: 0.74rem;
      color: var(--muted);
      font-weight: 600;
    }
    .hero-msg {
      font-size: 0.96rem;
      font-weight: 600;
      line-height: 1.4;
      color: #f8fafc;
    }
      * {
      scrollbar-width: thin;
      scrollbar-color: #334155 #0b1220;
    }
    *::-webkit-scrollbar {
      width: 6px;
      height: 6px;
    }
    *::-webkit-scrollbar-track {
      background: #0b1220;
    }
    *::-webkit-scrollbar-thumb {
      background: #334155;
      border-radius: 999px;
    }
    .pill-bar {
      scrollbar-width: none;
      -ms-overflow-style: none;
    }
    .pill-bar::-webkit-scrollbar {
      display: none;
    }
      .train-card.train-primary {
      border-color: rgba(56, 189, 248, 0.55);
      background: var(--card);
    }
    .train-card.train-secondary {
      opacity: 0.80;
    }
    .train-tag {
      display: inline-block;
      font-size: 0.65rem;
      font-weight: 800;
      letter-spacing: 0.05em;
      color: #7dd3fc;
      text-transform: uppercase;
      margin-bottom: 3px;
    }
    .tag-risk-low { background: rgba(34, 197, 94, 0.14); color: #86efac; }
    .tag-risk-med { background: rgba(245, 158, 11, 0.18); color: #fcd34d; }
    .tag-risk-high { background: rgba(239, 68, 68, 0.22); color: #fca5a5; }
    .tfi-compare {
      margin-top: 7px;
      padding: 5px 9px;
      border-radius: 7px;
      font-size: 0.76rem;
      background: rgba(148, 163, 184, 0.10);
      color: #cbd5e1;
    }
    .card-details {
      margin-top: 8px;
      font-size: 0.76rem;
      color: var(--muted);
    }
    .card-details summary {
      cursor: pointer;
      user-select: none;
      font-weight: 600;
      color: #94a3b8;
      padding: 2px 0;
    }
    .card-details summary:hover {
      color: #e2e8f0;
    }
    .card-details-body {
      margin-top: 6px;
      padding: 8px 10px;
      border-radius: 8px;
      background: rgba(15, 23, 42, 0.55);
      border: 1px solid rgba(148, 163, 184, 0.15);
      line-height: 1.45;
      color: #cbd5e1;
    }
    .bus-card.bus-terminating {
      opacity: 0.62;
      border-style: dashed;
    }
    .term-divider {
      margin: 18px 0 10px;
      font-size: 0.74rem;
      font-weight: 700;
      letter-spacing: 0.05em;
      text-transform: uppercase;
      color: var(--muted);
    }
      .map-legend {
      display: flex;
      align-items: center;
      gap: 10px;
      font-size: 0.72rem;
      color: var(--muted);
      margin-top: 2px;
    }
    .legend-item {
      display: inline-flex;
      align-items: center;
      gap: 4px;
    }
    .legend-dot {
      width: 8px;
      height: 8px;
      border-radius: 999px;
      display: inline-block;
    }
    .map-preview-bar {
      display: none;
      padding: 10px 12px;
      border-radius: 10px;
      background: rgba(15, 23, 42, 0.75);
      border: 1px dashed rgba(56, 189, 248, 0.35);
      font-size: 0.8rem;
      color: #cbd5e1;
      cursor: pointer;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
    }
    .map-status-strip {
      display: none;
      margin-top: 8px;
      padding: 7px 10px;
      border-radius: 8px;
      background: rgba(15, 23, 42, 0.78);
      border: 1px solid rgba(56, 189, 248, 0.28);
      font-size: 0.78rem;
      line-height: 1.4;
      color: #e2e8f0;
    }
    .leaflet-popup-content-wrapper {
      background: #0f172a !important;
      color: #f8fafc !important;
      border: 1px solid #334155 !important;
      border-radius: 10px !important;
      box-shadow: 0 8px 20px rgba(0, 0, 0, 0.55) !important;
    }
    .leaflet-popup-tip {
      background: #0f172a !important;
    }
    .leaflet-popup-content {
      margin: 8px 10px !important;
      font-family: 'Inter', sans-serif !important;
      font-size: 0.76rem !important;
      line-height: 1.35 !important;
      max-width: 190px !important;
    }
    .leaflet-container a.leaflet-popup-close-button {
      color: #94a3b8 !important;
      padding: 4px 5px 0 0 !important;
    }
      .brand-bar {
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 12px;
      margin-bottom: 10px;
      padding-bottom: 10px;
      border-bottom: 1px solid rgba(148, 163, 184, 0.16);
    }
    .brand-title {
      font-size: 1.22rem;
      font-weight: 800;
      letter-spacing: -0.02em;
      color: #f8fafc;
      line-height: 1.2;
    }
    .brand-sub {
      font-size: 0.78rem;
      color: var(--muted);
      margin-top: 3px;
    }
    .brand-badge {
      font-size: 0.68rem;
      font-weight: 800;
      letter-spacing: 0.06em;
      padding: 4px 8px;
      border-radius: 6px;
      background: rgba(56, 189, 248, 0.16);
      border: 1px solid rgba(56, 189, 248, 0.35);
      color: #7dd3fc;
      white-space: nowrap;
      text-transform: uppercase;
    }
    .impact-strip {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      padding: 8px 12px;
      margin-bottom: 12px;
      border-radius: 10px;
      background: rgba(30, 41, 59, 0.75);
      border: 1px solid rgba(148, 163, 184, 0.18);
      font-size: 0.76rem;
      color: #cbd5e1;
    }
    .how-details {
      margin-bottom: 12px;
      font-size: 0.77rem;
      color: var(--muted);
    }
    .how-details summary {
      cursor: pointer;
      font-weight: 600;
      color: #93c5fd;
      user-select: none;
    }
    .how-body {
      margin-top: 6px;
      padding: 9px 11px;
      border-radius: 9px;
      background: rgba(15, 23, 42, 0.72);
      border: 1px solid rgba(148, 163, 184, 0.18);
      line-height: 1.45;
      color: #cbd5e1;
    }
    .rel-strip {
      display: flex;
      gap: 8px;
      overflow-x: auto;
      padding-bottom: 4px;
      margin-bottom: 12px;
      scrollbar-width: none;
    }
    .rel-strip::-webkit-scrollbar { display: none; }
    .rel-chip {
      flex: 0 0 auto;
      padding: 6px 10px;
      border-radius: 9px;
      background: var(--card);
      border: 1px solid var(--border);
      font-size: 0.75rem;
      line-height: 1.3;
    }
    .rel-good { color: #86efac; font-weight: 700; }
    .rel-mid { color: #fcd34d; font-weight: 700; }
    .rel-bad { color: #fca5a5; font-weight: 700; }
    .route-rel-inline {
      display: inline-block;
      margin-left: 6px;
      font-size: 0.73rem;
      font-weight: 700;
    }
    .crowd-proof {
      margin-top: 8px;
      font-size: 0.75rem;
      color: #cbd5e1;
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 6px;
    }
    .verify-row .btn {
      min-height: 42px;
      font-size: 0.82rem;
      font-weight: 700;
      transition: transform 0.14s ease, background-color 0.14s ease;
    }
    .verify-row .btn:active:not(:disabled) {
      transform: scale(0.97);
    }
    @keyframes btnPulse {
      0% { transform: scale(1); }
      50% { transform: scale(1.03); }
      100% { transform: scale(1); }
    }
    .btn-pop {
      animation: btnPulse 0.28s ease;
    }
      .pill, .refresh-btn, .map-btn {
      min-height: 38px;
      display: inline-flex;
      align-items: center;
      justify-content: center;
    }
      .refresh-btn {
      background: rgba(30, 41, 59, 0.92);
      color: #e2e8f0;
      border: 1px solid #334155;
      border-radius: 9px;
      padding: 6px 12px;
      font-size: 0.78rem;
      font-weight: 600;
      cursor: pointer;
      min-height: 38px;
      display: inline-flex;
      align-items: center;
      justify-content: center;
    }
    .refresh-btn:hover {
      border-color: #38bdf8;
      color: #f8fafc;
    }
  
    /* Step 1: Operator-coded badges & compact human-crafted cards */
    .route-badge.op-be { background: #dc2626; color: #ffffff; }
    .route-badge.op-ga { background: #059669; color: #ffffff; }
    .route-badge.op-db { background: #2563eb; color: #ffffff; }
    .op-legend {
      display: flex; flex-wrap: wrap; gap: 12px; align-items: center;
      font-size: 12px; color: var(--muted); margin: 4px 0 10px;
    }
    .op-legend span { display: inline-flex; align-items: center; gap: 5px; }
    .op-dot { width: 8px; height: 8px; border-radius: 999px; display: inline-block; }
    .diag-note {
      font-size: 12.5px; line-height: 1.45; color: #cbd5e1;
      margin-top: 7px; padding-left: 9px; border-left: 2px solid #38bdf8;
    }
    .diag-note.note-warn { border-left-color: var(--amber); color: #fde68a; }
    .diag-note.note-bad { border-left-color: var(--red); color: #fecaca; }
    .map-inline-link {
      color: #38bdf8; font-weight: 600; text-decoration: none; margin-left: 4px;
    }
    .map-inline-link:hover { text-decoration: underline; }
    .verify-bar {
      display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap;
      gap: 8px 10px; margin-top: 10px; padding-top: 9px;
      border-top: 1px solid rgba(148, 163, 184, 0.14);
    }
    .verify-label { font-size: 12px; color: var(--muted); }
    .verify-pills { display: flex; flex-wrap: wrap; gap: 6px; }
    .verify-pills .btn {
      width: auto !important; padding: 6px 11px !important;
      font-size: 12px !important; border-radius: 999px !important;
      min-height: 36px;
    }

  
    /* Fix operator badge colors & red/green verification buttons */
    .route-badge.op-be { background: #dc2626 !important; color: #ffffff !important; }
    .route-badge.op-ga { background: #059669 !important; color: #ffffff !important; }
    .route-badge.op-db { background: #2563eb !important; color: #ffffff !important; }
    .verify-pills .btn {
      white-space: nowrap !important;
      font-weight: 600 !important;
    }
    .verify-pills .btn-ok {
      background: rgba(5, 150, 105, 0.16) !important;
      border: 1px solid rgba(52, 211, 153, 0.45) !important;
      color: #6ee7b7 !important;
    }
    .verify-pills .btn-bad {
      background: rgba(220, 38, 38, 0.16) !important;
      border: 1px solid rgba(248, 113, 113, 0.45) !important;
      color: #fca5a5 !important;
    }
    .verify-pills .btn-voted.btn-ok { background: #059669 !important; color: #ffffff !important; }
    .verify-pills .btn-voted.btn-bad { background: #dc2626 !important; color: #ffffff !important; }
    @media (max-width: 520px) {
      .tabs, .filter-row, .export-row { flex-wrap: wrap !important; overflow-x: visible !important; }
    }

  
    /* Route & destination search bar */
    .bus-search-wrap {
      position: relative;
      display: flex;
      align-items: center;
      margin: 10px 0 8px;
    }
    .bus-search-icon {
      position: absolute;
      left: 12px;
      width: 16px;
      height: 16px;
      color: #94a3b8;
      pointer-events: none;
    }
    .bus-search-input {
      width: 100%;
      background: rgba(15, 23, 42, 0.9);
      border: 1px solid rgba(148, 163, 184, 0.24);
      border-radius: 12px;
      color: #f8fafc;
      font-family: inherit;
      font-size: 16px;
      padding: 10px 38px 10px 36px;
      outline: none;
      transition: border-color 0.15s ease, box-shadow 0.15s ease;
    }
    .bus-search-input::placeholder {
      color: #64748b;
      font-size: 14px;
    }
    .bus-search-input:focus {
      border-color: #38bdf8;
      box-shadow: 0 0 0 3px rgba(56, 189, 248, 0.15);
    }
    .bus-search-clear {
      position: absolute;
      right: 8px;
      display: none;
      align-items: center;
      justify-content: center;
      width: 28px;
      height: 28px;
      border: none;
      border-radius: 999px;
      background: rgba(148, 163, 184, 0.18);
      color: #e2e8f0;
      font-size: 16px;
      line-height: 1;
      cursor: pointer;
    }
    .bus-search-clear:hover {
      background: rgba(148, 163, 184, 0.3);
    }
    .op-key-row {
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      align-items: center;
      font-size: 12px;
      color: #94a3b8;
      margin: 0 0 10px;
    }
    .op-key-row span {
      display: inline-flex;
      align-items: center;
      gap: 5px;
    }
    .op-key-dot {
      width: 8px;
      height: 8px;
      border-radius: 999px;
      display: inline-block;
    }

  
    /* Item 1: Clean transit typography override */
    html, body, button, input, select, textarea {
      font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif !important;
    }
    .eta-mins, .eta-clock, .kpi-val, .route-badge {
      font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, sans-serif !important;
      font-variant-numeric: tabular-nums !important;
    }

  
    /* Item 2: Wrap filter tabs & CSV pills cleanly on desktop and mobile */
    .pill-bar {
      flex-wrap: wrap !important;
      overflow-x: visible !important;
    }

    .stop-pin-wrap {
      display: flex !important;
      align-items: center;
      justify-content: center;
      background: transparent !important;
      border: none !important;
    }
    .stop-pin {
      display: inline-flex !important;
      align-items: center;
      justify-content: center;
      width: auto !important;
      white-space: nowrap;
      padding: 2px 9px !important;
      text-align: center;
      line-height: 1.2;
    }
    .walk-toggle {
      display: inline-flex;
      align-items: center;
      background: rgba(15, 23, 42, 0.75);
      border: 1px solid rgba(148, 163, 184, 0.25);
      border-radius: 8px;
      padding: 2px;
      gap: 2px;
    }
    .walk-opt {
      background: transparent;
      border: none;
      color: #94a3b8;
      font-size: 0.74rem;
      font-weight: 700;
      padding: 3px 7px;
      border-radius: 6px;
      cursor: pointer;
    }
    .walk-opt.active {
      background: #0284c7;
      color: #ffffff;
    }
    .refresh-btn.active-a11y {
      background: #0284c7;
      border-color: #38bdf8;
      color: #ffffff;
    }
    html.large-text {
      font-size: 18.5px;
    }
    html.large-text .tag,
    html.large-text .btn {
      font-size: 0.84rem;
      padding: 6px 11px;
    }
    /* === Accessible GUI Part 1 === */
    button:focus-visible,
    a:focus-visible,
    input:focus-visible,
    summary:focus-visible {
      outline: 3px solid var(--blue);
      outline-offset: 2px;
    }
    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after {
        animation-duration: 0.01ms !important;
        animation-iteration-count: 1 !important;
        transition-duration: 0.01ms !important;
        scroll-behavior: auto !important;
      }
    }
    .pill,
    .refresh-btn,
    .walk-opt {
      min-height: 40px;
      display: inline-flex;
      align-items: center;
      justify-content: center;
    }
    .btn {
      min-height: 40px;
    }
    .bus-search-input {
      min-height: 44px;
      font-size: 16px;
    }
    .route-chip-bar {
      display: flex;
      gap: 8px;
      margin: 2px 0 10px;
      overflow-x: auto;
      padding: 2px 0 4px;
      scrollbar-width: none;
      -ms-overflow-style: none;
    }
    .route-chip-bar::-webkit-scrollbar { display: none; }
    .route-chip {
      min-height: 44px;
      padding: 0 14px;
      border-radius: 999px;
      border: 1px solid var(--border);
      background: var(--card);
      color: var(--text);
      font-size: 0.88rem;
      font-weight: 700;
      display: inline-flex;
      align-items: center;
      gap: 7px;
      white-space: nowrap;
      cursor: pointer;
      transition: background 0.15s ease, border-color 0.15s ease;
    }
    .route-chip:hover { border-color: var(--blue); }
    .route-chip.active {
      background: var(--blue);
      color: #0f172a;
      border-color: var(--blue);
    }
    .route-chip.is-empty { opacity: 0.72; }
    .route-chip.active.is-empty { opacity: 1; }
    .route-chip-dot {
      width: 9px;
      height: 9px;
      border-radius: 50%;
      flex-shrink: 0;
      border: 1px solid rgba(15, 23, 42, 0.35);
    }
    .route-chip-count {
      font-size: 0.78rem;
      font-weight: 600;
      padding: 1px 6px;
      border-radius: 999px;
      background: rgba(15, 23, 42, 0.4);
      color: #f8fafc;
    }
    .route-chip.active .route-chip-count {
      background: rgba(15, 23, 42, 0.18);
      color: #0f172a;
    }
    .filter-summary {
      font-size: 0.82rem;
      color: var(--muted);
      margin: 6px 0 10px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      flex-wrap: wrap;
    }
    .filter-reset-btn {
      min-height: 36px;
      padding: 0 12px;
      border-radius: 8px;
      border: 1px solid rgba(56, 189, 248, 0.55);
      background: rgba(56, 189, 248, 0.12);
      color: #7dd3fc;
      font-size: 0.8rem;
      font-weight: 600;
      cursor: pointer;
    }
    .empty-state-box {
      background: var(--card);
      border: 1px dashed var(--border);
      border-radius: 12px;
      padding: 18px 16px;
      text-align: center;
      color: var(--text);
      margin: 8px 0 14px;
    }
    .empty-state-title {
      font-size: 0.95rem;
      font-weight: 700;
      margin-bottom: 6px;
    }
    .empty-state-sub {
      font-size: 0.84rem;
      color: var(--muted);
      margin-bottom: 12px;
    }
    .empty-state-actions {
      display: flex;
      gap: 8px;
      justify-content: center;
      flex-wrap: wrap;
    }
    .empty-state-btn {
      min-height: 44px;
      padding: 0 16px;
      border-radius: 10px;
      border: 1px solid var(--blue);
      background: var(--blue);
      color: #0f172a;
      font-size: 0.86rem;
      font-weight: 700;
      cursor: pointer;
    }
    .empty-state-btn.secondary {
      background: transparent;
      color: var(--text);
      border-color: var(--border);
    }
    /* === Accessible GUI Part 2a: Responsive Desktop === */
    @media (min-width: 960px) {
      body {
        max-width: 1120px;
        padding: 20px 24px 36px;
      }
      .train-strip {
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 12px;
      }
      #commuteMap {
        height: 400px;
      }
      #busesBox {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 12px;
        align-items: start;
      }
      #busesBox > :not(.bus-card) {
        grid-column: 1 / -1;
      }
      #busesBox .bus-card {
        margin-bottom: 0;
      }
    }

    /* === Accessible GUI Part 2b: Theme Tokens & Light Mode === */
    :root { color-scheme: dark; }
    .btn-undo {
      background: transparent;
      border: 1px solid rgba(148, 163, 184, 0.45);
      color: #cbd5e1;
    }
    .tally-ok { color: #86efac; }
    .tally-bad { color: #fca5a5; }
    .tally-muted { color: #cbd5e1; }
    .train-tally-label.tally-muted { color: #94a3b8; }
    .impact-verif-count { color: #86efac; font-weight: 700; }
    .map-strip-diag { color: #94a3b8; margin-top: 2px; }
    .map-preview-cta { color: #38bdf8; font-weight: 700; white-space: nowrap; }
    .walk-label { font-size: 0.72rem; color: #94a3b8; padding: 0 4px; }

    html.light-mode {
      color-scheme: light;
      --bg: #f1f5f9;
      --card: #ffffff;
      --border: #cbd5e1;
      --text: #0f172a;
      --muted: #475569;
      --green: #15803d;
      --amber: #b45309;
      --red: #b91c1c;
      --blue: #0369a1;
    }
    html.light-mode * { scrollbar-color: #94a3b8 #e2e8f0; }
    html.light-mode *::-webkit-scrollbar-track { background: #e2e8f0; }
    html.light-mode *::-webkit-scrollbar-thumb { background: #94a3b8; }

    html.light-mode .brand-title,
    html.light-mode .hero-msg { color: #0f172a; }
    html.light-mode .section-title { color: #334155; }
    html.light-mode .brand-badge {
      background: #e0f2fe;
      border-color: #7dd3fc;
      color: #0369a1;
    }
    html.light-mode .refresh-btn,
    html.light-mode .map-btn {
      background: #f8fafc;
      border-color: #cbd5e1;
      color: #0f172a;
    }
    html.light-mode .refresh-btn:hover,
    html.light-mode .map-btn:hover {
      background: #e2e8f0;
      color: #0f172a;
    }
    html.light-mode .refresh-btn.active-a11y,
    html.light-mode .walk-opt.active,
    html.light-mode .pill.active,
    html.light-mode .route-chip.active,
    html.light-mode .empty-state-btn {
      background: var(--blue);
      border-color: var(--blue);
      color: #ffffff;
    }
    html.light-mode .walk-toggle {
      background: #e2e8f0;
      border-color: #cbd5e1;
    }
    html.light-mode .walk-opt,
    html.light-mode .walk-label,
    html.light-mode .op-key-row,
    html.light-mode .map-strip-diag,
    html.light-mode .card-details summary { color: #475569; }
    html.light-mode .card-details summary:hover { color: #0f172a; }

    html.light-mode .impact-strip,
    html.light-mode .rel-chip,
    html.light-mode .bus-card,
    html.light-mode .train-card,
    html.light-mode .map-card {
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.06);
    }
    html.light-mode .impact-strip,
    html.light-mode .tfi-compare,
    html.light-mode .crowd-proof,
    html.light-mode .diag-note,
    html.light-mode .card-details-body,
    html.light-mode .how-body { color: #334155; }
    html.light-mode .card-details-body,
    html.light-mode .how-body,
    html.light-mode .map-preview-bar,
    html.light-mode .map-status-strip,
    html.light-mode .diag-box {
      background: #f8fafc;
      color: #1e293b;
      border-color: #cbd5e1;
    }
    html.light-mode .diag-box { border-left-color: var(--blue); }
    html.light-mode .diag-note.note-warn { border-left-color: #b45309; color: #92400e; }
    html.light-mode .diag-note.note-bad { border-left-color: #b91c1c; color: #991b1b; }
    html.light-mode .role-note { color: #b45309; }
    html.light-mode .map-inline-link,
    html.light-mode .map-preview-cta { color: #0369a1; }

    html.light-mode .hero-banner.hero-safe {
      background: #ffffff;
      border-color: #86efac;
    }
    html.light-mode .hero-banner.hero-warn {
      background: #ffffff;
      border-color: #fcd34d;
    }
    html.light-mode .hero-banner.hero-risk {
      background: #ffffff;
      border-color: #fca5a5;
    }
    html.light-mode .hero-safe .hero-pill { background: #bbf7d0; color: #166534; }
    html.light-mode .hero-warn .hero-pill { background: #fde68a; color: #92400e; }
    html.light-mode .hero-risk .hero-pill { background: #fecaca; color: #991b1b; }
    html.light-mode .hero-verify-row { border-top-color: rgba(15, 23, 42, 0.14) !important; }

    html.light-mode .train-card.train-primary {
      background: #f0f9ff;
      border-color: #0284c7;
    }
    html.light-mode .bar-track { background: #e2e8f0; }

    html.light-mode #commuteMap { background: #e2e8f0; }
    html.light-mode .bus-pin {
      border-color: #ffffff;
      box-shadow: 0 2px 6px rgba(15, 23, 42, 0.35);
    }
    html.light-mode .stop-pin {
      background: #ffffff;
      color: #0369a1;
      border-color: #0369a1;
    }
    html.light-mode .leaflet-popup-content-wrapper {
      background: #ffffff !important;
      color: #0f172a !important;
      border: 1px solid #cbd5e1 !important;
    }
    html.light-mode .leaflet-popup-tip { background: #ffffff !important; }
    html.light-mode .leaflet-container a.leaflet-popup-close-button { color: #475569 !important; }
    html.light-mode .leaflet-popup-content span[style*="93c5fd"] { color: #0369a1 !important; }

    html.light-mode .bus-search-input {
      background: #ffffff;
      color: #0f172a;
      border-color: #cbd5e1;
    }
    html.light-mode .bus-search-input::placeholder { color: #64748b; }
    html.light-mode .bus-search-icon { color: #64748b; }
    html.light-mode .bus-search-clear { color: #334155; }

    html.light-mode .route-chip.is-empty { opacity: 0.78; }
    html.light-mode .route-chip-count {
      background: rgba(15, 23, 42, 0.12);
      color: #0f172a;
    }
    html.light-mode .route-chip.active .route-chip-count {
      background: rgba(255, 255, 255, 0.24);
      color: #ffffff;
    }
    html.light-mode .filter-reset-btn {
      background: #e0f2fe;
      border-color: #0284c7;
      color: #075985;
    }
    html.light-mode .empty-state-btn.secondary {
      background: #ffffff;
      color: #0f172a;
      border-color: #94a3b8;
    }

    html.light-mode .tag-live,
    html.light-mode .tag-risk-low { background: #dcfce7; color: #166534; }
    html.light-mode .tag-sched { background: #e2e8f0; color: #334155; }
    html.light-mode .tag-delay,
    html.light-mode .tag-risk-med { background: #fef3c7; color: #92400e; }
    html.light-mode .tag-ghost,
    html.light-mode .tag-risk-high { background: #fee2e2; color: #991b1b; }
    html.light-mode .tag-hist { background: #e0f2fe; color: #075985; }
    html.light-mode .rel-good,
    html.light-mode .tally-ok,
    html.light-mode .impact-verif-count { color: #166534; }
    html.light-mode .rel-mid { color: #92400e; }
    html.light-mode .rel-bad,
    html.light-mode .tally-bad { color: #991b1b; }
    html.light-mode .tally-muted,
    html.light-mode .train-tally-label.tally-muted { color: #475569; }

    html.light-mode .btn {
      background: #f8fafc;
      color: #0f172a;
      border-color: #cbd5e1;
    }
    html.light-mode .verify-pills .btn-ok {
      background: #f0fdf4;
      border-color: #86efac;
      color: #166534;
    }
    html.light-mode .verify-pills .btn-bad {
      background: #fef2f2;
      border-color: #fca5a5;
      color: #991b1b;
    }
    html.light-mode .verify-pills .btn-ok:not(:disabled):hover {
      background: #dcfce7;
      border-color: #16a34a;
      color: #14532d;
    }
    html.light-mode .verify-pills .btn-bad:not(:disabled):hover {
      background: #fee2e2;
      border-color: #dc2626;
      color: #7f1d1d;
    }
    html.light-mode .verify-pills .btn-voted.btn-ok {
      background: #15803d !important;
      border-color: #15803d !important;
      color: #ffffff !important;
    }
    html.light-mode .verify-pills .btn-voted.btn-bad {
      background: #b91c1c !important;
      border-color: #b91c1c !important;
      color: #ffffff !important;
    }
    html.light-mode .btn-undo {
      background: #f8fafc;
      border-color: #94a3b8;
      color: #334155;
    }
    html.light-mode #warnBanner {
      background: #fef3c7 !important;
      border-color: #f59e0b !important;
      color: #92400e !important;
    }
    html.light-mode .toast {
      background: #0f172a;
      color: #f8fafc;
    }

    /* === Accessible GUI Part 2b Fix: Light Mode Contrast === */
    html.light-mode .impact-strip {
      background: #ffffff;
      border-color: #cbd5e1;
      color: #334155;
    }
    html.light-mode .how-details summary {
      color: #0369a1;
    }
    html.light-mode .train-tag {
      color: #0369a1;
    }
    html.light-mode .tfi-compare {
      background: #f1f5f9;
      border: 1px solid #cbd5e1;
      color: #1e293b;
    }
    html.light-mode .backup-box {
      background: #e0f2fe;
      border-color: #38bdf8;
      color: #075985;
    }
    html.light-mode .transfer-box {
      background: #fef2f2 !important;
      border-color: #f87171 !important;
      color: #991b1b !important;
    }
    html.light-mode .transfer-box[style*="34,197,94"],
    html.light-mode .transfer-box[style*="34, 197, 94"] {
      background: #f0fdf4 !important;
      border-color: #4ade80 !important;
      color: #166534 !important;
    }
    html.light-mode .verify-pills .btn-ok:not(.btn-voted) {
      background: #dcfce7 !important;
      border-color: #16a34a !important;
      color: #14532d !important;
    }
    html.light-mode .verify-pills .btn-bad:not(.btn-voted) {
      background: #fee2e2 !important;
      border-color: #dc2626 !important;
      color: #7f1d1d !important;
    }
    html.light-mode .verify-pills .btn-ok:not(.btn-voted):not(:disabled):hover {
      background: #bbf7d0 !important;
      border-color: #15803d !important;
      color: #052e16 !important;
    }
    html.light-mode .verify-pills .btn-bad:not(.btn-voted):not(:disabled):hover {
      background: #fecaca !important;
      border-color: #b91c1c !important;
      color: #450a0a !important;
    }
    html.light-mode .verify-pills .btn-undo {
      background: #f8fafc !important;
      border-color: #64748b !important;
      color: #1e293b !important;
    }
    html.light-mode .bus-card.card-highlight {
      border-color: #0284c7 !important;
    }
    html.light-mode .warn-banner {
      background: #fef3c7;
      border-color: #f59e0b;
      color: #92400e;
    }

    /* === Accessible GUI Part 2b Fix: Reliability Bars in Light Mode === */
    html.light-mode .bar-ghost { background: #ef4444; }
    html.light-mode .bar-delay { background: #f59e0b; }
    html.light-mode .kpi-card,
    html.light-mode .chart-card {
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.06);
    }
    html.light-mode .pill:not(.active):hover {
      border-color: #0284c7;
      background: #f8fafc;
    }

    /* === Accessible GUI Part 2b Polish: Train Station Pin & Brighter Light Text === */
    html.light-mode .stop-pin[style*="0f172a"],
    html.light-mode .stop-pin[style*="15, 23, 42"] {
      background: #ffffff !important;
      color: #0369a1 !important;
      border-color: #0369a1 !important;
    }
    html.light-mode .rel-good,
    html.light-mode .tally-ok,
    html.light-mode .impact-verif-count { color: #15803d; }
    html.light-mode .rel-mid { color: #b45309; }
    html.light-mode .rel-bad,
    html.light-mode .tally-bad { color: #dc2626; }
    html.light-mode .tag-live,
    html.light-mode .tag-risk-low { color: #15803d; }
    html.light-mode .tag-delay,
    html.light-mode .tag-risk-med { color: #b45309; }
    html.light-mode .tag-ghost,
    html.light-mode .tag-risk-high { color: #b91c1c; }
    html.light-mode .tag-hist { color: #0369a1; }
    html.light-mode .hero-safe .hero-pill { background: #dcfce7; color: #15803d; }
    html.light-mode .hero-warn .hero-pill { background: #fef3c7; color: #b45309; }
    html.light-mode .hero-risk .hero-pill { background: #fee2e2; color: #b91c1c; }
    html.light-mode .transfer-box { color: #b91c1c !important; }
    html.light-mode .transfer-box[style*="34,197,94"],
    html.light-mode .transfer-box[style*="34, 197, 94"] { color: #15803d !important; }
    html.light-mode .backup-box { color: #0369a1; }
    html.light-mode .diag-note.note-warn { color: #b45309; }
    html.light-mode .diag-note.note-bad { color: #b91c1c; }
    html.light-mode .verify-pills .btn-ok:not(.btn-voted) { color: #15803d !important; }
    html.light-mode .verify-pills .btn-bad:not(.btn-voted) { color: #b91c1c !important; }

    /* === Accessible GUI Part 2c: Icon + Text Status Badges === */
    .tag {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      line-height: 1.2;
      border: 1px solid transparent;
    }
    .tag-live { border-color: rgba(34, 197, 94, 0.35); }
    .tag-delay { border-color: rgba(245, 158, 11, 0.40); }
    .tag-ghost { border-color: rgba(239, 68, 68, 0.42); }
    .tag-sched { border-color: rgba(148, 163, 184, 0.30); }
    .tag-ico {
      width: 1.05em;
      height: 1.05em;
      flex-shrink: 0;
      display: block;
    }
    html.light-mode .tag-live { border-color: rgba(21, 128, 61, 0.30); }
    html.light-mode .tag-delay { border-color: rgba(180, 83, 9, 0.32); }
    html.light-mode .tag-ghost { border-color: rgba(185, 28, 28, 0.32); }
    html.light-mode .tag-sched { border-color: rgba(71, 85, 105, 0.25); }

    /* === Accessible GUI Part 2d-2: BusTracker-Style Route Line & Stop ETAs === */
    path.route-line-casing { stroke: #0f172a; }
    path.route-line-main { stroke: #38bdf8; }
    html.light-mode path.route-line-casing { stroke: #ffffff; }
    html.light-mode path.route-line-main { stroke: #2563eb; }

    .leaflet-tooltip.route-stop-tip {
      background: rgba(15, 23, 42, 0.92);
      color: #f8fafc;
      border: 1px solid rgba(148, 163, 184, 0.40);
      border-radius: 5px;
      padding: 1px 5px;
      font-size: 10px;
      font-weight: 700;
      line-height: 1.25;
      white-space: nowrap;
      box-shadow: 0 1px 3px rgba(0, 0, 0, 0.45);
      pointer-events: none;
    }
    .leaflet-tooltip.route-stop-tip::before { display: none; }
    .leaflet-tooltip.route-stop-tip.is-passed {
      color: #94a3b8;
      opacity: 0.78;
    }
    .leaflet-tooltip.route-stop-tip.is-target {
      background: #0284c7;
      color: #ffffff;
      border-color: #38bdf8;
      font-size: 10.5px;
      padding: 2px 6px;
    }
    .leaflet-tooltip.route-stop-tip.tip-hidden { display: none !important; }

    html.light-mode .leaflet-tooltip.route-stop-tip {
      background: rgba(255, 255, 255, 0.95);
      color: #0f172a;
      border-color: rgba(15, 23, 42, 0.22);
      box-shadow: 0 1px 3px rgba(15, 23, 42, 0.18);
    }
    html.light-mode .leaflet-tooltip.route-stop-tip.is-passed {
      color: #64748b;
      opacity: 0.85;
    }
    html.light-mode .leaflet-tooltip.route-stop-tip.is-target {
      background: #0369a1;
      color: #ffffff;
      border-color: #0284c7;
    }

    .map-strip-row {
      display: flex;
      align-items: flex-start;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }
    .map-strip-main { flex: 1; min-width: 190px; }
    .map-strip-clear {
      background: transparent;
      border: 1px solid rgba(148, 163, 184, 0.45);
      color: #e2e8f0;
      border-radius: 7px;
      padding: 4px 10px;
      font-size: 0.74rem;
      font-weight: 600;
      min-height: 32px;
      cursor: pointer;
      white-space: nowrap;
    }
    .map-strip-clear:hover { border-color: #38bdf8; color: #ffffff; }
    html.light-mode .map-strip-clear {
      background: #ffffff;
      border-color: #94a3b8;
      color: #0f172a;
    }
    html.light-mode .map-strip-clear:hover {
      border-color: #0369a1;
      background: #e0f2fe;
      color: #0369a1;
    }
    .map-strip-note {
      color: #7dd3fc;
      font-size: 0.72rem;
      font-weight: 600;
      margin-top: 2px;
    }
    html.light-mode .map-strip-note { color: #0369a1; }

    /* === Accessible GUI Part 2e: Direction Arrows & Dot Legend === */
    .bus-pin-wrap {
      position: relative;
      width: 44px;
      height: 22px;
      display: flex;
      align-items: center;
      justify-content: center;
      overflow: visible;
    }
    .bus-dir-arrow {
      position: absolute;
      width: 15px;
      height: 15px;
      pointer-events: none;
      filter: drop-shadow(0 0 1.5px rgba(255, 255, 255, 0.95)) drop-shadow(0 1px 2px rgba(0, 0, 0, 0.45));
    }
    .bus-dir-arrow path {
      stroke: #0f172a;
      stroke-width: 1.6;
      stroke-linejoin: round;
    }
    html.light-mode .bus-dir-arrow {
      filter: drop-shadow(0 1px 2px rgba(15, 23, 42, 0.35));
    }
    html.light-mode .bus-dir-arrow path {
      stroke: #ffffff;
      stroke-width: 1.8;
    }
    .bus-pin.is-offroute {
      border: 2px dashed #000000 !important;
      opacity: 0.94;
    }
    html.light-mode .bus-pin.is-offroute {
      border-color: #ffffff !important;
    }
    .leaflet-popup.auto-fade-out,
    .leaflet-fade-anim .leaflet-map-pane .leaflet-popup.auto-fade-out {
      opacity: 0 !important;
      transition: opacity 0.45s ease !important;
      pointer-events: none;
    }
    .popup-offroute {
      font-size: 0.74rem;
      font-weight: 600;
      color: #fbbf24;
      margin-top: 2px;
    }
    html.light-mode .popup-offroute {
      color: #b45309;
    }
    .legend-sep {
      color: var(--muted);
      opacity: 0.45;
      padding: 0 2px;
      font-size: 0.72rem;
    }
    .legend-dot-target {
      background: #0284c7;
      border: 1.5px solid #ffffff;
      box-shadow: 0 0 0 1px #0284c7;
    }
  </style>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" crossorigin="" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js" crossorigin=""></script>
  <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap">
</head>
<body>
      <div class="brand-bar">
        <div>
          <div class="brand-title">Maynooth Connection Guard</div>
          <div class="brand-sub">Live bus tracking • Maynooth Station rail transfer protection</div>
          <div class="sub" id="statusLine" role="status" aria-live="polite" style="margin-top:4px">Connecting to live TFI & Irish Rail feeds...</div>
        </div>
        <div style="display:flex;flex-direction:column;align-items:flex-end;gap:6px">
          <div style="display:flex;align-items:center;gap:6px">
            <button class="refresh-btn" type="button" onclick="loadData()">Refresh</button>
          </div>
          <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;justify-content:flex-end">
            <div class="walk-toggle" role="group" aria-label="Walk time to Maynooth Station">
              <span class="walk-label">Walk:</span>
              <button type="button" id="walk3Btn" class="walk-opt active" aria-pressed="true" onclick="setWalkBuffer(3)">3m</button>
              <button type="button" id="walk6Btn" class="walk-opt" aria-pressed="false" onclick="setWalkBuffer(6)">6m</button>
            </div>
            <button type="button" id="largeTextBtn" class="refresh-btn" aria-pressed="false" onclick="toggleLargeText()" title="Increase text size">Aa+</button>
            <button type="button" id="themeToggleBtn" class="refresh-btn" aria-pressed="false" onclick="toggleTheme()" title="Switch to light mode" aria-label="Switch to light mode">Light</button>
          </div>
        </div>
      </div>
      <div id="warnBanner" class="warn" style="display:none;margin-bottom:10px;padding:10px 12px;border-radius:10px;background:rgba(245,158,11,0.16);border:1px solid rgba(245,158,11,0.4);color:#fde68a;font-size:0.82rem"></div>
      <div class="impact-strip" id="impactStrip">
        <span>Loading past bus reliability stats...</span>
      </div>
      <details class="how-details">
        <summary>How transfer alerts work</summary>
        <div class="how-body">
          Combines live TFI bus locations and timetable updates with Irish Rail Maynooth departures to calculate realistic station walk buffers, flag untracked or delayed services early, and share anonymized commuter arrival checks.
        </div>
      </details>
      <div class="pill-bar" role="group" aria-label="Filter buses by area or direction">
    <button type="button" class="pill active" data-tab="all" aria-pressed="true" onclick="setTab('all', this)">All Maynooth</button>
    <button type="button" class="pill" data-tab="town" aria-pressed="false" onclick="setTab('town', this)">Town / Main St</button>
    <button type="button" class="pill" data-tab="station" aria-pressed="false" onclick="setTab('station', this)">Maynooth Station</button>
    <button type="button" class="pill" data-tab="campus" aria-pressed="false" onclick="setTab('campus', this)">MU Campus</button>
    <button type="button" class="pill" data-tab="outbound" aria-pressed="false" onclick="setTab('outbound', this)">Outbound</button>
    <button type="button" class="pill" data-tab="inbound" aria-pressed="false" onclick="setTab('inbound', this)">Inbound</button>
    <button type="button" class="pill" data-tab="analytics" aria-pressed="false" onclick="setTab('analytics', this)">Reliability Data</button>
  </div>

  <div id="liveView">
      <div id="heroGuardBanner" class="hero-banner hero-safe">
        <div class="hero-top">
          <span class="hero-pill">CONNECTION GUARD</span>
          <span class="hero-meta">Live Check</span>
        </div>
        <div class="hero-msg">Checking live buses and Maynooth train times...</div>
      </div>
    <div class="section-title">Next trains departing Maynooth Station</div>
    <div class="train-strip" id="trainsBox"></div>

    <div class="section-title">Live buses & stop updates</div>
          <div class="map-card" id="mapCard">
        <div class="map-header">
          <div>
            <div class="map-title">Live Maynooth Map <span id="mapLiveCount" style="font-size:0.75rem;color:var(--muted);font-weight:500"></span></div>
            <div class="map-legend">
              <span class="legend-item"><span class="legend-dot" style="background:#22c55e"></span>On time</span>
              <span class="legend-item"><span class="legend-dot" style="background:#f59e0b"></span>Late (4m+)</span>
              <span class="legend-item"><span class="legend-dot" style="background:#ef4444"></span>No GPS / Likely No-Show</span>
              <span class="legend-sep" aria-hidden="true">|</span>
              <span class="legend-item"><span class="legend-dot" style="background:#64748b"></span>Passed</span>
              <span class="legend-item"><span class="legend-dot legend-dot-target"></span>Your stop</span>
            </div>
          </div>
          <div class="map-controls">
            <button class="map-btn" type="button" onclick="resetMapView()">Center</button>
            <button class="map-btn" type="button" id="toggleMapBtn" onclick="toggleMapPanel()">Hide Map</button>
          </div>
        </div>
        <div class="map-preview-bar" id="mapPreviewBar" onclick="toggleMapPanel()">
          <span id="mapPreviewText">Map collapsed • tap to view live bus pins & station corridor</span>
          <span class="map-preview-cta">Show Map</span>
        </div>
        <div id="commuteMap"></div>
        <div class="map-status-strip" id="mapStatusStrip"></div>
      </div>
      <div class="rel-strip" id="routeReliabilityStrip"></div>
      <div class="route-chip-bar" id="routeChipBar" role="group" aria-label="Quick filter by bus route"></div>
      <div class="bus-search-wrap">
        <svg class="bus-search-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
          <circle cx="11" cy="11" r="8"></circle>
          <line x1="21" y1="21" x2="16.65" y2="16.65"></line>
        </svg>
        <input type="search" id="busSearchInput" class="bus-search-input" aria-label="Search route, destination, or stop" placeholder="Search route, destination, or stop (e.g. 115, Enfield, C3)..." oninput="onBusSearchInput(this.value)" autocomplete="off" spellcheck="false" />
        <button type="button" id="busSearchClear" class="bus-search-clear" onclick="clearBusSearch()" aria-label="Clear bus search">×</button>
      </div>
      <div class="op-key-row" aria-label="Bus company colour key">
        <span><i class="op-key-dot" style="background:#dc2626" aria-hidden="true"></i>Bus Éireann</span>
        <span><i class="op-key-dot" style="background:#059669" aria-hidden="true"></i>Go-Ahead</span>
        <span><i class="op-key-dot" style="background:#2563eb" aria-hidden="true"></i>Dublin Bus</span>
      </div>
      <div class="filter-summary" id="filterSummary" role="status" aria-live="polite"></div>
      <div id="busesBox"></div>
  </div>

  <div id="analyticsView" style="display:none;"></div>

  <footer class="sub" style="margin:20px 0 8px;padding:12px 2px 4px;border-top:1px solid var(--border);text-align:center;line-height:1.5;">Unofficial student prototype • Powered by TFI GTFS-RT &amp; scheduled open data</footer>

  <div class="toast" id="toast" role="status" aria-live="polite">Report logged!</div>

  <script>
    let currentTab = 'all';
    let latestData = null;
    const VOTED_KEY = 'mcg_voted_trips';

        let busSearchQuery = '';
    const VALID_TABS = new Set(['all', 'town', 'station', 'campus', 'outbound', 'inbound', 'analytics']);
    const TAB_LABELS = {
      all: 'All Maynooth',
      town: 'Town / Main St',
      station: 'Maynooth Station',
      campus: 'MU Campus',
      outbound: 'Outbound',
      inbound: 'Inbound',
      analytics: 'Reliability Data'
    };
    const CORE_ROUTES = ['C3', 'C4', '115', 'W6'];
    let currentRoute = 'all';

    function escHtml(val) {
      const a = String.fromCharCode(38);
      return String(val ?? '')
        .replace(/&/g, a + 'amp;')
        .replace(/</g, a + 'lt;')
        .replace(/>/g, a + 'gt;')
        .replace(/"/g, a + 'quot;')
        .replace(/'/g, a + '#39;');
    }

    function routeDotColor(rt) {
      const r = String(rt || '').trim().toUpperCase();
      if (['115', '115C', '22'].includes(r)) return '#dc2626';
      if (r === 'W6') return '#059669';
      return '#2563eb';
    }

    function setRouteFilter(routeCode) {
      const raw = String(routeCode || '').trim().toUpperCase();
      if (!raw || raw === 'ALL') {
        currentRoute = 'all';
      } else {
        currentRoute = (currentRoute === raw) ? 'all' : raw;
      }
      syncUrlState('push');
      if (typeof latestData !== 'undefined' && latestData) render();
    }

    function showAllForCurrentFilter() {
      currentTab = 'all';
      document.querySelectorAll('.pill-bar .pill[data-tab]').forEach(p => {
        const isAct = p.dataset.tab === 'all';
        p.classList.toggle('active', isAct);
        p.setAttribute('aria-pressed', isAct ? 'true' : 'false');
      });
      syncUrlState('push');
      if (typeof latestData !== 'undefined' && latestData) render();
    }

    function resetBusFilters() {
      currentTab = 'all';
      currentRoute = 'all';
      busSearchQuery = '';
      const inp = document.getElementById('busSearchInput');
      if (inp) inp.value = '';
      const clearBtn = document.getElementById('busSearchClear');
      if (clearBtn) clearBtn.style.display = 'none';
      document.querySelectorAll('.pill-bar .pill[data-tab]').forEach(p => {
        const isAct = p.dataset.tab === 'all';
        p.classList.toggle('active', isAct);
        p.setAttribute('aria-pressed', isAct ? 'true' : 'false');
      });
      syncUrlState('push');
      if (typeof latestData !== 'undefined' && latestData) render();
    }

    function syncUrlState(mode) {
      try {
        const params = new URLSearchParams(window.location.search);
        if (currentTab && currentTab !== 'all' && VALID_TABS.has(currentTab)) {
          params.set('tab', currentTab);
        } else {
          params.delete('tab');
        }
        if (currentRoute && currentRoute !== 'all') {
          params.set('route', currentRoute);
        } else {
          params.delete('route');
        }
        const trimmedQ = (busSearchQuery || '').trim();
        if (trimmedQ) {
          params.set('q', trimmedQ);
        } else {
          params.delete('q');
        }
        const qs = params.toString();
        const nextUrl = window.location.pathname + (qs ? `?${qs}` : '') + window.location.hash;
        const currUrl = window.location.pathname + window.location.search + window.location.hash;
        if (nextUrl === currUrl) return;
        if (mode === 'push') {
          window.history.pushState(null, '', nextUrl);
        } else {
          window.history.replaceState(null, '', nextUrl);
        }
      } catch (e) {}
    }

    function applyUrlState(shouldRender) {
      const params = new URLSearchParams(window.location.search);
      const rawTab = (params.get('tab') || 'all').toLowerCase().trim();
      currentTab = VALID_TABS.has(rawTab) ? rawTab : 'all';
      document.querySelectorAll('.pill-bar .pill[data-tab]').forEach(p => {
        const isAct = p.dataset.tab === currentTab;
        p.classList.toggle('active', isAct);
        p.setAttribute('aria-pressed', isAct ? 'true' : 'false');
      });
      const rawRoute = (params.get('route') || '').trim().toUpperCase().slice(0, 12);
      currentRoute = (rawRoute && rawRoute !== 'ALL') ? rawRoute : 'all';
      const rawQ = (params.get('q') || '').slice(0, 60);
      busSearchQuery = rawQ;
      const inp = document.getElementById('busSearchInput');
      if (inp && inp.value !== rawQ) inp.value = rawQ;
      const clearBtn = document.getElementById('busSearchClear');
      if (clearBtn) clearBtn.style.display = rawQ.trim() ? 'inline-flex' : 'none';
      if (shouldRender && typeof latestData !== 'undefined' && latestData) render();
    }

    function onBusSearchInput(val) {
      busSearchQuery = String(val || '');
      const clearBtn = document.getElementById('busSearchClear');
      if (clearBtn) clearBtn.style.display = busSearchQuery.trim() ? 'inline-flex' : 'none';
      syncUrlState('replace');
      if (typeof latestData !== 'undefined' && latestData) render();
    }
    function clearBusSearch() {
      const inp = document.getElementById('busSearchInput');
      if (inp) {
        inp.value = '';
        inp.focus();
      }
      onBusSearchInput('');
    }

function getVoted() {
      try { return JSON.parse(localStorage.getItem(VOTED_KEY) || '{}'); } catch (e) { return {}; }
    }

    function setTab(tab, el) {
      const safeTab = VALID_TABS.has(tab) ? tab : 'all';
      currentTab = safeTab;
      document.querySelectorAll('.pill-bar .pill[data-tab]').forEach(p => {
        p.classList.remove('active');
        p.setAttribute('aria-pressed', 'false');
      });
      const target = el || document.querySelector(`.pill-bar .pill[data-tab="${safeTab}"]`);
      if (target) {
        target.classList.add('active');
        target.setAttribute('aria-pressed', 'true');
      }
      syncUrlState('push');
      if (typeof latestData !== 'undefined' && latestData) render();
    }

    window.addEventListener('popstate', () => applyUrlState(true));
    applyUrlState(false);

    function showToast(msg) {
      const t = document.getElementById('toast');
      t.textContent = msg;
      t.style.display = 'block';
      setTimeout(() => { t.style.display = 'none'; }, 2400);
    }

    async function sendVerify(tripId, serviceDate, route, stopName, status, verdict) {
      const vKey = `${serviceDate}|${tripId}`;
      const voted = getVoted();
      const rawPrev = voted[vKey];
      const prevVerdict = rawPrev ? (typeof rawPrev === 'string' ? rawPrev : (rawPrev.verdict || '')) : '';
      const prevStatus = (rawPrev && typeof rawPrev === 'object' && rawPrev.api_status) ? rawPrev.api_status : status;
      const isUndo = (verdict === 'UNDO') || (prevVerdict && verdict === prevVerdict);
      const sendVerdict = isUndo ? 'UNDO' : verdict;
      if (isUndo && !prevVerdict) {
        return;
      }
      window._mcgPendingVotes = window._mcgPendingVotes || {};
      if (window._mcgPendingVotes[vKey]) {
        return;
      }
      window._mcgPendingVotes[vKey] = true;
      try {
        const res = await fetch('/api/verify', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            trip_id: tripId,
            service_date: serviceDate,
            route: route,
            stop_name: stopName,
            api_status: status,
            prev_verdict: prevVerdict,
            prev_api_status: prevStatus,
            verdict: sendVerdict
          })
        });
        if (res.ok) {
          const out = await res.json();
          if (isUndo) {
            delete voted[vKey];
          } else {
            const nowObj = new Date();
            const hh = String(nowObj.getHours()).padStart(2, '0');
            const mm = String(nowObj.getMinutes()).padStart(2, '0');
            voted[vKey] = { verdict: verdict, time: `${hh}:${mm}`, api_status: status };
          }
          try { localStorage.setItem(VOTED_KEY, JSON.stringify(voted)); } catch (e) {}
          const delta = (typeof out.delta === 'number') ? out.delta : (isUndo ? -1 : (prevVerdict ? 0 : 1));
          if (latestData) {
            if (!latestData.crowd_tallies) latestData.crowd_tallies = {};
            latestData.crowd_tallies[vKey] = out.tally || { ARRIVED: 0, GHOST: 0, FULL: 0, FULL_ACTIVE: 0, FULL_EXPIRES_AT: 0, FULL_LAST_AT: 0, ARRIVED_ACTIVE: 0, ARRIVED_LAST_AT: 0 };
            if (latestData.buses) {
              latestData.buses.forEach(b => {
                if (b.trip_id === tripId && b.service_date === serviceDate) {
                  b.crowd = out.tally;
                }
              });
            }
            if (latestData.analytics && latestData.analytics.totals && typeof latestData.analytics.totals.crowd_reports === 'number') {
              latestData.analytics.totals.crowd_reports = Math.max(0, latestData.analytics.totals.crowd_reports + delta);
            }
            if (latestData.stats && typeof latestData.stats.verifications === 'number') {
              latestData.stats.verifications = Math.max(0, latestData.stats.verifications + delta);
            }
            render();
          }
          const rStr = String(route || '');
          let toastMsg;
          if (isUndo) {
            toastMsg = 'Vote canceled';
          } else {
            const verb = prevVerdict ? 'Switched to' : 'Logged';
            if (rStr.startsWith('Transfer ')) {
              toastMsg = verdict === 'ARRIVED' ? `${verb}: Caught Train` : `${verb}: Missed Train`;
            } else if (rStr === 'Irish Rail') {
              toastMsg = verdict === 'ARRIVED' ? `${verb}: Train Departed` : `${verb}: Train Delayed / Canceled`;
            } else {
              if (verdict === 'ARRIVED') toastMsg = `${verb}: Bus Arrived`;
              else if (verdict === 'FULL') toastMsg = `${verb}: Left behind / drove past (8m note)`;
              else toastMsg = `${verb}: Ghost Bus`;
            }
          }
          showToast(toastMsg);
        }
      } catch (e) {
        showToast('Network error saving report');
      } finally {
        delete window._mcgPendingVotes[vKey];
      }
    }

    function statusBadge(b) {
      if (b.crowd.GHOST > 0 && ['SILENT_GHOST_RISK', 'CANCELED', 'STALLED_GHOST', 'SCHEDULED'].includes(b.status)) {
        return `<span class="tag tag-ghost">CONFIRMED NO-SHOW (${b.crowd.GHOST})</span>`;
      }
      if (b.crowd.ARRIVED > 0 && !b.has_gps) {
        return `<span class="tag tag-delay">ARRIVED \u2022 GPS OFF (${b.crowd.ARRIVED})</span>`;
      }
      if (b.crowd.ARRIVED > 0 && b.has_gps) {
        return `<span class="tag tag-live">CONFIRMED ARRIVED (${b.crowd.ARRIVED})</span>`;
      }
      if (b.status === 'UNTRACKED_OPERATOR') return '<span class="tag tag-sched">NO LIVE GPS ON ROUTE</span>';
      if (b.status === 'CANCELED') return '<span class="tag tag-ghost">CANCELED</span>';
      if (b.status === 'SILENT_GHOST_RISK') return '<span class="tag tag-ghost">NO GPS \u2022 LIKELY NO-SHOW</span>';
      if (b.status === 'STALLED_GHOST') return '<span class="tag tag-ghost">STUCK ETA \u2022 LIKELY NO-SHOW</span>';
      if (b.status === 'STALE_GPS') return '<span class="tag tag-ghost">GPS FROZEN (5M+ AGO)</span>';
      const distTxt = (b.distance_km !== null && b.distance_km !== undefined) ? ` \u2022 ${b.distance_km} km away` : '';
      const lagTxt = (b.gps_eta_mins !== null && b.gps_eta_mins !== undefined && b.gps_eta_mins >= b.mins_away + 5)
        ? ` (~${b.gps_eta_mins}m away)`
        : '';
      if (b.status === 'HEAVY_DELAY') return `<span class="tag tag-delay">+${b.delay_mins}m LATE${distTxt}${lagTxt}</span>`;
      if (b.status === 'GPS_LIVE') {
        const d = b.delay_mins > 0 ? ` (+${b.delay_mins}m)` : ' (On time)';
        return `<span class="tag tag-live">GPS LIVE${d}${distTxt}${lagTxt}</span>`;
      }
      if (b.trip_started) {
        const dTxt = b.delay_mins > 0 ? ` (+${b.delay_mins}m)` : '';
        return `<span class="tag tag-sched">TIMETABLE ACTIVE (NO GPS)${dTxt}</span>`;
      }
      return '<span class="tag tag-sched">SCHEDULED (NOT STARTED)</span>';
    }

    function flowBadge(b) {
      if (b.pickup_type === '1') return '<span class="tag tag-sched">DROP-OFF ONLY</span>';
      if (b.drop_off_type === '1') return '<span class="tag tag-hist">PICK-UP ONLY</span>';
      if (b.maynooth_flow === 'OUTBOUND') return '<span class="tag tag-hist">LEAVING MAYNOOTH</span>';
      if (b.maynooth_flow === 'INBOUND') return '<span class="tag tag-sched">TO MAYNOOTH</span>';
      return '<span class="tag tag-sched">PASSING THROUGH</span>';
    }

    function formatRole(role) {
      if (role === 'TERMINUS') return '<span class="role-note">\u2022 Ends Here (Drop-off)</span>';
      if (role === 'ORIGIN') return '\u2022 Starts Here';
      return '\u2022 Passing Stop';
    }

    function ghostRiskBadge(b) {
      const highStatuses = ['CANCELED', 'SILENT_GHOST_RISK', 'CROWD_CONFIRMED_GHOST', 'STALE_GPS', 'STALLED_GHOST'];
      if (highStatuses.includes(b.status) || (b.crowd && b.crowd.GHOST > 0)) {
        return '<span class="tag tag-risk-high">No-Show Risk: High</span>';
      }
      const histGhosts = (b.history && b.history.ghosts) ? b.history.ghosts : 0;
      const delayMins = Number(b.delay_mins || 0);
      if (b.status === 'HEAVY_DELAY' || delayMins >= 7 || histGhosts >= 5 || !b.has_gps) {
        return '<span class="tag tag-risk-med">No-Show Risk: Medium</span>';
      }
      return '<span class="tag tag-risk-low">No-Show Risk: Low</span>';
    }

    function buildTfiComparison(b) {
      const highStatuses = ['CANCELED', 'SILENT_GHOST_RISK', 'CROWD_CONFIRMED_GHOST', 'STALE_GPS', 'STALLED_GHOST'];
      const delayMins = Math.round(Number(b.delay_mins || 0));
      if (b.status === 'CANCELED') {
        return `<div class="tfi-compare"><strong>Official app:</strong> ${b.sched_time} \u2022 <strong>Live check:</strong> Canceled</div>`;
      }
      if (highStatuses.includes(b.status)) {
        const tfiClaim = b.mins_away <= 1 ? 'Due' : `${b.sched_time}`;
        return `<div class="tfi-compare"><strong>Official app:</strong> ${tfiClaim} \u2022 <strong>Live check:</strong> No GPS (likely no-show)</div>`;
      }
      if (delayMins >= 3) {
        const tfiClaim = b.mins_away <= 1 ? 'Due' : `Sched ${b.sched_time}`;
        return `<div class="tfi-compare"><strong>Official app:</strong> ${tfiClaim} \u2022 <strong>Real ETA:</strong> ${b.pred_time} (+${delayMins}m late)</div>`;
      }
      return '';
    }

    let analyticsRange = 'all';

    function setAnalyticsRange(rangeId) {
      analyticsRange = rangeId || 'all';
      if (typeof latestData !== 'undefined' && latestData && latestData.analytics) {
        renderAnalytics();
      }
    }

    function shiftIsoDate(isoDate, deltaDays) {
      const parts = String(isoDate || '').split('-').map(Number);
      if (parts.length !== 3 || parts.some(n => !Number.isFinite(n))) return '';
      const dt = new Date(Date.UTC(parts[0], parts[1] - 1, parts[2] + deltaDays));
      return dt.toISOString().slice(0, 10);
    }

    function buildAnalyticsView(a, rangeId) {
      const baseT = a.totals || {};
      const daily = a.daily || null;
      const allDates = daily ? Object.keys(daily).sort() : [];
      const evalDates = allDates.filter(d => Number((daily[d] && daily[d].ev) || 0) > 0);
      const anchorDate = evalDates.length ? evalDates[evalDates.length - 1] : (allDates.length ? allDates[allDates.length - 1] : '');

      const hasDaily = Boolean(daily && allDates.length && rangeId && rangeId !== 'all' && anchorDate);
      if (!hasDaily) {
        const sg = Number(baseT.silent_ghosts || 0);
        const st = Number(baseT.stalled_ghosts || 0);
        const oc = Number(baseT.official_canceled || 0);
        const rawG = sg + st + oc;
        const tripG = (typeof baseT.ghost_or_cancel === 'number') ? Number(baseT.ghost_or_cancel) : rawG;
        const ev = Number(baseT.total_evaluated || 0);
        const gPct = (typeof baseT.ghost_rate_pct === 'number')
          ? baseT.ghost_rate_pct.toFixed(1)
          : (ev ? ((tripG / ev) * 100).toFixed(1) : '0.0');
        const rangeLabel = evalDates.length
          ? `${evalDates[0]} to ${evalDates[evalDates.length - 1]} (${evalDates.length} active ${evalDates.length === 1 ? 'day' : 'days'})`
          : '';
        return {
          t: baseT,
          routes: a.routes || [],
          operators: a.operators || [],
          silentGhosts: sg,
          stalledGhosts: st,
          officialCanceled: oc,
          rawGhostEvents: rawG,
          tripGhosts: tripG,
          ghostRatePct: gPct,
          transferVal: String(baseT.transfer_risks || 0),
          transferLbl: 'Tight / Missed Train Transfers',
          rangeLabel,
          undatedNote: '',
          hasDaily: Boolean(daily && allDates.length),
        };
      }

      let startDate = evalDates[0] || allDates[0];
      if (rangeId === '7d') startDate = shiftIsoDate(anchorDate, -6);
      else if (rangeId === '14d') startDate = shiftIsoDate(anchorDate, -13);
      else if (rangeId === 'month') startDate = `${anchorDate.slice(0, 7)}-01`;

      const picked = allDates.filter(d => d >= startDate && d <= anchorDate);
      let ev = 0, gh = 0, dl = 0, cl = 0, sg = 0, oc = 0, st = 0, tr = 0;
      let ct = 0, cg = 0, cf = 0, ca = 0, cu = 0;
      let activeDays = 0;
      const rMap = {};
      const oMap = {};

      picked.forEach(d => {
        const b = daily[d] || {};
        const dEv = Number(b.ev || 0);
        if (dEv > 0) activeDays += 1;
        ev += dEv;
        gh += Number(b.gh || 0);
        dl += Number(b.dl || 0);
        cl += Number(b.cl || 0);
        sg += Number(b.sg || 0);
        oc += Number(b.oc || 0);
        st += Number(b.st || 0);
        tr += Number(b.tr || 0);
        ct += Number(b.ct || 0);
        cg += Number(b.cg || 0);
        cf += Number(b.cf || 0);
        ca += Number(b.ca || 0);
        cu += Number(b.cu || 0);

        Object.entries(b.routes || {}).forEach(([rt, arr]) => {
          if (!rMap[rt]) rMap[rt] = [0, 0, 0, 0];
          rMap[rt][0] += Number(arr[0] || 0);
          rMap[rt][1] += Number(arr[1] || 0);
          rMap[rt][2] += Number(arr[2] || 0);
          rMap[rt][3] += Number(arr[3] || 0);
        });
        Object.entries(b.ops || {}).forEach(([op, arr]) => {
          if (!oMap[op]) oMap[op] = [0, 0, 0];
          oMap[op][0] += Number(arr[0] || 0);
          oMap[op][1] += Number(arr[1] || 0);
          oMap[op][2] += Number(arr[2] || 0);
        });
      });

      const routes = Object.entries(rMap)
        .filter(([, arr]) => arr[0] > 0)
        .map(([rt, arr]) => ({
          route: rt,
          evaluated: arr[0],
          total: arr[0],
          ghosts: arr[1],
          delays: arr[2],
          ghost_rate_pct: Number(((arr[1] / arr[0]) * 100).toFixed(1)),
          otp_pct: Number(((arr[3] / arr[0]) * 100).toFixed(1)),
        }))
        .sort((x, y) => y.evaluated - x.evaluated);

      const operators = Object.entries(oMap)
        .filter(([, arr]) => arr[0] > 0)
        .map(([op, arr]) => ({
          operator: op,
          total: arr[0],
          ghosts: arr[1],
          delays: arr[2],
        }))
        .sort((x, y) => y.total - x.total);

      const gPct = ev > 0 ? ((gh / ev) * 100).toFixed(1) : '0.0';
      const otpPct = ev > 0 ? Number(((cl / ev) * 100).toFixed(1)) : 0.0;
      const undated = Number(baseT.undated_transfer_risks || 0);
      const transferVal = (tr === 0 && undated > 0) ? '-' : String(tr);
      const transferLbl = (tr === 0 && undated > 0)
        ? 'Tight / Missed Transfers (older rows undated)'
        : (undated > 0 ? 'Tight / Missed Transfers (dated rows)' : 'Tight / Missed Train Transfers');
      const rangeLabel = `${startDate} to ${anchorDate} (${activeDays} active ${activeDays === 1 ? 'day' : 'days'})`;
      const undatedNote = undated > 0
        ? ` Note: ${undated} older transfer rows have no timestamp (All time only).`
        : '';

      return {
        t: {
          total_evaluated: ev,
          clean_trips: cl,
          ghost_or_cancel: gh,
          heavy_delays: dl,
          otp_pct: otpPct,
          ghost_rate_pct: Number(gPct),
          crowd_total: ct,
          crowd_confirmed_ghosts: cg,
          crowd_gps_faults: cf,
          crowd_verified_arrived: ca,
          crowd_full_pass_ups: cu,
        },
        routes,
        operators,
        silentGhosts: sg,
        stalledGhosts: st,
        officialCanceled: oc,
        rawGhostEvents: sg + oc + st,
        tripGhosts: gh,
        ghostRatePct: gPct,
        transferVal,
        transferLbl,
        rangeLabel,
        undatedNote,
        hasDaily: true,
      };
    }

    function renderAnalytics() {
      const a = latestData.analytics;
      const view = buildAnalyticsView(a, analyticsRange);
      const t = view.t;
      const silentGhosts = view.silentGhosts;
      const stalledGhosts = view.stalledGhosts;
      const officialCanceled = view.officialCanceled;
      const rawGhostEvents = view.rawGhostEvents;
      const tripGhosts = view.tripGhosts;
      const ghostRatePct = view.ghostRatePct;
      const ghostWord = Number(t.crowd_confirmed_ghosts || 0) === 1 ? 'Ghost' : 'Ghosts';
      const faultWord = Number(t.crowd_gps_faults || 0) === 1 ? 'GPS Fault' : 'GPS Faults';
      const fullReports = Number(t.crowd_full_pass_ups || 0);
      const rangeOpts = [
        { id: 'all', label: 'All time' },
        { id: '7d', label: 'Last 7 days' },
        { id: '14d', label: 'Last 14 days' },
        { id: 'month', label: 'This month' },
      ];
      const rangeBarHtml = view.hasDaily ? `
        <div class="pill-bar" style="margin:6px 0 10px;align-items:center;flex-wrap:wrap">
          ${rangeOpts.map(opt => {
            const active = analyticsRange === opt.id;
            return `<button type="button" class="pill${active ? ' active' : ''}" aria-pressed="${active}" onclick="setAnalyticsRange('${opt.id}')">${opt.label}</button>`;
          }).join('')}
          ${view.rangeLabel ? `<span class="sub" style="margin-left:4px">${view.rangeLabel}</span>` : ''}
        </div>` : '';
      const busRoutesOnly = (view.routes || []).filter(r => String(r.route || '').toLowerCase() !== 'rail');
      const maxRouteTotal = busRoutesOnly.length ? Math.max(...busRoutesOnly.map(r => r.total)) : 1;

      const barsHtml = busRoutesOnly.map(r => {
        const gPct = Math.round((r.ghosts / maxRouteTotal) * 100);
        const dPct = Math.round((r.delays / maxRouteTotal) * 100);
        return `
          <div class="bar-row">
            <div class="bar-head">
              <strong>Route ${r.route}</strong>
              <span class="sub">${r.ghosts} ghost (${r.ghost_rate_pct}%) • ${r.delays} delay • ${r.otp_pct}% OTP (${r.evaluated} trips)</span>
            </div>
            <div class="bar-track">
              <div class="bar-ghost" style="width:${gPct}%"></div>
              <div class="bar-delay" style="width:${dPct}%"></div>
            </div>
          </div>
        `;
      }).join('') || '<div class="sub">No baseline events logged yet.</div>';

      const maxOpTotal = (view.operators && view.operators.length) ? Math.max(...view.operators.map(o => o.total)) : 1;
      const opBarsHtml = (view.operators || []).map(o => {
        const gPct = Math.round((o.ghosts / maxOpTotal) * 100);
        const dPct = Math.round((o.delays / maxOpTotal) * 100);
        return `
          <div class="bar-row">
            <div class="bar-head">
              <strong>${o.operator}</strong>
              <span class="sub">${o.ghosts} ghost/cancel • ${o.delays} heavy delays</span>
            </div>
            <div class="bar-track">
              <div class="bar-ghost" style="width:${gPct}%"></div>
              <div class="bar-delay" style="width:${dPct}%"></div>
            </div>
          </div>
        `;
      }).join('') || '<div class="sub">No operator events logged yet.</div>';

      document.getElementById('analyticsView').innerHTML = `
        <div class="section-title">Maynooth service reliability summary (${t.total_evaluated} Scheduled Trips Evaluated)</div>
        ${rangeBarHtml}
        <div class="kpi-grid">
          <div class="kpi-card">
            <div class="kpi-val" style="color:var(--green)">${t.otp_pct}%</div>
            <div class="kpi-lbl">On-Time Performance (${t.clean_trips} of ${t.total_evaluated} clean)</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-val" style="color:var(--red)">${ghostRatePct}%</div>
            <div class="kpi-lbl">Ghost / Cancel Rate (${tripGhosts} of ${t.total_evaluated} trips)</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-val" style="color:var(--red)">${rawGhostEvents}</div>
            <div class="kpi-lbl">Raw ghost alerts (${silentGhosts} silent • ${stalledGhosts} stalled/frozen • ${officialCanceled} canceled)</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-val" style="color:var(--amber)">${t.heavy_delays}</div>
            <div class="kpi-lbl">Heavy Delays (10+ mins)</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-val">${view.transferVal}</div>
            <div class="kpi-lbl">${view.transferLbl}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-val" style="color:var(--green)">${t.crowd_total}</div>
            <div class="kpi-lbl">Commuter reports (${t.crowd_confirmed_ghosts} ${ghostWord} • ${t.crowd_gps_faults} ${faultWord} • ${fullReports} Full)</div>
          </div>
        </div>
        <div class="sub" style="margin:6px 2px 12px">Rates count each scheduled trip once. Raw ghost alerts count every logged warning event, so one troubled trip can appear more than once.${view.undatedNote}</div>

        <div class="section-title">Reliability by route (red = no-show/canceled, amber = 10m+ late)</div>
        <div class="chart-card">${barsHtml}</div>

        <div class="section-title">Reliability by operator</div>
        <div class="chart-card">${opBarsHtml}</div>

        <div class="section-title">Download reliability data (CSV)</div>
        <div class="pill-bar">
          <a class="pill" href="/api/export/daily_summary.csv" style="text-decoration:none">daily_summary.csv</a>
          <a class="pill" href="/api/export/baseline_events.csv" style="text-decoration:none">baseline_events.csv</a>
          <a class="pill" href="/api/export/transfer_alerts.csv" style="text-decoration:none">transfer_alerts.csv</a>
          <a class="pill" href="/api/export/crowd_reports.csv" style="text-decoration:none">crowd_reports.csv</a>
        </div>
      `;
    }

        function hhmmToMins(hhmm) {
      if (!hhmm || !hhmm.includes(':')) return null;
      const parts = hhmm.split(':');
      const h = parseInt(parts[0], 10);
      const m = parseInt(parts[1], 10);
      if (Number.isNaN(h) || Number.isNaN(m)) return null;
      return h * 60 + m;
    }

    function getWalkBuffer() {
      const saved = Number(localStorage.getItem('mcg_walk_buffer'));
      return saved === 6 ? 6 : 3;
    }

    function setWalkBuffer(mins) {
      const val = mins === 6 ? 6 : 3;
      localStorage.setItem('mcg_walk_buffer', String(val));
      const b3 = document.getElementById('walk3Btn');
      const b6 = document.getElementById('walk6Btn');
      if (b3) { b3.classList.toggle('active', val === 3); b3.setAttribute('aria-pressed', String(val === 3)); }
      if (b6) { b6.classList.toggle('active', val === 6); b6.setAttribute('aria-pressed', String(val === 6)); }
      if (typeof renderHeroBanner === 'function') renderHeroBanner();
      if (typeof render === 'function') render();
    }

    function applyThemeUI(isLight) {
      const btn = document.getElementById('themeToggleBtn');
      if (!btn) return;
      btn.classList.toggle('active-a11y', isLight);
      btn.setAttribute('aria-pressed', String(isLight));
      btn.setAttribute('aria-label', isLight ? 'Switch to dark mode' : 'Switch to light mode');
      btn.title = isLight ? 'Switch to dark mode' : 'Switch to light mode';
      btn.textContent = isLight ? 'Dark' : 'Light';
    }

    function toggleTheme() {
      const isLight = document.documentElement.classList.toggle('light-mode');
      try { localStorage.setItem('mcg_theme', isLight ? 'light' : 'dark'); } catch (e) {}
      applyThemeUI(isLight);
    }

    function toggleLargeText() {
      const on = document.documentElement.classList.toggle('large-text');
      localStorage.setItem('mcg_large_text', on ? '1' : '0');
      const btn = document.getElementById('largeTextBtn');
      if (btn) {
        btn.classList.toggle('active-a11y', on);
        btn.setAttribute('aria-pressed', String(on));
      }
    }

    (function initA11yPrefs() {
      let savedTheme = null;
      try { savedTheme = localStorage.getItem('mcg_theme'); } catch (e) {}
      const startLight = savedTheme === 'light';
      document.documentElement.classList.toggle('light-mode', startLight);
      applyThemeUI(startLight);
      if (localStorage.getItem('mcg_large_text') === '1') {
        document.documentElement.classList.add('large-text');
        const btn = document.getElementById('largeTextBtn');
        if (btn) { btn.classList.add('active-a11y'); btn.setAttribute('aria-pressed', 'true'); }
      }
      const w = getWalkBuffer();
      const b3 = document.getElementById('walk3Btn');
      const b6 = document.getElementById('walk6Btn');
      if (b3) { b3.classList.toggle('active', w === 3); b3.setAttribute('aria-pressed', String(w === 3)); }
      if (b6) { b6.classList.toggle('active', w === 6); b6.setAttribute('aria-pressed', String(w === 6)); }
    })();

    function renderHeroBanner() {
      const box = document.getElementById('heroGuardBanner');
      if (!box || !latestData) return;

      const buses = latestData.buses || [];
      const trains = latestData.trains || [];
      const ghostStatuses = ['CANCELED', 'SILENT_GHOST_RISK', 'CROWD_CONFIRMED_GHOST', 'STALE_GPS', 'STALLED_GHOST'];
      const todayStr = (latestData.service_date)
        || (buses[0] && buses[0].service_date)
        || new Date().toISOString().slice(0, 10);

      let cls = 'hero-safe';
      let pill = 'ALL CLEAR';
      let meta = 'Live Connection Guard';
      let msg = `Tracking ${buses.length} Maynooth buses and ${trains.length} trains. All connections look good.`;
      let activeTransferCheck = null;

      const walkReq = getWalkBuffer();

      // Priority 1: Check explicit transfer alerts using the user's chosen walk time (3m or 6m)
      const riskyTransfer = buses.find(b => b.transfer_alert && (ghostStatuses.includes(b.status) || b.transfer_alert.buffer_mins < walkReq));
      const tightTransfer = buses.find(b => b.transfer_alert && b.transfer_alert.buffer_mins >= walkReq && b.transfer_alert.buffer_mins <= walkReq + 2);

      if (riskyTransfer) {
        const ta = riskyTransfer.transfer_alert;
        cls = 'hero-risk';
        pill = 'CONNECTION AT RISK';
        meta = `Route ${riskyTransfer.route} (${walkReq}m walk)`;
        const reason = riskyTransfer.status === 'CANCELED'
          ? 'officially canceled'
          : (ghostStatuses.includes(riskyTransfer.status)
              ? 'missing live GPS (likely no-show)'
              : (ta.buffer_mins < walkReq && (riskyTransfer.delay_mins || 0) < 3
                  ? `only leaves ${ta.buffer_mins} min (under your ${walkReq} min walk setting)`
                  : `running +${Math.round(riskyTransfer.delay_mins || 0)} min late (${ta.buffer_mins} min gap vs ${walkReq} min walk)`));
        const backupTxt = ta.backup_train ? ` Next safe option: ${ta.backup_train}.` : '';
        msg = `Route ${riskyTransfer.route} is ${reason}. Likely to miss the ${ta.train_dep} train to ${ta.train_dest}.${backupTxt}`;
        activeTransferCheck = {
          busRoute: riskyTransfer.route,
          trainDep: ta.train_dep,
          trainDest: ta.train_dest,
          status: riskyTransfer.status || 'CONNECTION_AT_RISK'
        };
      } else if (tightTransfer) {
        const ta = tightTransfer.transfer_alert;
        cls = 'hero-warn';
        pill = 'TIGHT CONNECTION';
        meta = `${ta.buffer_mins}m gap (${walkReq}m walk)`;
        msg = `Route ${tightTransfer.route} arrives ${tightTransfer.pred_time}, leaving ${ta.buffer_mins} min for the ${ta.train_dep} train to ${ta.train_dest} (${walkReq} min walk).`;
        activeTransferCheck = {
          busRoute: tightTransfer.route,
          trainDep: ta.train_dep,
          trainDest: ta.train_dest,
          status: 'TIGHT_CONNECTION'
        };
      } else {
        // Priority 2: Pair the next active boardable bus with the next departing train
        const nextBus = buses.find(b => b.pickup_type !== '1' && b.stop_role !== 'TERMINUS' && !ghostStatuses.includes(b.status));
        const ghostBus = buses.find(b => b.pickup_type !== '1' && b.stop_role !== 'TERMINUS' && ghostStatuses.includes(b.status));

        if (nextBus && trains.length > 0) {
          const bMins = hhmmToMins(nextBus.pred_time);
          let matchedTrain = null;
          let buffer = null;
          for (const tr of trains) {
            const tMins = hhmmToMins(tr.exp_depart);
            if (bMins !== null && tMins !== null) {
              let diff = tMins - bMins;
              if (diff < -720) diff += 1440;
              if (diff >= 1 && diff <= 40) {
                matchedTrain = tr;
                buffer = diff;
                break;
              }
            }
          }
          if (matchedTrain && buffer !== null) {
            if (buffer < walkReq) {
              cls = 'hero-risk';
              pill = 'CONNECTION AT RISK';
              meta = `${buffer}m gap (need ${walkReq}m)`;
              msg = `Route ${nextBus.route} arrives ${nextBus.pred_time}, leaving ${buffer} min for the ${matchedTrain.exp_depart} train to ${matchedTrain.destination} (under your ${walkReq} min walk setting).`;
              activeTransferCheck = {
                busRoute: nextBus.route,
                trainDep: matchedTrain.exp_depart,
                trainDest: matchedTrain.destination,
                status: 'CONNECTION_AT_RISK'
              };
            } else if (buffer <= walkReq + 2) {
              cls = 'hero-warn';
              pill = 'TIGHT CONNECTION';
              meta = `${buffer}m gap (${walkReq}m walk)`;
              msg = `Route ${nextBus.route} arrives ${nextBus.pred_time}, train to ${matchedTrain.destination} departs ${matchedTrain.exp_depart} (${buffer} min buffer, ${walkReq}m walk).`;
              activeTransferCheck = {
                busRoute: nextBus.route,
                trainDep: matchedTrain.exp_depart,
                trainDest: matchedTrain.destination,
                status: 'TIGHT_CONNECTION'
              };
            } else {
              cls = 'hero-safe';
              pill = 'CONNECTION SAFE';
              meta = `${buffer} min buffer`;
              msg = `Route ${nextBus.route} arrives ${nextBus.pred_time}, train to ${matchedTrain.destination} departs ${matchedTrain.exp_depart} (${buffer} min buffer).`;
            }
          } else if (ghostBus) {
            cls = 'hero-risk';
            pill = 'NO-SHOW ALERT';
            meta = `Route ${ghostBus.route}`;
            const backupTxt = ghostBus.backup_bus ? ` Next option: ${ghostBus.backup_bus}.` : '';
            msg = `Route ${ghostBus.route} (${ghostBus.sched_time} to ${ghostBus.headsign}) has no live GPS signal and may not show.${backupTxt}`;
          }
        } else if (ghostBus) {
          cls = 'hero-risk';
          pill = 'NO-SHOW ALERT';
          meta = `Route ${ghostBus.route}`;
          const backupTxt = ghostBus.backup_bus ? ` Next option: ${ghostBus.backup_bus}.` : '';
          msg = `Route ${ghostBus.route} (${ghostBus.sched_time} to ${ghostBus.headsign}) has no live GPS signal and may not show.${backupTxt}`;
        }
      }

      let transferVerifyHtml = '';
      if (activeTransferCheck) {
        const voted = getVoted();
        const xferRoute = `Transfer ${activeTransferCheck.busRoute} -> ${activeTransferCheck.trainDep}`;
        const xferTripId = `xfer|${activeTransferCheck.busRoute}|${activeTransferCheck.trainDep}|${activeTransferCheck.trainDest}`;
        const xferKey = `${todayStr}|${xferTripId}`;
        const rawXferVote = voted[xferKey];
        const xferVote = rawXferVote ? (typeof rawXferVote === 'string' ? rawXferVote : (rawXferVote.verdict || '')) : '';
        const xferDisabled = '';
        const xferTally = (latestData.crowd_tallies && latestData.crowd_tallies[xferKey]) || { ARRIVED: 0, GHOST: 0 };
        const xferTallyCls = xferTally.GHOST > 0 ? 'tally-bad' : (xferTally.ARRIVED > 0 ? 'tally-ok' : 'tally-muted');
        transferVerifyHtml = `
          <div class="hero-verify-row" style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-top:10px;padding-top:8px;border-top:1px solid rgba(255,255,255,0.12);flex-wrap:wrap;">
            <span class="xfer-tally-label ${xferTallyCls}" style="font-size:12px;font-weight:600;">Platform check: ${xferTally.ARRIVED} caught • ${xferTally.GHOST} missed</span>
            <div class="verify-pills">
              <button type="button" class="btn btn-ok ${xferVote === 'ARRIVED' ? 'btn-voted btn-pop' : ''}" ${xferDisabled} title="${xferVote === 'ARRIVED' ? 'Tap again to undo' : (xferVote === 'GHOST' ? 'Tap to switch' : '')}" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(xferTripId)}'),'${todayStr}',decodeURIComponent('${encodeURIComponent(xferRoute)}'),'Maynooth Station Transfer','${activeTransferCheck.status}','ARRIVED')">${xferVote === 'ARRIVED' ? '✓ ' : ''}Caught train</button>
              <button type="button" class="btn btn-bad ${xferVote === 'GHOST' ? 'btn-voted btn-pop' : ''}" ${xferDisabled} title="${xferVote === 'GHOST' ? 'Tap again to undo' : (xferVote === 'ARRIVED' ? 'Tap to switch' : '')}" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(xferTripId)}'),'${todayStr}',decodeURIComponent('${encodeURIComponent(xferRoute)}'),'Maynooth Station Transfer','${activeTransferCheck.status}','GHOST')">${xferVote === 'GHOST' ? '✓ ' : ''}Missed train</button>
              ${xferVote ? `<button type="button" class="btn btn-undo" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(xferTripId)}'),'${todayStr}',decodeURIComponent('${encodeURIComponent(xferRoute)}'),'Maynooth Station Transfer','${activeTransferCheck.status}','UNDO')">Undo</button>` : ''}
            </div>
          </div>
        `;
      }

      box.className = `hero-banner ${cls}`;
      box.innerHTML = `
        <div class="hero-top">
          <span class="hero-pill">${pill}</span>
          <span class="hero-meta">${meta}</span>
        </div>
        <div class="hero-msg">${msg}</div>
        ${transferVerifyHtml}
      `;
    }

    function getRouteReliabilityMap() {
      const map = {};
      const routes = (latestData && latestData.analytics && latestData.analytics.routes) ? latestData.analytics.routes : [];
      routes.forEach(r => {
        const evalCount = Number(r.evaluated || 0);
        const ghostRate = Number(r.ghost_rate_pct || 0);
        const relPct = Math.max(0, Math.min(100, Math.round(100 - ghostRate)));
        map[r.route] = {
          relPct: relPct,
          evaluated: evalCount,
          ghosts: Number(r.ghosts || 0),
          delays: Number(r.delays || 0)
        };
      });
      return map;
    }

    function renderImpactAndReliability() {
      const impactEl = document.getElementById('impactStrip');
      const stripEl = document.getElementById('routeReliabilityStrip');
      if (!latestData || !latestData.analytics) return;

      const t = latestData.analytics.totals || {};
      const totalGhosts = Number(t.silent_ghosts || 0) + Number(t.stalled_ghosts || 0) + Number(t.official_canceled || 0);
      if (impactEl) {
        impactEl.innerHTML = `
          <span><strong>${t.total_evaluated || 0}</strong> trips monitored (all-time) • <strong>${totalGhosts}</strong> no-shows or cancellations flagged</span>
          <span class="impact-verif-count">${t.crowd_total || 0} student verifications</span>
        `;
      }

      if (stripEl) {
        const routes = (latestData.analytics.routes || []).filter(r => Number(r.evaluated || 0) >= 3).slice(0, 6);
        if (routes.length === 0) {
          stripEl.style.display = 'none';
        } else {
          stripEl.style.display = 'flex';
          stripEl.innerHTML = routes.map(r => {
            const relPct = Math.max(0, Math.min(100, Math.round(100 - Number(r.ghost_rate_pct || 0))));
            const cls = relPct >= 85 ? 'rel-good' : (relPct >= 70 ? 'rel-mid' : 'rel-bad');
            return `<div class="rel-chip"><strong>Route ${r.route}</strong>: <span class="${cls}">${relPct}% reliable</span> <span style="color:var(--muted)">(${r.evaluated} trips)</span></div>`;
          }).join('');
        }
      }
    }

    function render() {
      if (!latestData) return;
      connectionErrorActive = false;
      if (latestData.updated_at && latestData.updated_at !== lastServerStamp) {
        lastServerStamp = latestData.updated_at;
        lastFreshUpdateMs = Date.now();
      } else if (!lastFreshUpdateMs) {
        lastFreshUpdateMs = Date.now();
      }
      updateStatusLine();

      const wb = document.getElementById('warnBanner');
      if (wb) {
        if (latestData.warning) {
          wb.textContent = latestData.warning;
          wb.style.display = 'block';
        } else {
          wb.style.display = 'none';
        }
      }

      if (currentTab === 'analytics') {
        document.getElementById('liveView').style.display = 'none';
        document.getElementById('analyticsView').style.display = 'block';
        renderAnalytics();
        return;
      }

      document.getElementById('liveView').style.display = 'block';
      document.getElementById('analyticsView').style.display = 'none';

      renderImpactAndReliability();
      renderHeroBanner();
      const voted = getVoted();
      const todayTrainDate = (latestData.service_date)
        || (latestData.buses && latestData.buses[0] && latestData.buses[0].service_date)
        || new Date().toISOString().slice(0, 10);
      const trainsBox = document.getElementById('trainsBox');
      trainsBox.innerHTML = latestData.trains.map((tr, idx) => {
        const schedDep = String(tr.sched_depart || tr.exp_depart || '');
        const trKey = `${todayTrainDate}|${schedDep}`;
        const rawTrVote = voted[trKey];
        const trVote = rawTrVote ? (typeof rawTrVote === 'string' ? rawTrVote : (rawTrVote.verdict || '')) : '';
        const trDisabled = '';
        const trStatus = (tr.late_mins && tr.late_mins > 0) ? `DELAYED_${tr.late_mins}M` : 'ON_TIME';
        const trStopLabel = `Maynooth Station -> ${tr.destination || 'Train'}`;
        const trTally = (latestData.crowd_tallies && latestData.crowd_tallies[trKey]) || { ARRIVED: 0, GHOST: 0 };
        const trTallyCls = trTally.GHOST > 0 ? 'tally-bad' : (trTally.ARRIVED > 0 ? 'tally-ok' : 'tally-muted');
        return `
        <div class="train-card ${idx === 0 ? 'train-primary' : 'train-secondary'}">
          ${idx === 0 ? '<div class="train-tag">Next Departure</div>' : ''}
          <div class="train-dest">To ${tr.destination}</div>
          <div class="train-meta">Dep ${tr.exp_depart} • Due in <strong>${tr.due_in}m</strong> ${tr.late_mins > 0 ? `(+${tr.late_mins}m late)` : ''}</div>
          <div class="train-tally-label ${trTallyCls}" style="font-size:11.5px;margin-top:6px;font-weight:600;">${trTally.ARRIVED} departed • ${trTally.GHOST} delayed/canceled</div>
          <div class="verify-pills" style="margin-top:6px;flex-wrap:wrap;">
            <button type="button" class="btn btn-ok ${trVote === 'ARRIVED' ? 'btn-voted btn-pop' : ''}" ${trDisabled} title="${trVote === 'ARRIVED' ? 'Tap again to undo' : (trVote === 'GHOST' ? 'Tap to switch' : '')}" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(schedDep)}'),'${todayTrainDate}','Irish Rail',decodeURIComponent('${encodeURIComponent(trStopLabel)}'),'${trStatus}','ARRIVED')">${trVote === 'ARRIVED' ? '✓ ' : ''}Departed</button>
            <button type="button" class="btn btn-bad ${trVote === 'GHOST' ? 'btn-voted btn-pop' : ''}" ${trDisabled} title="${trVote === 'GHOST' ? 'Tap again to undo' : (trVote === 'ARRIVED' ? 'Tap to switch' : '')}" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(schedDep)}'),'${todayTrainDate}','Irish Rail',decodeURIComponent('${encodeURIComponent(trStopLabel)}'),'${trStatus}','GHOST')">${trVote === 'GHOST' ? '✓ ' : ''}Delayed / Canceled</button>
            ${trVote ? `<button type="button" class="btn btn-undo" onclick="sendVerify(decodeURIComponent('${encodeURIComponent(schedDep)}'),'${todayTrainDate}','Irish Rail',decodeURIComponent('${encodeURIComponent(trStopLabel)}'),'${trStatus}','UNDO')">Undo</button>` : ''}
          </div>
        </div>
      `;
      }).join('') || '<div class="sub">No departing trains in window.</div>';

      const matchesTabFn = (b, tab) => {
        if (tab === 'outbound') return b.maynooth_flow === 'OUTBOUND' || b.maynooth_flow === 'THROUGH';
        if (tab === 'inbound') return b.maynooth_flow === 'INBOUND' || b.maynooth_flow === 'THROUGH';
        if (tab === 'all') return true;
        return b.stop_zone === tab;
      };
      const isBoardableFn = (b) => !(b.stop_role === 'TERMINUS' || b.pickup_type === '1');
      const countUniqueTrips = (arr) => new Set(arr.map(b => `${b.service_date}|${b.trip_id}`)).size;

      const qSearch = (busSearchQuery || '').trim().toLowerCase();
      const matchesRouteAndSearch = (b) => {
        const bRoute = String(b.route || '').trim().toUpperCase();
        if (currentRoute !== 'all' && bRoute !== currentRoute) return false;
        if (qSearch) {
          const hay = `${b.route || ''} ${b.headsign || ''} ${b.stop_name || ''} ${b.operator || ''}`.toLowerCase();
          if (!hay.includes(qSearch)) return false;
        }
        return true;
      };

      const tabPoolBoardable = latestData.buses.filter(b => matchesTabFn(b, currentTab) && isBoardableFn(b));
      const allPoolBoardable = latestData.buses.filter(b => isBoardableFn(b));
      const extraRoutes = Array.from(new Set(
        allPoolBoardable
          .map(b => String(b.route || '').trim().toUpperCase())
          .filter(r => r && !CORE_ROUTES.includes(r))
      )).sort();
      const chipRoutes = [...CORE_ROUTES, ...extraRoutes];
      if (currentRoute !== 'all' && !chipRoutes.includes(currentRoute)) chipRoutes.push(currentRoute);

      const tabTotalTrips = countUniqueTrips(tabPoolBoardable);
      const chipBar = document.getElementById('routeChipBar');
      if (chipBar) {
        const allChipHtml = `<button type="button" class="route-chip ${currentRoute === 'all' ? 'active' : ''}" aria-pressed="${currentRoute === 'all' ? 'true' : 'false'}" onclick="setRouteFilter('all')">All routes <span class="route-chip-count">${tabTotalTrips}</span></button>`;
        const restHtml = chipRoutes.map(rt => {
          const cnt = countUniqueTrips(tabPoolBoardable.filter(b => String(b.route || '').trim().toUpperCase() === rt));
          const isAct = currentRoute === rt;
          const safeRt = escHtml(rt);
          const jsRt = encodeURIComponent(rt);
          return `<button type="button" class="route-chip ${isAct ? 'active' : ''} ${cnt === 0 ? 'is-empty' : ''}" aria-pressed="${isAct ? 'true' : 'false'}" aria-label="Route ${safeRt}, ${cnt} upcoming ${cnt === 1 ? 'bus' : 'buses'} in ${escHtml(TAB_LABELS[currentTab] || currentTab)}" onclick="setRouteFilter(decodeURIComponent('${jsRt}'))"><span class="route-chip-dot" style="background:${routeDotColor(rt)}" aria-hidden="true"></span>${safeRt} <span class="route-chip-count">${cnt}</span></button>`;
        }).join('');
        chipBar.innerHTML = allChipHtml + restHtml;
      }

      const seenTripsAll = new Set();
      const filteredBuses = latestData.buses.filter(b => {
        if (!matchesRouteAndSearch(b)) return false;
        if (!matchesTabFn(b, currentTab)) return false;
        if (currentTab === 'all') {
          const tKey = `${b.service_date}|${b.trip_id}`;
          if (seenTripsAll.has(tKey)) return false;
          seenTripsAll.add(tKey);
          return true;
        }
        return true;
      });

      const allCountForFilter = countUniqueTrips(allPoolBoardable.filter(matchesRouteAndSearch));
      const filterAreaName = TAB_LABELS[currentTab] || currentTab;
      const shownTripCount = countUniqueTrips(filteredBuses.filter(isBoardableFn));
      const hasExtraFilter = currentTab !== 'all' || currentRoute !== 'all' || Boolean(qSearch);
      const summaryEl = document.getElementById('filterSummary');
      if (summaryEl) {
        const routePart = currentRoute !== 'all' ? ` • Route ${escHtml(currentRoute)}` : '';
        const qPart = qSearch ? ` • "${escHtml(busSearchQuery.trim())}"` : '';
        const tripWord = shownTripCount === 1 ? 'trip' : 'trips';
        summaryEl.innerHTML = `<span>Showing <strong>${shownTripCount}</strong> upcoming ${tripWord} in <strong>${escHtml(filterAreaName)}</strong>${routePart}${qPart}</span>${hasExtraFilter ? '<button type="button" class="filter-reset-btn" onclick="resetBusFilters()">Reset filters</button>' : ''}`;
      }

      const busesBox = document.getElementById('busesBox');
      try {
        updateCommuteMap(filteredBuses, (latestData && latestData.stops) ? latestData.stops : {});
      } catch (mapErr) {
        console.error('Map render error:', mapErr);
      }

      const boardableBuses = filteredBuses.filter(b => !(b.stop_role === 'TERMINUS' || b.pickup_type === '1'));
      const terminatingBuses = filteredBuses.filter(b => (b.stop_role === 'TERMINUS' || b.pickup_type === '1'));

      const renderBusCard = (b, isTerminating) => {
        const isCanceled = b.status === 'CANCELED';
        const delayRounded = Math.round(Number(b.delay_mins || 0));
        const routeKey = String(b.route || '').trim().toUpperCase();
        const opLower = (b.operator || '').toLowerCase();
        const opClass = (['115', '115C', '22'].includes(routeKey) || opLower.includes('éireann') || opLower.includes('eireann'))
          ? 'op-be'
          : ((routeKey === 'W6' || opLower.includes('go-ahead') || opLower.includes('go ahead')) ? 'op-ga' : 'op-db');

        let etaHtml = '';
        if (isCanceled) {
          etaHtml = `<div class="eta-mins" style="color:var(--red)">Canceled</div><div class="eta-clock" style="text-decoration:line-through">Sched ${b.sched_time}</div>`;
        } else if (isTerminating) {
          etaHtml = `<div class="eta-mins" style="color:var(--muted)">Arriving</div><div class="eta-clock">${b.pred_time} (Sched ${b.sched_time})</div>`;
        } else if (delayRounded >= 2) {
          const delayColor = delayRounded >= 8 ? 'var(--red)' : 'var(--amber)';
          const minsTxt = b.mins_away <= 0 ? 'Due' : `${b.mins_away}m`;
          etaHtml = `<div class="eta-mins" style="color:${delayColor}">+${delayRounded} min</div><div class="eta-clock">${b.pred_time} (${minsTxt}) • Sched ${b.sched_time}</div>`;
        } else {
          const minsTxt = b.mins_away <= 0 ? 'Due now' : `in ${b.mins_away} min`;
          etaHtml = `<div class="eta-mins">${b.pred_time}</div><div class="eta-clock">${minsTxt} • Sched ${b.sched_time}</div>`;
        }

        const transferHtml = (() => {
          const walkReq = typeof getWalkBuffer === 'function' ? getWalkBuffer() : 3;
          const isGhost = ['CANCELED', 'SILENT_GHOST_RISK', 'CROWD_CONFIRMED_GHOST', 'STALE_GPS', 'STALLED_GHOST'].includes(b.status);
          if (b.transfer_alert) {
            const buf = Number(b.transfer_alert.buffer_mins);
            const backupNote = b.transfer_alert.backup_train ? `<br><em>${b.transfer_alert.backup_train}</em>` : '';
            if (isGhost || buf < walkReq) {
              return `<div class="transfer-box" style="background:rgba(239,68,68,0.14);border-color:rgba(239,68,68,0.45);color:#fecaca;"><strong>Connection at risk (${walkReq}m walk):</strong> ${buf} min gap for ${b.transfer_alert.train_dep} to ${b.transfer_alert.train_dest}${backupNote}</div>`;
            }
            if (buf <= walkReq + 2) {
              return `<div class="transfer-box"><strong>Tight train connection (${walkReq}m walk):</strong> ${buf} min gap for ${b.transfer_alert.train_dep} to ${b.transfer_alert.train_dest}${backupNote}</div>`;
            }
            return `<div class="transfer-box" style="background:rgba(34,197,94,0.12);border-color:rgba(34,197,94,0.35);color:#bbf7d0;"><strong>Connection comfortable (${walkReq}m walk):</strong> ${buf} min gap for ${b.transfer_alert.train_dep} to ${b.transfer_alert.train_dest}</div>`;
          }
          if (b.pickup_type !== '1' && b.stop_role !== 'TERMINUS' && latestData && Array.isArray(latestData.trains) && latestData.trains.length > 0 && typeof hhmmToMins === 'function') {
            const bMins = hhmmToMins(b.pred_time);
            if (bMins !== null) {
              for (const tr of latestData.trains) {
                const tMins = hhmmToMins(tr.exp_depart);
                if (tMins !== null) {
                  let diff = tMins - bMins;
                  if (diff < -720) diff += 1440;
                  if (diff >= 1 && diff <= walkReq + 2) {
                    if (isGhost || diff < walkReq) {
                      return `<div class="transfer-box" style="background:rgba(239,68,68,0.14);border-color:rgba(239,68,68,0.45);color:#fecaca;"><strong>Connection at risk (${walkReq}m walk):</strong> ${diff} min gap for ${tr.exp_depart} to ${tr.destination}</div>`;
                    }
                    return `<div class="transfer-box"><strong>Tight train connection (${walkReq}m walk):</strong> ${diff} min gap for ${tr.exp_depart} to ${tr.destination}</div>`;
                  }
                  if (diff > walkReq + 2) break;
                }
              }
            }
          }
          return '';
        })();

        const backupHtml = b.backup_bus
          ? `<div class="backup-box"><strong>Next alternative:</strong> ${b.backup_bus}</div>`
          : '';

        const compareHtml = buildTfiComparison(b);
        const distInfo = (b.distance_km !== null && b.distance_km !== undefined) ? `${b.distance_km} km from stop` : 'Distance unavailable';
        const histInfo = (b.history && (b.history.ghosts > 0 || b.history.delays > 0))
          ? `${b.history.ghosts} no-shows, ${b.history.delays} delays logged`
          : 'No recent disruptions logged';

        const relMap = getRouteReliabilityMap();
        const rStats = relMap[b.route];
        const relInlineHtml = (rStats && rStats.evaluated >= 3)
          ? `<span class="route-rel-inline ${rStats.relPct >= 85 ? 'rel-good' : (rStats.relPct >= 70 ? 'rel-mid' : 'rel-bad')}"> • ${rStats.relPct}% on-time</span>`
          : '';

        const vKey = `${b.service_date}|${b.trip_id}`;
        const rawVote = voted[vKey];
        const userVote = rawVote ? (typeof rawVote === 'string' ? rawVote : rawVote.verdict) : null;
        const voteTime = (rawVote && typeof rawVote === 'object' && rawVote.time) ? rawVote.time : null;
        const nowMs = Date.now();
        const minsVal = (b.mins_away !== null && b.mins_away !== undefined && b.mins_away !== '') ? Number(b.mins_away) : NaN;
        const isTooEarly = (!userVote && b.status === 'SCHEDULED' && !b.has_gps && Number.isFinite(minsVal) && minsVal > 3);
        const arrivedDisabled = (isCanceled || isTooEarly) ? 'disabled' : '';
        const ghostDisabled = (isTerminating || isTooEarly) ? 'disabled' : '';
        const fullDisabled = (isCanceled || isTerminating || isTooEarly) ? 'disabled' : '';
        const earlyTip = 'Voting opens 3 min before due';
        const fullExpMs = Number(b.crowd.FULL_EXPIRES_AT || 0);
        const fullActive = (fullExpMs > 0 && nowMs > fullExpMs) ? 0 : Number(b.crowd.FULL_ACTIVE || 0);
        const fullLastMs = Number(b.crowd.FULL_LAST_AT || 0);
        const arrLastMs = Number(b.crowd.ARRIVED_LAST_AT || 0);
        const arrActive = (arrLastMs > 0 && (nowMs - arrLastMs) <= 480000) ? Number(b.crowd.ARRIVED_ACTIVE || 0) : 0;
        const fullAgeMins = (fullLastMs > 0 && nowMs >= fullLastMs) ? Math.floor((nowMs - fullLastMs) / 60000) : null;
        const fullAgeTxt = fullAgeMins === null ? '' : (fullAgeMins < 1 ? 'just now' : `${fullAgeMins}m ago`);
        const fullYou = (voteTime && userVote === 'FULL') ? ` (you at ${voteTime})` : '';

        let crowdSummary = isTooEarly ? earlyTip : 'At the stop?';
        const summaryParts = [];
        const boardAfterFull = (fullActive > 0 && fullLastMs > 0 && arrLastMs > fullLastMs);
        const partialBoarding = (fullActive > 0 && arrActive > 0 && !boardAfterFull);

        if (boardAfterFull) {
          const agePart = fullAgeTxt ? ` (${fullAgeTxt})` : '';
          summaryParts.push(`${fullActive} left behind earlier${agePart}, then ${arrActive} boarded - space may be opening up${fullYou}`);
        } else if (partialBoarding) {
          const agePart = fullAgeTxt ? `, ${fullAgeTxt}` : '';
          summaryParts.push(`Partial boarding (${arrActive} on, ${fullActive} left behind${agePart}) - tight squeeze${fullYou}`);
        } else {
          if (b.crowd.ARRIVED > 0) {
            const unit = b.crowd.ARRIVED === 1 ? 'commuter' : 'commuters';
            summaryParts.push(`${b.crowd.ARRIVED} ${unit} confirmed arrived${voteTime && userVote === 'ARRIVED' ? ` (you at ${voteTime})` : ''}`);
          }
          if (fullActive > 0) {
            const repWord = fullActive === 1 ? 'report' : 'reports';
            const agePart = fullAgeTxt ? `, ${fullAgeTxt}` : '';
            if (fullActive >= 2) {
              summaryParts.push(`Likely full / passing stops (${fullActive} ${repWord}${agePart}) - still worth flagging${fullYou}`);
            } else {
              summaryParts.push(`Possible pass-up (${fullActive} ${repWord}${agePart}) - still try flagging${fullYou}`);
            }
          }
        }
        if (b.crowd.GHOST > 0) {
          const unit = b.crowd.GHOST === 1 ? 'commuter' : 'commuters';
          summaryParts.push(`${b.crowd.GHOST} ${unit} reported no-show${voteTime && userVote === 'GHOST' ? ` (you at ${voteTime})` : ''}`);
        }
        if (summaryParts.length) {
          crowdSummary = summaryParts.join(' • ');
        }

        const primaryTag = statusBadge(b).replace(/\s\?\s/g, ' • ');
        const showSecondaryRisk = !b.diagnostic && (b.ghost_risk === 'HIGH' || b.status === 'SILENT_GHOST_RISK');
        const cleanDiag = b.diagnostic
          ? b.diagnostic.replace(/^Schedule claims due in (\d+ min), but live GPS places the bus ([\d.]+ km away) \(([^)]+)\)\.?$/, 'Live GPS puts bus $2 ($3) • likely later than $1 schedule.')
          : '';

        return `
          <div class="bus-card ${isTerminating ? 'bus-terminating' : ''}" id="card-${b.trip_id}" onclick="focusBusOnMap('${b.trip_id}', false, ${b.bus_lat ?? 'null'}, ${b.bus_lon ?? 'null'})">
            <div class="bus-top">
              <div class="route-badge ${opClass}">${b.route}</div>
              <div class="bus-info">
                <div class="bus-head">${b.headsign || 'Maynooth Service'}</div>
                <div class="bus-stop">${b.stop_name}${relInlineHtml}</div>
              </div>
              <div class="eta">${etaHtml}</div>
            </div>
            <div class="tags">${primaryTag}${showSecondaryRisk ? ghostRiskBadge(b) : ''}</div>
            ${compareHtml}
            ${transferHtml}
            ${backupHtml}
            ${cleanDiag ? `<div class="diag-note ${['CANCELED','SILENT_GHOST_RISK','CROWD_CONFIRMED_GHOST','STALE_GPS','STALLED_GHOST'].includes(b.status) ? 'note-bad' : (['HEAVY_DELAY','GPS_FAULT_VERIFIED'].includes(b.status) ? 'note-warn' : '')}">${cleanDiag}${(b.bus_lat !== null && b.bus_lon !== null) ? ` <a href="#liveMap" class="map-inline-link" onclick="event.preventDefault();event.stopPropagation();focusBusOnMap('${b.trip_id}', true, ${b.bus_lat ?? 'null'}, ${b.bus_lon ?? 'null'})">View on map</a>` : ''}</div>` : ''}
            <details class="card-details" onclick="event.stopPropagation()">
              <summary>Past reliability & live location</summary>
              <div class="card-details-body">
                <div><strong>Bus company:</strong> ${b.operator} (${isTerminating ? 'Drop-off only' : 'Pick-up stop'})</div>
                <div><strong>Live GPS:</strong> ${distInfo} • Scheduled ${b.sched_time}</div>
                <div><strong>Past record:</strong> ${histInfo}</div>
              </div>
            </details>
            <div class="verify-bar" onclick="event.stopPropagation()">
              <span class="verify-label">${crowdSummary}</span>
              <div class="verify-pills">
                <button class="btn btn-ok ${userVote === 'ARRIVED' ? 'btn-voted btn-pop' : ''}" ${arrivedDisabled} title="${isTooEarly ? earlyTip : (userVote === 'ARRIVED' ? 'Tap again to undo' : (userVote ? 'Tap to switch to Arrived' : ''))}" onclick="sendVerify('${b.trip_id}','${b.service_date}','${b.route}',decodeURIComponent('${encodeURIComponent(b.stop_name || '')}'),'${b.status || ''}','ARRIVED')">${userVote === 'ARRIVED' ? '✓ ' : ''}Arrived (${b.crowd.ARRIVED})</button>
                <button class="btn ${userVote === 'FULL' ? 'btn-voted btn-pop' : ''}" ${fullDisabled} style="background:rgba(245,158,11,.12);border-color:rgba(245,158,11,.55);color:var(--amber)${fullDisabled ? ';opacity:0.45;cursor:not-allowed' : ''}" title="${isTooEarly ? earlyTip : (userVote === 'FULL' ? 'Tap again to undo' : (userVote ? 'Tap to switch to Left behind' : 'Tap if you could not board or the bus drove past (live note fades after 8 min)'))}" onclick="sendVerify('${b.trip_id}','${b.service_date}','${b.route}',decodeURIComponent('${encodeURIComponent(b.stop_name || '')}'),'${b.status || ''}','FULL')">${userVote === 'FULL' ? '✓ ' : ''}Left behind (${fullActive})</button>
                <button class="btn btn-bad ${userVote === 'GHOST' ? 'btn-voted btn-pop' : ''}" ${ghostDisabled} title="${isTooEarly ? earlyTip : (userVote === 'GHOST' ? 'Tap again to undo' : (userVote ? 'Tap to switch to No-show' : ''))}" onclick="sendVerify('${b.trip_id}','${b.service_date}','${b.route}',decodeURIComponent('${encodeURIComponent(b.stop_name || '')}'),'${b.status || ''}','GHOST')">${userVote === 'GHOST' ? '✓ ' : ''}No-show (${b.crowd.GHOST})</button>
                ${userVote ? `<button type="button" class="btn btn-undo" onclick="sendVerify('${b.trip_id}','${b.service_date}','${b.route}',decodeURIComponent('${encodeURIComponent(b.stop_name || '')}'),'${b.status || ''}','UNDO')">Undo</button>` : ''}
              </div>
            </div>
          </div>
        `;
      };

      let finalHtml = boardableBuses.map(b => renderBusCard(b, false)).join('');
      if (!finalHtml) {
        const activeDesc = currentRoute !== 'all'
          ? `Route ${escHtml(currentRoute)}`
          : (qSearch ? `"${escHtml(busSearchQuery.trim())}"` : 'buses');
        if (currentTab !== 'all' && allCountForFilter > 0) {
          const unit = allCountForFilter === 1 ? 'trip is' : 'trips are';
          finalHtml = `<div class="empty-state-box">
            <div class="empty-state-title">No ${activeDesc} at ${escHtml(filterAreaName)} right now</div>
            <div class="empty-state-sub">${allCountForFilter} upcoming ${activeDesc} ${unit} running elsewhere in Maynooth.</div>
            <div class="empty-state-actions">
              <button type="button" class="empty-state-btn" onclick="showAllForCurrentFilter()">Show ${allCountForFilter} in All Maynooth</button>
              <button type="button" class="empty-state-btn secondary" onclick="resetBusFilters()">Clear all filters</button>
            </div>
          </div>`;
        } else {
          finalHtml = `<div class="empty-state-box">
            <div class="empty-state-title">No ${activeDesc} in the next 75 minutes</div>
            <div class="empty-state-sub">Checked ${escHtml(filterAreaName)}. Try showing all routes or areas.</div>
            <div class="empty-state-actions">
              ${hasExtraFilter ? '<button type="button" class="empty-state-btn" onclick="resetBusFilters()">Show all Maynooth buses</button>' : ''}
            </div>
          </div>`;
        }
      }
      if (terminatingBuses.length > 0) {
        finalHtml += `<div class="term-divider">Arriving Only • Terminates Here (Cannot Board)</div>`;
        finalHtml += terminatingBuses.map(b => renderBusCard(b, true)).join('');
      }
      busesBox.innerHTML = finalHtml;
    }

    async function loadData() {
      try {
        const res = await fetch('/api/live');
        latestData = await res.json();
        render();
        if (latestData && latestData.warming_up) {
          setTimeout(loadData, 4000);
        }
      } catch (e) {
        connectionErrorActive = true;
        document.getElementById('statusLine').textContent = 'Connection error - retrying...';
      }
    }

    let lastServerStamp = null;
    let lastFreshUpdateMs = 0;
    let connectionErrorActive = false;

    function updateStatusLine() {
      if (!latestData || connectionErrorActive || document.hidden) return;
      const el = document.getElementById('statusLine');
      if (!el) return;
      const secs = lastFreshUpdateMs ? Math.max(0, Math.floor((Date.now() - lastFreshUpdateMs) / 1000)) : 0;
      const ageTxt = secs >= 60
        ? `${Math.floor(secs / 60)}m ${secs % 60}s ago`
        : `${secs}s ago`;
      el.textContent =
        `Updated ${latestData.updated_at} (${ageTxt}) • ${latestData.stats.ghost_or_cancel} active ghost/cancel • ${latestData.stats.transfer_risks} train risks`;
    }

    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) updateStatusLine();
    });

    loadData();
    setInterval(loadData, 45000);
    setInterval(updateStatusLine, 1000);
  
    let commuteMap = null;
    let stopLayer = null;
    let busLayer = null;
    let focusLineLayer = null;
    let selectedTripId = null;
    let selectedRouteNote = '';
    let routeFetchSeq = 0;
    let activeRouteTips = [];
    let selectedHaloMarker = null;
    const tripRouteCache = {};
    const busPrevPos = {};
    let popupHoldTimer = null;
    let popupCloseTimer = null;

    function clearPopupFadeTimers() {
      if (popupHoldTimer) { clearTimeout(popupHoldTimer); popupHoldTimer = null; }
      if (popupCloseTimer) { clearTimeout(popupCloseTimer); popupCloseTimer = null; }
    }

    function schedulePopupAutoFade(popup, delayMs = 5000) {
      clearPopupFadeTimers();
      const el = popup && popup.getElement ? popup.getElement() : null;
      if (el) el.classList.remove('auto-fade-out');
      popupHoldTimer = setTimeout(() => {
        if (!commuteMap || !popup || !commuteMap.hasLayer(popup)) return;
        const curEl = popup.getElement ? popup.getElement() : null;
        if (curEl) curEl.classList.add('auto-fade-out');
        popupCloseTimer = setTimeout(() => {
          if (commuteMap && popup && commuteMap.hasLayer(popup)) {
            commuteMap.closePopup(popup);
          }
        }, 460);
      }, delayMs);
    }

    function calcBearingDeg(lat1, lon1, lat2, lon2) {
      const cosLat = Math.cos(((lat1 + lat2) * 0.5) * Math.PI / 180);
      const dx = (lon2 - lon1) * cosLat;
      const dy = lat2 - lat1;
      if (dx === 0 && dy === 0) return null;
      return (Math.atan2(dx, dy) * 180 / Math.PI + 360) % 360;
    }

    function getShapeBearing(tripId, lat, lon) {
      const cached = tripRouteCache[tripId];
      if (!cached || !cached.found) return null;
      const pts = (Array.isArray(cached.points) && cached.points.length >= 2)
        ? cached.points
        : (Array.isArray(cached.stops) ? cached.stops.map(s => [s.lat, s.lon]) : []);
      if (pts.length < 2) return null;
      const cosLat = 0.5966;
      let bestDistSq = Infinity;
      let bestIdx = -1;
      for (let i = 0; i < pts.length - 1; i++) {
        const ax = pts[i][1] * cosLat, ay = pts[i][0];
        const bx = pts[i + 1][1] * cosLat, by = pts[i + 1][0];
        const px = lon * cosLat, py = lat;
        const dx = bx - ax, dy = by - ay;
        const lenSq = dx * dx + dy * dy;
        let t = lenSq > 0 ? ((px - ax) * dx + (py - ay) * dy) / lenSq : 0;
        t = t < 0 ? 0 : (t > 1 ? 1 : t);
        const cx = ax + t * dx, cy = ay + t * dy;
        const dSq = (px - cx) * (px - cx) + (py - cy) * (py - cy);
        if (dSq < bestDistSq) { bestDistSq = dSq; bestIdx = i; }
      }
      if (bestIdx < 0 || bestDistSq > 0.0036 * 0.0036) return null;
      for (let j = bestIdx; j < pts.length - 1; j++) {
        const d = calcBearingDeg(pts[j][0], pts[j][1], pts[j + 1][0], pts[j + 1][1]);
        if (d !== null) return d;
      }
      return null;
    }

    function getBusColor(b) {
      const delayVal = Number(b.delay_mins || 0);
      if (['CANCELED', 'SILENT_GHOST_RISK', 'CROWD_CONFIRMED_GHOST', 'STALE_GPS', 'STALLED_GHOST'].includes(b.status)) {
        return '#ef4444';
      }
      if (b.status === 'HEAVY_DELAY' || delayVal >= 4 || (b.gps_eta_mins !== null && b.gps_eta_mins >= b.mins_away + 5)) {
        return '#f59e0b';
      }
      return '#22c55e';
    }

    function getBusBearing(b, lat, lon) {
      const tid = b && b.trip_id;
      if (b && b.bus_bearing !== null && b.bus_bearing !== undefined && Number.isFinite(Number(b.bus_bearing))) {
        const liveDeg = ((Number(b.bus_bearing) % 360) + 360) % 360;
        if (tid) busPrevPos[tid] = { lat, lon, bearing: liveDeg };
        return liveDeg;
      }
      if (tid) {
        const shapeDeg = getShapeBearing(tid, lat, lon);
        if (shapeDeg !== null) {
          busPrevPos[tid] = { lat, lon, bearing: shapeDeg };
          return shapeDeg;
        }
        const prev = busPrevPos[tid];
        if (prev && Number.isFinite(prev.lat) && Number.isFinite(prev.lon)) {
          const distM = Math.hypot((lat - prev.lat) * 111132, (lon - prev.lon) * 66300);
          if (distM >= 25) {
            const moveDeg = calcBearingDeg(prev.lat, prev.lon, lat, lon);
            if (moveDeg !== null) {
              busPrevPos[tid] = { lat, lon, bearing: moveDeg };
              return moveDeg;
            }
          } else if (prev.bearing !== null && prev.bearing !== undefined) {
            return prev.bearing;
          }
        } else {
          busPrevPos[tid] = { lat, lon, bearing: null };
        }
      }
      return null;
    }

    function buildBusDivIcon(b, lat, lon, bg) {
      const deg = getBusBearing(b, lat, lon);
      let arrowHtml = '';
      if (deg !== null && Number.isFinite(deg)) {
        const rad = (deg - 90) * Math.PI / 180;
        const ux = Math.cos(rad);
        const uy = Math.sin(rad);
        const dist = 1 / Math.hypot(ux / 28.0, uy / 17.0);
        const ax = (22 + ux * dist).toFixed(1);
        const ay = (11 + uy * dist).toFixed(1);
        arrowHtml = `<svg class="bus-dir-arrow" viewBox="0 0 12 12" style="left:${ax}px;top:${ay}px;transform:translate(-50%,-50%) rotate(${Math.round(deg)}deg)" aria-hidden="true"><path d="M6 1L10.6 10.2L6 8L1.4 10.2Z" fill="${bg}"/></svg>`;
      }
      const shDist = (b && b.bus_shape_dist_km !== null && b.bus_shape_dist_km !== undefined) ? Number(b.bus_shape_dist_km) : null;
      const isOffRoute = shDist !== null && Number.isFinite(shDist) && shDist >= 1.5;
      const pinCls = isOffRoute ? 'bus-pin is-offroute' : 'bus-pin';
      return L.divIcon({
        className: '',
        html: `<div class="bus-pin-wrap">${arrowHtml}<div class="${pinCls}" style="background:${bg}">${escHtml(b.route)}</div></div>`,
        iconSize: [44, 22],
        iconAnchor: [22, 11]
      });
    }
    let busMarkersById = {};
    let lastRenderedBuses = [];
    let lastRenderedStops = {};
    let mapVisible = (typeof window !== 'undefined' && window.innerWidth <= 640) ? false : true;

    function syncMapVisibilityUI() {
      const el = document.getElementById('commuteMap');
      const preview = document.getElementById('mapPreviewBar');
      const strip = document.getElementById('mapStatusStrip');
      const btn = document.getElementById('toggleMapBtn');
      if (!el || !btn) return;
      el.style.display = mapVisible ? 'block' : 'none';
      if (preview) preview.style.display = mapVisible ? 'none' : 'flex';
      if (!mapVisible && strip) strip.style.display = 'none';
      btn.textContent = mapVisible ? 'Hide Map' : 'Show Map';
    }
    syncMapVisibilityUI();

    function initCommuteMap() {
      syncMapVisibilityUI();
      if (!mapVisible) return;
      if (commuteMap || typeof L === 'undefined') return;
      const el = document.getElementById('commuteMap');
      if (!el) return;
      commuteMap = L.map('commuteMap', { zoomControl: true }).setView([53.3812, -6.5935], 14);
      L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
        maxZoom: 18,
        attribution: '© OpenStreetMap contributors'
      }).addTo(commuteMap);
      stopLayer = L.layerGroup().addTo(commuteMap);
      busLayer = L.layerGroup().addTo(commuteMap);
      focusLineLayer = L.layerGroup().addTo(commuteMap);
      commuteMap.on('zoomend', updateRouteTipVisibility);
      commuteMap.on('popupopen', (ev) => {
        const popup = ev.popup;
        if (!popup || popup.options.className !== 'bus-info-popup') return;
        schedulePopupAutoFade(popup, 5000);
        const el = popup.getElement ? popup.getElement() : null;
        if (el && !el.dataset.fadeBound) {
          el.dataset.fadeBound = '1';
          el.addEventListener('mouseenter', () => {
            clearPopupFadeTimers();
            el.classList.remove('auto-fade-out');
          });
          el.addEventListener('mouseleave', () => {
            if (commuteMap && commuteMap.hasLayer(popup)) schedulePopupAutoFade(popup, 2500);
          });
        }
      });
      commuteMap.on('popupclose', () => {
        clearPopupFadeTimers();
      });
    }

    function clearSelectedRoute() {
      routeFetchSeq += 1;
      selectedTripId = null;
      selectedRouteNote = '';
      activeRouteTips = [];
      selectedHaloMarker = null;
      if (focusLineLayer) focusLineLayer.clearLayers();
      Object.values(busMarkersById || {}).forEach(m => {
        try { m.setZIndexOffset(0); } catch (e) {}
      });
      const strip = document.getElementById('mapStatusStrip');
      if (strip) strip.style.display = 'none';
    }

    function resetMapView() {
      if (!mapVisible) {
        mapVisible = true;
        syncMapVisibilityUI();
      }
      initCommuteMap();
      clearSelectedRoute();
      if (commuteMap) {
        commuteMap.invalidateSize();
        commuteMap.setView([53.3812, -6.5935], 14);
      }
    }

    function toggleMapPanel() {
      mapVisible = !mapVisible;
      syncMapVisibilityUI();
      if (mapVisible) {
        initCommuteMap();
        if (commuteMap) {
          setTimeout(() => {
            commuteMap.invalidateSize();
            updateCommuteMap(lastRenderedBuses, lastRenderedStops);
          }, 90);
        }
      }
    }

    function getTargetStopCoords(bus) {
      const stopName = (bus && bus.stop_name ? bus.stop_name : '').toLowerCase();
      if (stopName.includes('campus') || stopName.includes('university')) {
        return [53.3846, -6.6006];
      }
      return [53.3779, -6.5897]; // Default to Maynooth Station hub
    }

    function updateMapBottomStrip(b, routeNote) {
      const strip = document.getElementById('mapStatusStrip');
      if (!strip || !b) return;
      if (routeNote !== undefined) selectedRouteNote = routeNote;
      const etaPhrase = b.status === 'CANCELED'
        ? 'Canceled'
        : (b.mins_away <= 0 ? `Due at ${escHtml(b.stop_name)}` : `Arrives ${escHtml(b.stop_name)} in ${b.mins_away} min (Pred ${escHtml(b.pred_time)})`);
      const shDist = (b.bus_shape_dist_km !== null && b.bus_shape_dist_km !== undefined) ? Number(b.bus_shape_dist_km) : null;
      const offPrefix = (shDist !== null && Number.isFinite(shDist) && shDist >= 1.5)
        ? `${b.trip_started ? 'Off route' : 'Pre-trip GPS'} (${shDist.toFixed(1)} km from line) • `
        : '';
      const fullNote = offPrefix + (selectedRouteNote || '');
      const noteHtml = fullNote ? `<div class="map-strip-note">${escHtml(fullNote)}</div>` : '';
      strip.innerHTML = `
        <div class="map-strip-row">
          <div class="map-strip-main">
            <strong>Route ${escHtml(b.route)}</strong> • ${escHtml(b.headsign || 'Maynooth')} • <strong>${etaPhrase}</strong>
            ${noteHtml}
            <div class="map-strip-diag">${escHtml(b.diagnostic || '')}</div>
          </div>
          <button type="button" class="map-strip-clear" onclick="clearSelectedRoute()">Clear route</button>
        </div>
      `;
      strip.style.display = 'block';
    }

    function formatMinHHMM(totalMin) {
      const m = ((Math.round(totalMin) % 1440) + 1440) % 1440;
      return String(Math.floor(m / 60)).padStart(2, '0') + ':' + String(m % 60).padStart(2, '0');
    }

    function findTargetStopIdx(stops, bus) {
      if (!stops || !stops.length) return -1;
      if (bus && bus.stop_id) {
        const byId = stops.findIndex(s => s.stop_id === bus.stop_id);
        if (byId >= 0) return byId;
      }
      const targetName = String((bus && bus.stop_name) || '').trim().toLowerCase();
      if (targetName) {
        const exact = stops.findIndex(s => String(s.name || '').trim().toLowerCase() === targetName);
        if (exact >= 0) return exact;
        const partial = stops.findIndex(s => {
          const nm = String(s.name || '').trim().toLowerCase();
          return nm && (nm.includes(targetName) || targetName.includes(nm));
        });
        if (partial >= 0) return partial;
      }
      const [tLat, tLon] = getTargetStopCoords(bus);
      let bestIdx = -1;
      let bestDist = Infinity;
      stops.forEach((s, i) => {
        const d = Math.hypot((s.lat - tLat) * 111132, (s.lon - tLon) * 66300);
        if (d < bestDist) { bestDist = d; bestIdx = i; }
      });
      return bestDist <= 1200 ? bestIdx : -1;
    }

    function findNearestStopIdx(stops, lat, lon) {
      let bestIdx = -1;
      let bestDist = Infinity;
      stops.forEach((s, i) => {
        const d = Math.hypot((s.lat - lat) * 111132, (s.lon - lon) * 66300);
        if (d < bestDist) { bestDist = d; bestIdx = i; }
      });
      return { idx: bestIdx, dist: bestDist };
    }

    function updateRouteTipVisibility() {
      if (!commuteMap || !activeRouteTips.length) return;
      const ordered = activeRouteTips.slice().sort((a, b) => b.priority - a.priority);
      const placed = [];
      if (Array.isArray(lastRenderedBuses)) {
        lastRenderedBuses.forEach(b => {
          const bLat = Number(b.bus_lat);
          const bLon = Number(b.bus_lon);
          if (!Number.isFinite(bLat) || !Number.isFinite(bLon) || (bLat === 0 && bLon === 0)) return;
          try {
            const bpt = commuteMap.latLngToContainerPoint([bLat, bLon]);
            const isSel = selectedTripId && b.trip_id === selectedTripId;
            const hw = isSel ? 34 : 26;
            const hh = isSel ? 22 : 15;
            placed.push({ x1: bpt.x - hw, y1: bpt.y - hh, x2: bpt.x + hw, y2: bpt.y + hh });
          } catch (e) {}
        });
      }
      ordered.forEach(item => {
        const el = item.tip.getElement();
        if (!el) return;
        let pt;
        try {
          pt = commuteMap.latLngToContainerPoint([item.lat, item.lon]);
        } catch (e) {
          return;
        }
        const x1 = pt.x + 8;
        const y1 = pt.y - item.h / 2;
        const x2 = x1 + item.w;
        const y2 = y1 + item.h;
        const pad = 6;
        const overlaps = placed.some(r => !(x2 + pad < r.x1 || x1 - pad > r.x2 || y2 + pad < r.y1 || y1 - pad > r.y2));
        if (!overlaps || item.priority >= 3) {
          el.classList.remove('tip-hidden');
          placed.push({ x1, y1, x2, y2 });
        } else {
          el.classList.add('tip-hidden');
        }
      });
    }

    function clearBusHalo() {
      if (selectedHaloMarker && focusLineLayer) {
        try { focusLineLayer.removeLayer(selectedHaloMarker); } catch (e) {}
      }
      selectedHaloMarker = null;
    }

    function drawBusHalo(lat, lon) {
      clearBusHalo();
      if (!focusLineLayer || !Number.isFinite(lat) || !Number.isFinite(lon)) return;
      selectedHaloMarker = L.circleMarker([lat, lon], {
        radius: 15,
        weight: 2,
        opacity: 0.55,
        fillOpacity: 0.16,
        color: '#2563eb',
        fillColor: '#38bdf8',
        className: 'route-line-main',
        interactive: false
      }).addTo(focusLineLayer);
    }

    function renderDirectRouteFallback(lat, lon, bus) {
      if (!focusLineLayer) return;
      focusLineLayer.clearLayers();
      activeRouteTips = [];
      selectedHaloMarker = null;
      const targetCoords = getTargetStopCoords(bus);
      L.polyline([[lat, lon], targetCoords], {
        color: '#0f172a',
        weight: 6.5,
        opacity: 0.72,
        lineCap: 'round',
        className: 'route-line-casing',
        interactive: false
      }).addTo(focusLineLayer);
      L.polyline([[lat, lon], targetCoords], {
        color: '#38bdf8',
        weight: 3.5,
        opacity: 0.92,
        lineCap: 'round',
        className: 'route-line-main',
        interactive: false
      }).addTo(focusLineLayer);
      drawBusHalo(lat, lon);
      updateMapBottomStrip(bus, 'Direct line shown (road shape not cached for this trip)');
    }

    function renderRoadRoute(lat, lon, bus, data) {
      if (!focusLineLayer) return;
      focusLineLayer.clearLayers();
      activeRouteTips = [];
      selectedHaloMarker = null;

      const pts = Array.isArray(data.points) ? data.points : [];
      const stops = Array.isArray(data.stops) ? data.stops : [];
      const linePts = pts.length >= 2 ? pts : stops.map(s => [s.lat, s.lon]);

      if (linePts.length >= 2) {
        L.polyline(linePts, {
          color: '#0f172a',
          weight: 7,
          opacity: 0.80,
          lineJoin: 'round',
          lineCap: 'round',
          className: 'route-line-casing',
          interactive: false
        }).addTo(focusLineLayer);
        L.polyline(linePts, {
          color: '#38bdf8',
          weight: 4,
          opacity: 0.95,
          lineJoin: 'round',
          lineCap: 'round',
          className: 'route-line-main',
          interactive: false
        }).addTo(focusLineLayer);
      }

      drawBusHalo(lat, lon);

      const targetIdx = findTargetStopIdx(stops, bus);
      const nearest = findNearestStopIdx(stops, lat, lon);
      const hasProgress = nearest.idx >= 0 && nearest.dist <= 2500;
      const delayMins = bus && bus.status !== 'CANCELED' ? Math.round(Number(bus.delay_mins || 0)) : 0;
      const isLight = document.documentElement.classList.contains('light-mode');

      stops.forEach((st, i) => {
        const isTarget = i === targetIdx;
        const isEnd = i === 0 || i === stops.length - 1;
        const isPassed = hasProgress && !isTarget && i < nearest.idx;

        const schedTxt = formatMinHHMM(st.sched_min);
        const etaTxt = formatMinHHMM(st.sched_min + delayMins);
        const showLive = delayMins >= 2 && bus.status !== 'CANCELED' && !isPassed;
        const displayTime = showLive ? etaTxt : schedTxt;

        const dotColor = isTarget
          ? '#0284c7'
          : (isPassed ? '#64748b' : getBusColor(bus));
        const dotBorder = '#ffffff';

        const dot = L.circleMarker([st.lat, st.lon], {
          radius: isTarget ? 7 : (isEnd ? 5 : 4.2),
          weight: isTarget ? 2.5 : 1.5,
          color: dotBorder,
          fillColor: dotColor,
          fillOpacity: isPassed ? 0.8 : 0.98
        }).addTo(focusLineLayer);

        const stateLabel = isTarget ? 'Your Maynooth stop' : (isPassed ? 'Passed (est.)' : 'Upcoming stop');
        const delayNote = showLive ? ` (+${delayMins}m, sched ${schedTxt})` : '';
        dot.bindPopup(
          `<strong>${escHtml(st.name)}</strong><br>` +
          `<span style="font-size:0.78rem">Stop ${i + 1} of ${stops.length} • ${stateLabel}</span><br>` +
          `<strong>${showLive ? 'Est. ' + etaTxt : 'Sched ' + schedTxt}</strong>${escHtml(delayNote)}`
        );

        const tipLabel = isTarget ? `${escHtml(st.name)} • ${displayTime}` : displayTime;
        const tipCls = 'route-stop-tip' + (isTarget ? ' is-target' : (isPassed ? ' is-passed' : ''));
        const tip = L.tooltip({
          permanent: true,
          direction: 'right',
          offset: [8, 0],
          className: tipCls
        }).setContent(tipLabel);
        dot.bindTooltip(tip);
        activeRouteTips.push({
          tip,
          lat: st.lat,
          lon: st.lon,
          priority: isTarget ? 3 : (isEnd ? 2 : 1),
          w: isTarget ? Math.min(180, tipLabel.length * 6.5 + 16) : 44,
          h: isTarget ? 22 : 18
        });
      });

      if (bus && bus.trip_id && busMarkersById && busMarkersById[bus.trip_id]) {
        try {
          busMarkersById[bus.trip_id].setIcon(buildBusDivIcon(bus, lat, lon, getBusColor(bus)));
        } catch (e) {}
      }
      setTimeout(updateRouteTipVisibility, 0);
      const delayTag = delayMins >= 2 ? ` • ETAs adjusted +${delayMins}m` : '';
      updateMapBottomStrip(bus, `Road route • ${stops.length} stops${delayTag} • Tap any dot for details`);
    }

    function drawBusSightline(lat, lon, bus) {
      if (!focusLineLayer) return;
      focusLineLayer.clearLayers();
      activeRouteTips = [];
      selectedHaloMarker = null;
      if (!Number.isFinite(lat) || !Number.isFinite(lon) || !bus) return;

      const tripId = bus.trip_id;
      selectedTripId = tripId;
      selectedRouteNote = 'Loading road route...';

      Object.entries(busMarkersById || {}).forEach(([tid, m]) => {
        try { m.setZIndexOffset(tid === tripId ? 600 : 0); } catch (e) {}
      });

      const seq = ++routeFetchSeq;
      if (tripId && Object.prototype.hasOwnProperty.call(tripRouteCache, tripId)) {
        const cached = tripRouteCache[tripId];
        if (cached && cached.found) {
          renderRoadRoute(lat, lon, bus, cached);
        } else {
          renderDirectRouteFallback(lat, lon, bus);
        }
        return;
      }

      drawBusHalo(lat, lon);
      if (!tripId) {
        renderDirectRouteFallback(lat, lon, bus);
        return;
      }

      fetch('/api/trip-route/' + encodeURIComponent(tripId))
        .then(r => (r.ok ? r.json() : { found: false }))
        .then(data => {
          tripRouteCache[tripId] = data || { found: false };
          if (seq !== routeFetchSeq || selectedTripId !== tripId) return;
          const liveBus = lastRenderedBuses.find(x => x.trip_id === tripId) || bus;
          const cLat = Number(liveBus.bus_lat);
          const cLon = Number(liveBus.bus_lon);
          const hasLive = Number.isFinite(cLat) && Number.isFinite(cLon) && (cLat !== 0 || cLon !== 0);
          const uLat = hasLive ? cLat : lat;
          const uLon = hasLive ? cLon : lon;
          if (data && data.found) {
            renderRoadRoute(uLat, uLon, liveBus, data);
          } else {
            renderDirectRouteFallback(uLat, uLon, liveBus);
          }
        })
        .catch(() => {
          if (seq !== routeFetchSeq || selectedTripId !== tripId) return;
          const liveBus = lastRenderedBuses.find(x => x.trip_id === tripId) || bus;
          const cLat = Number(liveBus.bus_lat);
          const cLon = Number(liveBus.bus_lon);
          const hasLive = Number.isFinite(cLat) && Number.isFinite(cLon) && (cLat !== 0 || cLon !== 0);
          renderDirectRouteFallback(hasLive ? cLat : lat, hasLive ? cLon : lon, liveBus);
        });
    }

    function focusBusOnMap(tripId, scrollToMap = false, fallbackLat = null, fallbackLon = null) {
      document.querySelectorAll('.bus-card.card-highlight').forEach(c => c.classList.remove('card-highlight'));
      document.querySelectorAll('[id="card-' + tripId + '"]').forEach(c => c.classList.add('card-highlight'));

      if (!mapVisible) {
        mapVisible = true;
        syncMapVisibilityUI();
      }
      initCommuteMap();
      if (!commuteMap) return;

      if (scrollToMap) {
        const mapCard = document.getElementById('mapCard');
        if (mapCard) mapCard.scrollIntoView({ behavior: 'smooth', block: 'center' });
      }

      const matchedBus = (lastRenderedBuses || []).find(item => item.trip_id === tripId);

      const panAndOpen = () => {
        commuteMap.invalidateSize();
        updateCommuteMap(lastRenderedBuses, lastRenderedStops);
        const marker = busMarkersById[tripId];
        if (marker) {
          const ll = marker.getLatLng();
          commuteMap.setView(ll, 15, { animate: false });
          marker.openPopup();
          if (matchedBus) {
            drawBusSightline(ll.lat, ll.lng, matchedBus);
            updateMapBottomStrip(matchedBus);
          }
          return;
        }
        const lat = Number(fallbackLat);
        const lon = Number(fallbackLon);
        if (Number.isFinite(lat) && Number.isFinite(lon) && (lat !== 0 || lon !== 0)) {
          commuteMap.setView([lat, lon], 15, { animate: false });
          if (matchedBus) {
            drawBusSightline(lat, lon, matchedBus);
            updateMapBottomStrip(matchedBus);
          }
        }
      };

      setTimeout(panAndOpen, scrollToMap ? 320 : 60);
    }

    function updateCommuteMap(buses, stopsMap) {
      lastRenderedBuses = buses || [];
      lastRenderedStops = stopsMap || {};

      const gpsCount = lastRenderedBuses.filter(b => {
        const la = Number(b.bus_lat);
        const lo = Number(b.bus_lon);
        return Number.isFinite(la) && Number.isFinite(lo) && (la !== 0 || lo !== 0);
      }).length;

      const countEl = document.getElementById('mapLiveCount');
      if (countEl) countEl.textContent = `(${gpsCount} live GPS)`;
      const prevTxt = document.getElementById('mapPreviewText');
      if (prevTxt) prevTxt.textContent = `Map collapsed (${gpsCount} live GPS buses around Maynooth)`;

      initCommuteMap();
      if (!mapVisible || !commuteMap || !stopLayer || !busLayer) return;

      stopLayer.clearLayers();
      // Walking corridor line removed to keep the map uncluttered

      const entries = Object.entries(lastRenderedStops);
      if (entries.length > 0) {
        const clusters = [];
        entries.forEach(([sid, st]) => {
          const sLat = st.stop_lat != null ? st.stop_lat : st.lat;
          const sLon = st.stop_lon != null ? st.stop_lon : st.lon;
          if (sLat == null || sLon == null) return;

          // Exclude stops outside Maynooth town (e.g., Maynooth Road in Celbridge)
          const distFromTown = Math.hypot((sLat - 53.3805) * 111132, (sLon - -6.5920) * 66300);
          if (distFromTown > 2500) return;

          const rawName = (st.stop_name || '').trim();
          const lowName = rawName.toLowerCase();
          let label = 'Main St';
          let displayName = rawName || 'Maynooth Main St';

          if (sid.includes('IR') || (Math.abs(sLat - 53.378038) < 0.0005 && Math.abs(sLon - -6.590566) < 0.0005)) {
            label = 'Train Station';
            displayName = 'Maynooth Train Station (Irish Rail)';
          } else if (lowName.includes('station')) {
            label = 'Station Bus';
            displayName = 'Maynooth Station Bus Stops';
          } else if (lowName.includes('university') || lowName.includes('campus')) {
            label = 'MU Campus';
            displayName = 'Maynooth University Campus';
          } else if (lowName.includes('sc') || lowName.includes('shopping')) {
            label = 'Maynooth SC';
            displayName = 'Maynooth Shopping Centre';
          } else {
            label = 'Main St';
            displayName = 'Maynooth Main Street';
          }

          let match = null;
          for (const c of clusters) {
            if (c.label !== label) continue;
            const dLat = (c.lat - sLat) * 111132;
            const dLon = (c.lon - sLon) * 66300;
            if (Math.hypot(dLat, dLon) < 220) {
              match = c;
              break;
            }
          }

          if (match) {
            const n = match.items.length;
            match.lat = (match.lat * n + sLat) / (n + 1);
            match.lon = (match.lon * n + sLon) / (n + 1);
            match.items.push({ sid, name: displayName });
          } else {
            clusters.push({
              label,
              displayName,
              lat: sLat,
              lon: sLon,
              items: [{ sid, name: displayName }]
            });
          }
        });

        clusters.forEach(c => {
          const isRail = c.label === 'Train Station';
          const bgStyle = isRail ? 'background:#0f172a;color:#38bdf8;border-color:#38bdf8;' : '';
          const icon = L.divIcon({
            className: 'stop-pin-wrap',
            html: `<div class="stop-pin" style="${bgStyle}">${c.label}</div>`,
            iconSize: [110, 22],
            iconAnchor: [55, 11]
          });
          const ids = c.items.map(it => it.sid).join(', ');
          const countNote = c.items.length > 1 ? ` (${c.items.length} stops)` : '';
          L.marker([c.lat, c.lon], { icon, zIndexOffset: isRail ? -150 : -220 })
            .bindPopup(`<strong>${c.displayName}</strong>${countNote}<br>Stop ID${c.items.length > 1 ? 's' : ''}: ${ids}`)
            .addTo(stopLayer);
        });
      } else {
        L.marker([53.3779, -6.5897]).bindPopup('<strong>Maynooth Station</strong>').addTo(stopLayer);
        L.marker([53.3846, -6.6006]).bindPopup('<strong>MU Campus</strong>').addTo(stopLayer);
      }

      busLayer.clearLayers();
      busMarkersById = {};

      if (selectedTripId) {
        const selBus = lastRenderedBuses.find(x => x.trip_id === selectedTripId);
        const sLat = selBus ? Number(selBus.bus_lat) : NaN;
        const sLon = selBus ? Number(selBus.bus_lon) : NaN;
        if (selBus && Number.isFinite(sLat) && Number.isFinite(sLon) && (sLat !== 0 || sLon !== 0)) {
          drawBusHalo(sLat, sLon);
          updateMapBottomStrip(selBus);
        } else {
          clearBusHalo();
        }
      }

      lastRenderedBuses.forEach(b => {
        const lat = Number(b.bus_lat);
        const lon = Number(b.bus_lon);
        if (!Number.isFinite(lat) || !Number.isFinite(lon) || (lat === 0 && lon === 0)) return;

        const bg = getBusColor(b);
        const delayVal = Number(b.delay_mins || 0);
        const icon = buildBusDivIcon(b, lat, lon, bg);

        const etaShort = b.status === 'CANCELED'
          ? 'Canceled'
          : (b.mins_away <= 0 ? `Due at ${b.stop_name}` : `Arrives ${b.stop_name} in ${b.mins_away}m`);
        const delayShort = delayVal >= 2 ? ` (+${Math.round(delayVal)}m)` : '';

        const shDist = (b.bus_shape_dist_km !== null && b.bus_shape_dist_km !== undefined) ? Number(b.bus_shape_dist_km) : null;
        const offRouteHtml = (shDist !== null && Number.isFinite(shDist) && shDist >= 1.5)
          ? `<div class="popup-offroute">${b.trip_started ? 'Off route / diversion' : 'Pre-trip GPS (not started)'} • ${shDist.toFixed(1)} km from line</div>`
          : '';
        const popupHtml = `
          <div>
            <strong>${b.route}</strong> • ${b.headsign || 'Maynooth'}<br>
            <span style="color:#93c5fd;font-weight:600">${etaShort}${delayShort}</span>
            ${offRouteHtml}
          </div>
        `;

        const marker = L.marker([lat, lon], { icon, zIndexOffset: selectedTripId === b.trip_id ? 600 : 0 })
          .bindPopup(popupHtml, { maxWidth: 195, closeButton: true, className: 'bus-info-popup' })
          .on('click', () => {
            document.querySelectorAll('.bus-card.card-highlight').forEach(c => c.classList.remove('card-highlight'));
            const card = document.getElementById('card-' + b.trip_id);
            if (card) {
              card.classList.add('card-highlight');
              card.scrollIntoView({ behavior: 'smooth', block: 'center' });
            }
            drawBusSightline(lat, lon, b);
            updateMapBottomStrip(b);
          })
          .addTo(busLayer);
        busMarkersById[b.trip_id] = marker;
      });
    }

  </script>
</body>
</html>
"""


@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route("/api/live")
def api_live():
    return jsonify(get_live_snapshot(force_refresh=False))


_VOTE_GIST_LOCK = threading.Lock()


_CROWD_SYNC_STATE = {"pending": False, "active": False, "last_ts": 0.0}
_CROWD_SYNC_DEBOUNCE_SECS = 15.0
_CROWD_SYNC_MIN_INTERVAL_SECS = 60.0


def _trigger_immediate_gist_sync():
    with _VOTE_GIST_LOCK:
        _CROWD_SYNC_STATE["pending"] = True
        if _CROWD_SYNC_STATE["active"]:
            return
        _CROWD_SYNC_STATE["active"] = True

    try:
        while True:
            with _VOTE_GIST_LOCK:
                if not _CROWD_SYNC_STATE["pending"]:
                    return
                since_last = time.time() - _CROWD_SYNC_STATE["last_ts"]
                wait_secs = max(_CROWD_SYNC_DEBOUNCE_SECS, _CROWD_SYNC_MIN_INTERVAL_SECS - since_last)
            time.sleep(wait_secs)
            with _VOTE_GIST_LOCK:
                _CROWD_SYNC_STATE["pending"] = False
            sync_to_gist(force=True, only_files=["crowd_reports.csv"])
            with _VOTE_GIST_LOCK:
                _CROWD_SYNC_STATE["last_ts"] = time.time()
    finally:
        with _VOTE_GIST_LOCK:
            _CROWD_SYNC_STATE["active"] = False


@app.route("/api/verify", methods=["POST"])
def api_verify():
    data = request.get_json(force=True)
    verdict = str(data.get("verdict", "")).upper().strip()
    prev_verdict = str(data.get("prev_verdict", "")).upper().strip()
    if prev_verdict not in ("ARRIVED", "GHOST", "FULL"):
        prev_verdict = ""
    if verdict not in ("ARRIVED", "GHOST", "FULL", "UNDO"):
        return jsonify({"error": "Invalid verdict"}), 400
    if verdict == "UNDO" and not prev_verdict:
        return jsonify({"error": "Nothing to undo"}), 400
    if verdict == prev_verdict:
        verdict = "UNDO"

    now = datetime.now(TZ)
    trip_id = str(data.get("trip_id", ""))
    service_date = str(data.get("service_date", now.strftime("%Y-%m-%d")))
    route = data.get("route", "")
    stop_name = data.get("stop_name", "")
    api_status = data.get("api_status", "")
    prev_api_status = data.get("prev_api_status", api_status)
    key = f"{service_date}|{trip_id}"
    ts = now.strftime("%Y-%m-%d %H:%M:%S")
    headers = ["logged_at", "service_date", "route", "trip_id", "stop_name", "api_status", "verdict"]

    rows_to_log: list[dict] = []
    delta = 0

    with CACHE_LOCK:
        tally = CROWD_TALLY.setdefault(key, {"ARRIVED": 0, "GHOST": 0, "FULL": 0})
        now_epoch = now.timestamp()
        cutoff_epoch = now_epoch - _FULL_EXPIRY_SECS
        for _tmap in (CROWD_FULL_TIMES, CROWD_ARRIVED_TIMES):
            if key in _tmap:
                kept_times = [t for t in _tmap[key] if t >= cutoff_epoch]
                if kept_times:
                    _tmap[key] = kept_times
                else:
                    _tmap.pop(key, None)
        if verdict == "UNDO":
            if tally[prev_verdict] > 0:
                tally[prev_verdict] -= 1
                _undo_map = CROWD_FULL_TIMES if prev_verdict == "FULL" else (CROWD_ARRIVED_TIMES if prev_verdict == "ARRIVED" else None)
                if _undo_map is not None and _undo_map.get(key):
                    _undo_map[key].pop()
                    if not _undo_map[key]:
                        _undo_map.pop(key, None)
                delta = -1
                rows_to_log.append({
                    "logged_at": ts,
                    "service_date": service_date,
                    "route": route,
                    "trip_id": trip_id,
                    "stop_name": stop_name,
                    "api_status": prev_api_status,
                    "verdict": f"UNDO_{prev_verdict}",
                })
        else:
            if prev_verdict and prev_verdict != verdict and tally[prev_verdict] > 0:
                tally[prev_verdict] -= 1
                _undo_map = CROWD_FULL_TIMES if prev_verdict == "FULL" else (CROWD_ARRIVED_TIMES if prev_verdict == "ARRIVED" else None)
                if _undo_map is not None and _undo_map.get(key):
                    _undo_map[key].pop()
                    if not _undo_map[key]:
                        _undo_map.pop(key, None)
                delta -= 1
                rows_to_log.append({
                    "logged_at": ts,
                    "service_date": service_date,
                    "route": route,
                    "trip_id": trip_id,
                    "stop_name": stop_name,
                    "api_status": prev_api_status,
                    "verdict": f"UNDO_{prev_verdict}",
                })
            tally[verdict] += 1
            if verdict == "FULL":
                CROWD_FULL_TIMES.setdefault(key, []).append(now_epoch)
            elif verdict == "ARRIVED":
                CROWD_ARRIVED_TIMES.setdefault(key, []).append(now_epoch)
            delta += 1
            rows_to_log.append({
                "logged_at": ts,
                "service_date": service_date,
                "route": route,
                "trip_id": trip_id,
                "stop_name": stop_name,
                "api_status": api_status,
                "verdict": verdict,
            })
        tally_copy = _crowd_tally_snapshot(key, now_epoch)

    for row in rows_to_log:
        append_csv_safe(CROWD_CSV, headers, row)

    with CACHE_LOCK:
        if CACHE["payload"]:
            if "crowd_tallies" in CACHE["payload"]:
                CACHE["payload"]["crowd_tallies"][key] = dict(tally_copy)
            if "buses" in CACHE["payload"]:
                for bus in CACHE["payload"]["buses"]:
                    if bus["trip_id"] == trip_id and bus["service_date"] == service_date:
                        bus["crowd"] = dict(tally_copy)
            CACHE["payload"]["analytics"] = compute_phase2_analytics()

    if rows_to_log:
        threading.Thread(target=_trigger_immediate_gist_sync, daemon=True).start()

    return jsonify({
        "ok": True,
        "tally": tally_copy,
        "active_verdict": "" if verdict == "UNDO" else verdict,
        "delta": delta,
    })


@app.route("/api/health")
def api_health():
    expired, status_msg = check_lookup_expiry()
    return jsonify({
        "ok": True,
        "time": datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "feed_end_date": LOOKUP.get("feed_info", {}).get("feed_end_date", "unknown"),
        "lookup_expired": expired,
        "lookup_status": status_msg,
    })


@app.route("/api/refresh-gtfs", methods=["POST", "GET"])
def api_refresh_gtfs():
    force = request.args.get("force", "0") == "1"
    return jsonify(maybe_refresh_gtfs(force=force))


SHAPES_FILE = Path("data/maynooth_shapes.json")
_SHAPES_LOCK = threading.Lock()
_SHAPES_CACHE = {"mtime": None, "data": None}


def _load_shapes_data() -> dict | None:
    if not SHAPES_FILE.exists():
        return None
    mtime = SHAPES_FILE.stat().st_mtime
    with _SHAPES_LOCK:
        if _SHAPES_CACHE["data"] is not None and _SHAPES_CACHE["mtime"] == mtime:
            return _SHAPES_CACHE["data"]
        with SHAPES_FILE.open("r", encoding="utf-8") as f:
            data = json.load(f)
        _SHAPES_CACHE["data"] = data
        _SHAPES_CACHE["mtime"] = mtime
        return data


import math


def _compute_shape_bearing(trip_id: str, lat: float, lon: float):
    if not trip_id:
        return None
    data = _load_shapes_data()
    if not data:
        return None
    entry = data.get("trips", {}).get(trip_id)
    if not entry:
        return None
    sh_id, pat_idx = entry[0], entry[1]
    pts = data.get("shapes", {}).get(sh_id, []) if sh_id else []
    if len(pts) < 2:
        patterns = data.get("patterns", [])
        stops_map = data.get("stops", {})
        if 0 <= pat_idx < len(patterns):
            pts = [[stops_map[sid][1], stops_map[sid][2]] for sid in patterns[pat_idx] if sid in stops_map]
    if len(pts) < 2:
        return None
    cos_lat = math.cos(math.radians(lat))
    px, py = lon * cos_lat, lat
    best_dist_sq = float("inf")
    best_idx = -1
    for i in range(len(pts) - 1):
        ax, ay = pts[i][1] * cos_lat, pts[i][0]
        bx, by = pts[i + 1][1] * cos_lat, pts[i + 1][0]
        dx, dy = bx - ax, by - ay
        len_sq = dx * dx + dy * dy
        if len_sq > 0.0:
            t = ((px - ax) * dx + (py - ay) * dy) / len_sq
            t = 0.0 if t < 0.0 else (1.0 if t > 1.0 else t)
        else:
            t = 0.0
        cx, cy = ax + t * dx, ay + t * dy
        d_sq = (px - cx) ** 2 + (py - cy) ** 2
        if d_sq < best_dist_sq:
            best_dist_sq = d_sq
            best_idx = i
    if best_idx < 0 or best_dist_sq > (0.005 ** 2):
        return None
    for j in range(best_idx, len(pts) - 1):
        dx = (pts[j + 1][1] - pts[j][1]) * cos_lat
        dy = pts[j + 1][0] - pts[j][0]
        if (dx * dx + dy * dy) >= (0.00012 ** 2):
            return round((math.degrees(math.atan2(dx, dy)) + 360.0) % 360.0, 1)
    dx = (pts[best_idx + 1][1] - pts[best_idx][1]) * cos_lat
    dy = pts[best_idx + 1][0] - pts[best_idx][0]
    if dx == 0.0 and dy == 0.0:
        return None
    return round((math.degrees(math.atan2(dx, dy)) + 360.0) % 360.0, 1)


def _compute_shape_dist_km(trip_id: str, coords):
    if not trip_id or not coords:
        return None
    data = _load_shapes_data()
    if not data:
        return None
    entry = data.get("trips", {}).get(trip_id)
    if not entry:
        return None
    sh_id, pat_idx = entry[0], entry[1]
    pts = data.get("shapes", {}).get(sh_id, []) if sh_id else []
    if len(pts) < 2:
        patterns = data.get("patterns", [])
        stops_map = data.get("stops", {})
        if 0 <= pat_idx < len(patterns):
            pts = [[stops_map[sid][1], stops_map[sid][2]] for sid in patterns[pat_idx] if sid in stops_map]
    if len(pts) < 2:
        return None
    lat, lon = float(coords[0]), float(coords[1])
    cos_lat = math.cos(math.radians(lat))
    sx = 111.320 * cos_lat
    sy = 111.132
    px, py = lon * sx, lat * sy
    best_sq = float("inf")
    for i in range(len(pts) - 1):
        ax, ay = pts[i][1] * sx, pts[i][0] * sy
        bx, by = pts[i + 1][1] * sx, pts[i + 1][0] * sy
        dx, dy = bx - ax, by - ay
        len_sq = dx * dx + dy * dy
        if len_sq > 0.0:
            t = ((px - ax) * dx + (py - ay) * dy) / len_sq
            t = 0.0 if t < 0.0 else (1.0 if t > 1.0 else t)
        else:
            t = 0.0
        cx, cy = ax + t * dx, ay + t * dy
        d_sq = (px - cx) ** 2 + (py - cy) ** 2
        if d_sq < best_sq:
            best_sq = d_sq
    return round(math.sqrt(best_sq), 1)


def _resolve_bus_bearing(trip_id: str, coords, raw_bearing):
    if coords:
        sh_deg = _compute_shape_bearing(trip_id, coords[0], coords[1])
        if sh_deg is not None:
            return sh_deg
    if raw_bearing is not None:
        try:
            b_val = float(raw_bearing)
            if 0.0 < b_val <= 360.0:
                return round(b_val, 1)
        except (TypeError, ValueError):
            pass
    return None


@app.route("/api/trip-route/<trip_id>")
def api_trip_route(trip_id: str):
    data = _load_shapes_data()
    if not data:
        return jsonify({"found": False, "trip_id": trip_id, "reason": "shapes_unavailable"})
    entry = data.get("trips", {}).get(trip_id)
    if not entry:
        return jsonify({"found": False, "trip_id": trip_id, "reason": "trip_not_found"})
    sh_id, pat_idx, base_min, deltas = entry
    points = data.get("shapes", {}).get(sh_id, []) if sh_id else []
    patterns = data.get("patterns", [])
    stop_ids = patterns[pat_idx] if 0 <= pat_idx < len(patterns) else []
    stops_map = data.get("stops", {})
    stops_out = []
    cur_min = int(base_min)
    for i, sid in enumerate(stop_ids):
        if i > 0 and (i - 1) < len(deltas):
            cur_min += int(deltas[i - 1])
        info = stops_map.get(sid)
        if not info:
            continue
        stops_out.append({
            "stop_id": sid,
            "name": info[0],
            "lat": info[1],
            "lon": info[2],
            "sched_min": cur_min,
        })
    resp = jsonify({
        "found": True,
        "trip_id": trip_id,
        "points": points,
        "stops": stops_out,
    })
    resp.headers["Cache-Control"] = "public, max-age=300"
    return resp


@app.route("/api/export/<filename>")
def api_export(filename: str):
    allowed = {"baseline_events.csv", "transfer_alerts.csv", "crowd_reports.csv", "daily_summary.csv"}
    if filename not in allowed:
        return jsonify({"error": "File not allowed"}), 404
    fpath = Path("data") / filename
    if not fpath.exists():
        return jsonify({"error": "No data recorded yet"}), 404
    return send_file(fpath, mimetype="text/csv", as_attachment=True, download_name=filename)


_WORKER_STARTED = False


def start_background_worker():
    global _WORKER_STARTED
    if _WORKER_STARTED:
        return
    _WORKER_STARTED = True
    t = threading.Thread(target=background_logger_worker, daemon=True)
    t.start()


start_background_worker()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)

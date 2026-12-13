import json, struct, ast, asyncio, aiohttp, urllib3, time, os, sys, ssl, uuid, random, socket, math, contextvars, re, collections, argparse, hmac
from aiohttp import web
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
try:
    from google_play_scraper import app as play_scraper   # only used in a commented line
except Exception:
    play_scraper = None
from datetime import datetime 
from colorama import Fore, Style 

sys.dont_write_bytecode = True
urllib3.disable_warnings()
try:
    from message_ids import MESSAGE_ID_TO_NAME            # only used to name commands in logs
except Exception:
    MESSAGE_ID_TO_NAME = {}

version_url = 'https://version.common.redflamenco.com'
aes_key = bytes.fromhex("5967267463254445756836255a635e38")
aes_iv  = bytes.fromhex("366f795a4472323245337963686a4d25")
bio_text = "[B][C][00FF00] MeHeDi"
default_emote_id = 909000001

admin_uids = [14444444004, 5853144564]
accept_all_team_invite = True
auto_accept_friend = True
target_clan_id = 3108107082

game_version = None 
release_version = None 
login_url = None 
gop_url_1 = None 
gop_url_2 = None 
vercfg_sign = None 
field_106 = None 
access_token = None 
open_id = None 
platform = None 
account_id = None
region = None
jwt_token = None
server_url = None
timestamp = None
key = None
iv = None
stronghold_raw = None
nickname = None
chat_server = None
online_server = None
clan_id = None
clan_key = None
level = None
exp = None

chat_writer = None
online_writer = None

match_tasks = set()

def _spawn_match(json_data, account_id, region, game_version, stronghold_raw, shared=None):
    async def _runner():
        try:
            await process_game_udp(json_data, account_id, region, game_version, stronghold_raw)
        finally:
            # Match finished (UDP done). NOTE: cycle_done is now the TCP-gateway
            # "connected+ready" signal (set by tcp_online on reconnect, cleared on
            # match found) — it must stay independent of how long this UDP match
            # takes, so multiple matches can run in parallel while the TCP gateway
            # keeps cycling every ~2s. Do NOT touch cycle_done here.
            print(f"[MATCH:{account_id}] UDP match ended (parallel match-in-match: TCP gateway cycles independently)")
    t = asyncio.create_task(_runner())
    match_tasks.add(t)
    t.add_done_callback(match_tasks.discard)
    return t

async def _wait_all(events, timeout):
    try:
        await asyncio.wait_for(
            asyncio.gather(*[e.wait() for e in events]), timeout=timeout
        )
        return True
    except asyncio.TimeoutError:
        return False

CMD_PLAYER_JOIN    = 101
CMD_SAFE_ZONE      = 117
CMD_DEAD           = 107
CMD_KNOCK_DOWN     = 139
CMD_PENDING_REVIVE = 256
CMD_REVIVE         = 393
CMD_GRI_SYNC       = 1901
CMD_SYNC_TIME      = 2000
CMD_MY_STATE       = 2001
CMD_OTHER_STATES   = 2012
CMD_PLAYER_STATE_SYNC_WAITINGPHASE = 2038

SENDOPTION_NONE     = 0
SENDOPTION_RELIABLE = 2
FLAG_ENCRYPTED      = 1

SEND_HZ          = 10.0
MOVE_INTERVAL    = 1.0 / SEND_HZ
MOVE_STEP        = 515.0
MOVE_STEP_FAST   = 670.0   # when far from aim (matches working MAX_STEP)
SERVER_TICK_HZ   = 30.0
MOVE_ARRIVE_DIST = 150.0
MOVE_CLIMB_RATE  = 0.35
MOVE_DODGE       = 500.0
MOVE_TURN_DEG    = 120.0
TARGET_STALE     = 3.0
TARGET_COAST     = 3.0

PHASE_NAMES    = {1: "PREPARE", 2: "phase2", 3: "FIGHT", 4: "phase4", 5: "ROUND_END"}

ZONE_RADIUS_SCALE    = 1000.0
ZONE_DANGER_FRACTION = 0.75
RESYNC_DIST          = 120000.0
BLOCK_DIST           = 1500.0
BLOCK_TICKS          = 5
SLIDE_HOLD           = 1.5
MOVE_DEFAULT_POS     = (128749, 15456, 590657)
MOVE_PATROL_RADIUS   = 3500.0

movement_type          = "zone_center"   # stay in the middle of the zone (other modes still honour the zone leash)
follow_distance        = 250.0
SPIN_DEG_NORMAL        = 90.0
SPIN_DEG_ENEMY         = 144.0
ZONE_ORBIT_RADIUS      = 1200.0   # patrol circle around the zone centre (units are mm -> 4 m)
ZONE_HOLD_FRACTION     = 0.05     # never patrol wider than 5% of the zone radius
ZONE_MIN_HOLD          = 1000.0   # ...but never tighter than 1 m
ZONE_RUSH_ENTER        = 2.5      # farther than hold_r*1.6 from centre -> run straight at it
ZONE_RUSH_LEAVE        = 3.5      # hysteresis: once patrolling, only re-rush beyond hold_r*2.2
ZONE_PRINT_GAP         = 2.0      # min seconds between INSIDE/OUTSIDE/MIDDLE terminal lines

# anti-stuck (judged from the position the SERVER echoes back for us)
STUCK_WINDOW           = 1.0      # seconds per evaluation window
STUCK_MIN_RATIO        = 0.25     # server must have moved us >= 25% of what we commanded
STUCK_MIN_SAMPLES      = 3        # need >= 3 server position samples in a window to judge
ESCAPE_BASE_SEC        = 2.0
ESCAPE_MAX_SEC         = 4.0
ESCAPE_PROBE_SEC       = 0.5      # while escaping, re-check every 0.5 s and turn if still blocked
ESCAPE_REACH           = 4000.0
STUCK_LOCAL_EVENTS     = 3        # this many stuck events in STUCK_LOCAL_WINDOW near the centre ...
STUCK_LOCAL_WINDOW     = 30.0
HOLD_OVERRIDE_SEC      = 30.0     # ... => centre is physically blocked: patrol a free spot next to it
TEAMMATE_NEAR_DIST     = 1000.0
PLAYER_SWITCH_INTERVAL = 4.0

# BR Rank chances: 20% zone, 60% teammates, 20% enemies
CHANCE_TEAMMATE_BR     = 60.0
CHANCE_ENEMY_BR        = 20.0
CHANCE_ZONE_BR         = 20.0

DEFAULT_SPAWN_POS = {
    8:  (128749, 15456, 590657),
}

def get_default_pos(ms):
    gmode = ms.get("game_mode", 8) if isinstance(ms, dict) else 8
    return DEFAULT_SPAWN_POS.get(gmode, MOVE_DEFAULT_POS)

MOVE_HZ = SEND_HZ
DASH_VEL = 500
POSE_STANDING = 5   # pose code sent when standing
POSE_DASHING  = 3   # pose code sent when dashing/moving
STEP_PER_TICK = MOVE_STEP
STICK_DIST = MOVE_ARRIVE_DIST
CHASE_Y_LERP = MOVE_CLIMB_RATE
CMD_PLAYER_STATE_UPLOAD = CMD_MY_STATE


def _zag(v):
    return (v >> 1) ^ -(v & 1)

def parse_player_join(body):
    if body is None or len(body) < 4:
        return None
    try:
        p = 0
        user_id, p = _rd_varint(body, p)
        _samo_id, p = _rd_varint(body, p)
        player_id, p = _rd_varint(body, p)
        raw_len, p = _rd_varint(body, p)
        n = _zag(raw_len)
        if n < 0 or p + n > len(body):
            name = ""
        else:
            name = body[p:p + n].decode("utf-8", "replace")
    except (IndexError, ValueError):
        return None
    return user_id, player_id, name

def decode_server_time(body):
    if body is None or len(body) < 1:
        return None
    try:
        tick, p = _rd_varint(body, 0)
        phase = body[p] if p < len(body) else 0
    except (IndexError, ValueError):
        return None
    return tick, phase

def get_match_phase(body):
    if body is None or len(body) < 2:
        return None
    try:
        block_len = struct.unpack_from("<H", body, 0)[0]
        p = 2
        end = min(2 + block_len, len(body))
        fields = {}
        while p < end:
            fid = body[p]; p += 1
            if p >= end: break
            val, p = _rd_varint(body, p)
            fields[fid] = val
        if 3 not in fields:
            return None
        val = fields[3]
        if val < 0x10000:
            return None
        phase = (val >> 16) & 0xFFFF
        start = (val >> 32) & 0xFFFFFFFF
        end_t = val & 0xFFFF
        return phase, fields.get(2), start, end_t
    except Exception:
        return None

def decode_safezone(body):
    """CMD 117 S2C_RUDP_SafeZone_Changed.
    stage(1B) outer(x,z zigzag-varint + radius varint) inner(x,z + radius)
    time_span_type(1B) start_time end_time (varint) quick_preshrink(1B) random_inner(1B) minimap_scale(float bits varint)
    The first part is mandatory; the tail is decoded best-effort so a short body never loses the circles.
    """
    try:
        p = 0
        stage = body[p]; p += 1
        x, p = _rd_varint(body, p); z, p = _rd_varint(body, p)
        outer_center = (_zag(x), _zag(z))
        outer_radius, p = _rd_varint(body, p)
        x, p = _rd_varint(body, p); z, p = _rd_varint(body, p)
        inner_center = (_zag(x), _zag(z))
        inner_radius, p = _rd_varint(body, p)
    except Exception:
        return None
    out = {"stage": stage,
           "outer_center": outer_center, "outer_radius": outer_radius,
           "inner_center": inner_center, "inner_radius": inner_radius,
           "time_span_type": None, "start_time": None, "end_time": None,
           "quick_preshrink": None, "random_inner": None, "minimap_scale": None}
    try:
        out["time_span_type"] = body[p]; p += 1
        out["start_time"], p = _rd_varint(body, p)
        out["end_time"], p = _rd_varint(body, p)
        out["quick_preshrink"] = body[p]; p += 1
        out["random_inner"] = body[p]; p += 1
        bits, p = _rd_varint(body, p)
        out["minimap_scale"] = struct.unpack("<f", struct.pack("<I", bits & 0xFFFFFFFF))[0]
    except Exception:
        pass
    return out

def decode_players_v2(body):
    players = {}
    if not body or len(body) < 4:
        return players
    p = 2
    while p < len(body) - 1:
        try:
            sid = body[p]; p += 1
            x, p = _rd_varint(body, p); y, p = _rd_varint(body, p); z, p = _rd_varint(body, p)
            vx, p = _rd_varint(body, p); vy, p = _rd_varint(body, p); vz, p = _rd_varint(body, p)
            yrot = body[p]; p += 1
            ay = body[p]; p += 1; axz = body[p]; p += 1
            ps = body[p]; p += 1; pp = body[p]; p += 1
            plat, p = _rd_varint(body, p)
            cust = body[p]; p += 1
        except (IndexError, ValueError):
            break
        pos = (_zag(x), _zag(y), _zag(z))
        if not (1 <= sid <= 64) or any(abs(v) > 4000000 for v in pos):
            break
        players[sid] = {"pos": pos, "vel": (_zag(vx), _zag(vy), _zag(vz)),
                        "yrot": yrot, "aim_y": ay, "aim_xz": axz,
                        "physx_state": ps, "physx_pose": pp,
                        "platform": plat, "custom": cust}
    return players

def move_mode():
    m = str(movement_type).strip().lower()
    if m in ("follow_enemie", "follow_enemy"):
        return "follow_enemie"
    if m in ("zone_center", "follow_teammate"):
        return m
    return "auto"

def move_new_state(acc_id, mode_name="BR_RANK", host_uid=None, guest_id=None, game_mode=8):
    gmode = int(game_mode) if game_mode else 8
    init_pos = DEFAULT_SPAWN_POS.get(gmode, MOVE_DEFAULT_POS)
    return {
        "account_id": int(acc_id) if acc_id else 0,
        "guest_id": int(guest_id) if guest_id else None,
        "host_uid": int(host_uid) if host_uid else None,
        "game_mode": gmode,
        "my_id": None, "my_short": None, "my_pos": None, "server_pos": None,
        "anchor_pos": init_pos,
        "blocked_ticks": 0,
        "roster": {},
        "players": {},
        "target": None,
        "target_mode": "zone_center",
        "target_switch_time": 0.0,
        "next_decision_time": 0.0,
        "zone_center": None, "zone_radius": 0.0,
        "zone_stage": None, "zone_src": None, "zone_window": None,
        "zone_outer_center": None, "zone_outer_radius": 0.0,
        "zone_updates": 0, "zone_where_prev": None, "zone_where_print_at": 0.0,
        "hold_r": ZONE_ORBIT_RADIUS, "nav_mode": "IDLE", "nav_prev": None,
        "orbit_angle": None, "orbit_dir": 1.0,
        "escape_until": 0.0, "escape_heading": 0.0, "stuck_tries": 0, "stuck_events": 0,
        "stuck_win_start": None, "win_cmd_ticks": 0, "srv_path": 0.0, "srv_samples": 0,
        "server_pos_time": -1e9, "resyncs": 0, "warned_no_zone": False,
        "srv_path_total": 0.0, "srv_samples_total": 0, "esc_probe_end": 0.0, "esc_probe_ticks": 0,
        "esc_path_mark": 0.0, "esc_samples_mark": 0, "esc_sweep_i": 0, "stuck_times": [],
        "hold_override": None, "hold_override_until": 0.0, "last_free_pos": None,
        "stuck_pts": [], "last_stuck_at": -1e9,
        "phase": None, "round_no": None,
        "alive": True,
        "server_tick": None, "tick_local": None, "tick_rate": 30.0,
        "joined_at": None,
        "yaw": 0.0,
        "slide_sign": 1.0, "slide_until": 0.0, "dodge_tries": 1,
        "errors": 0, "warned_join": False, "pos_known": False,
        "ticks": 0,
        "mode_name": mode_name,
        "start_time": time.time(),
    }

def move_on_join(ms, body, now):
    info = parse_player_join(body)
    if info is None:
        return
    uid, full_id, name = info
    clean_name = "".join(c for c in name if c.isprintable()).strip() or name.strip() or "Player"
    short_id = full_id & 0xFF
    ms["roster"][short_id] = (full_id, clean_name, uid)
    is_me = False
    acc = ms.get("account_id")
    gid = ms.get("guest_id")
    if acc:
        try:
            acc_int = int(acc)
            uid_int = int(uid)
            if uid_int == acc_int or _zag(uid_int) == acc_int:
                is_me = True
        except Exception:
            pass
    if gid and not is_me:
        try:
            gid_int = int(gid)
            uid_int = int(uid)
            if uid_int == gid_int or _zag(uid_int) == gid_int:
                is_me = True
        except Exception:
            pass
    if is_me or (ms.get("my_short") is not None and short_id == ms["my_short"]):
        ms["my_id"]    = full_id
        ms["my_short"] = short_id
        ms["my_team"]  = (full_id >> 24) & 0xFF
        if ms["joined_at"] is None:
            ms["joined_at"] = now
        print(f"[{ms.get('mode_name','GAME')}] [MOVE] Joined: short={short_id} id=0x{full_id:08X} name={clean_name}", flush=True)
    else:
        is_mate = move_is_teammate(ms, short_id)
        role = "Teammate" if is_mate else "Enemy"
        print(f"[{ms.get('mode_name','GAME')}] [MOVE] Player: short={short_id} name={clean_name} ({role})", flush=True)

def move_on_down(ms, body):
    if not body:
        return
    pid, _ = _rd_varint(body, 0)
    if ms["my_id"] is not None and pid == ms["my_id"] and ms["alive"]:
        ms["alive"] = False
        print(f"[{ms.get('mode_name','GAME')}] [MOVE] We are down", flush=True)

def move_on_revive(ms, body):
    if not body:
        return
    pid, _ = _rd_varint(body, 0)
    if ms["my_id"] is not None and pid == ms["my_id"] and not ms["alive"]:
        ms["alive"] = True
        print(f"[{ms.get('mode_name','GAME')}] [MOVE] Revived", flush=True)

def move_on_gri(ms, body):
    parsed = get_match_phase(body)
    if parsed is None:
        return
    phase, round_no, _start, _end = parsed
    ms["phase"] = phase
    if round_no is not None:
        ms["round_no"] = round_no
    print(f"[{ms.get('mode_name','GAME')}] [MOVE] Phase: {PHASE_NAMES.get(phase, 'phase%d' % phase)}", flush=True)

def move_tag(ms):
    return f"[{ms.get('mode_name', 'GAME')}:{ms.get('account_id', '?')}]"

def move_m(mm):
    return f"{mm / 1000.0:.1f}m"

def move_pick_zone_circle(zone):
    """Pick ONE circle and always return its centre and radius as a matching pair.
    Prefers the inner (next / target) circle; falls back to the outer circle.
    The old code did `inner_center or outer_center` + `inner_radius or outer_radius`, which mixes
    the two (a tuple like (0, 0) is truthy) and sent the bot to (0,0) with the outer radius."""
    oc, orad = zone.get("outer_center"), zone.get("outer_radius") or 0
    ic, irad = zone.get("inner_center"), zone.get("inner_radius") or 0
    if irad > 0 and ic is not None:
        if orad > 0 and oc is not None:
            gap = math.hypot(ic[0] - oc[0], ic[1] - oc[1])
            if gap + irad * ZONE_RADIUS_SCALE > orad * ZONE_RADIUS_SCALE * 1.05 + 2000.0:
                return oc, orad, "outer (inner circle not inside outer)"
        return ic, irad, "inner"
    if orad > 0 and oc is not None:
        return oc, orad, "outer"
    return None, 0, None

def move_zone_hold_radius(ms):
    zr = ms.get("zone_radius", 0.0)
    r = ZONE_ORBIT_RADIUS
    if zr > 0:
        r = min(r, zr * ZONE_HOLD_FRACTION)
    return max(r, ZONE_MIN_HOLD)

def move_zone_status(ms):
    """(distance_to_centre, zone_radius, where) or None. where = MIDDLE / INSIDE / OUTSIDE."""
    c = ms.get("zone_center"); zr = ms.get("zone_radius", 0.0); my = ms.get("my_pos")
    if c is None or zr <= 0 or my is None:
        return None
    d = math.hypot(my[0] - c[0], my[2] - c[-1])
    if d > zr:
        where = "OUTSIDE"
    elif ms.get("nav_mode") == "HOLD" or d <= move_zone_hold_radius(ms) * ZONE_RUSH_ENTER:
        where = "MIDDLE"
    else:
        where = "INSIDE"
    return d, zr, where

def move_on_safe_zone(ms, body, now=None):
    now = time.monotonic() if now is None else now
    tag = move_tag(ms)
    zone = decode_safezone(body)
    if zone is None:
        print(f"{tag} [ZONE] CMD117 decode FAILED (body={len(body) if body else 0}B)", flush=True)
        return
    center, radius, src = move_pick_zone_circle(zone)
    if center is None:
        print(f"{tag} [ZONE] CMD117 stage={zone['stage']} has no usable circle "
              f"(outer r={zone['outer_radius']} inner r={zone['inner_radius']}) - ignored", flush=True)
        return
    new_c = (int(center[0]), int(center[1]))
    new_r = float(radius) * ZONE_RADIUS_SCALE
    changed = ms.get("zone_center") != new_c or abs(ms.get("zone_radius", 0.0) - new_r) > 1.0
    ms["zone_center"] = new_c
    ms["zone_radius"] = new_r
    ms["zone_stage"] = zone["stage"]
    ms["zone_src"] = src
    ms["zone_outer_center"] = zone["outer_center"]
    ms["zone_outer_radius"] = float(zone["outer_radius"]) * ZONE_RADIUS_SCALE
    ms["zone_updates"] = ms.get("zone_updates", 0) + 1
    st, en = zone.get("start_time"), zone.get("end_time")
    ms["zone_window"] = (en - st) if (st is not None and en is not None) else None
    if changed:
        ms["orbit_angle"] = None
        ms["escape_until"] = 0.0
        ms["stuck_tries"] = 0
        ms["stuck_win_start"] = None
        ms["hold_override"] = None
        ms["stuck_times"] = []
        ms["nav_mode"] = "RUSH"
    my = ms.get("my_pos")
    if my is not None:
        d = math.hypot(my[0] - new_c[0], my[2] - new_c[1])
        here = f"we are {move_m(d)} from centre -> {'INSIDE' if d <= new_r else 'OUTSIDE'}"
    else:
        here = "our position not known yet"
    win = f" | window={ms['zone_window']}s (t {st}->{en})" if ms["zone_window"] is not None else ""
    shr = ""
    if zone.get("quick_preshrink") is not None:
        shr = f" | quick_preshrink={zone['quick_preshrink']} random_inner={zone['random_inner']}"
    print(f"{tag} [ZONE] {'NEW' if changed else 'refresh'} #{ms['zone_updates']} stage={zone['stage']} "
          f"target={src} centre={new_c} r={move_m(new_r)} | outer centre={zone['outer_center']} "
          f"r={move_m(float(zone['outer_radius']) * ZONE_RADIUS_SCALE)}{win}{shr} | {here}", flush=True)

def move_on_server_time(ms, body, now, send=None):
    parsed = decode_server_time(body)
    if parsed is None:
        return
    tick = parsed[0]
    if ms["server_tick"] is not None and ms["tick_local"] is not None:
        dt    = now - ms["tick_local"]
        dtick = tick - ms["server_tick"]
        if dt > 0.5 and 0 < dtick < 10000:
            ms["tick_rate"] = ms["tick_rate"] * 0.7 + (dtick / dt) * 0.3
    ms["server_tick"] = tick
    ms["tick_local"]  = now
    if send:
        send(CMD_SYNC_TIME, SENDOPTION_NONE, 0, 1, _build_sync_time_ack(tick))

def move_seed_my_pos(ms, pos, now=None):
    prev_srv = ms.get("server_pos")
    ms["server_pos"] = pos
    if now is not None:
        ms["server_pos_time"] = now
        ms["srv_samples"] = ms.get("srv_samples", 0) + 1
        ms["srv_samples_total"] = ms.get("srv_samples_total", 0) + 1
        if prev_srv is not None:
            step = math.hypot(pos[0] - prev_srv[0], pos[2] - prev_srv[2])
            if step < RESYNC_DIST:
                ms["srv_path"] = ms.get("srv_path", 0.0) + step
                ms["srv_path_total"] = ms.get("srv_path_total", 0.0) + step
    mine = ms["my_pos"]
    if mine is None or not ms["pos_known"]:
        ms["my_pos"] = pos
        ms["pos_known"] = True
        ms["blocked_ticks"] = 0
        # the fallback patrol point must be where we REALLY spawned, not the hard-coded default
        ms["anchor_pos"] = pos
        return
    gap = math.hypot(pos[0] - mine[0], pos[2] - mine[2])
    if gap > RESYNC_DIST:
        ms["my_pos"] = pos
        ms["blocked_ticks"] = 0
        ms["resyncs"] = ms.get("resyncs", 0) + 1
    elif gap > BLOCK_DIST:
        ms["blocked_ticks"] += 1
        if ms["blocked_ticks"] >= BLOCK_TICKS:
            ms["my_pos"] = pos          # NOTE: blocked_ticks stays >= BLOCK_TICKS so move_plan's sideways dodge fires
            ms["resyncs"] = ms.get("resyncs", 0) + 1
    else:
        ms["blocked_ticks"] = 0

def move_on_my_state(ms, body, now=None):
    if not body or len(body) < 4:
        return
    try:
        p = 0
        _mt, p = _rd_varint(body, p)
        _cnt, p = _rd_varint(body, p)
        short_id, p = _rd_varint(body, p)
        x, p = _rd_varint(body, p)
        y, p = _rd_varint(body, p)
        z, p = _rd_varint(body, p)
        pos = (_zag(x), _zag(y), _zag(z))
        if not (1 <= short_id <= 64):
            return
        # CMD_MY_STATE সবসময় এই account এর নিজের state — short যাই হোক accept করো
        if ms.get("my_short") is None:
            ms["my_short"] = short_id
            if ms.get("my_id") is None:
                team = ms.get("my_team") or 1
                ms["my_id"] = (team << 24) | short_id
            if short_id in ms.get("roster", {}):
                full_id = ms["roster"][short_id][0]
                ms["my_id"] = full_id
                ms["my_team"] = (full_id >> 24) & 0xFF
            print(f"[{ms.get('mode_name','GAME')}] [MOVE] my_short set from CMD_MY_STATE: short={short_id}", flush=True)
        elif ms["my_short"] != short_id:
            # server দিল অন্য short — update করো
            ms["my_short"] = short_id
            if short_id in ms.get("roster", {}):
                full_id = ms["roster"][short_id][0]
                ms["my_id"] = full_id
                ms["my_team"] = (full_id >> 24) & 0xFF
        move_seed_my_pos(ms, pos, now)
    except Exception:
        pass

def move_on_waiting_phase(ms, body, now):
    players = decode_players_v2(body)
    if not players:
        return
    if ms.get("my_short") is not None and ms["my_short"] in players:
        move_seed_my_pos(ms, players[ms["my_short"]]["pos"], now)
    for short, info in players.items():
        if ms.get("my_short") is not None and short == ms["my_short"]:
            continue
        prev = ms["players"].get(short)
        vel  = prev["vel"] if prev else (0.0, 0.0)
        if prev:
            dt = now - prev["seen"]
            if 0.01 < dt < 2.0:
                vx = (info["pos"][0] - prev["pos"][0]) / dt
                vz = (info["pos"][2] - prev["pos"][2]) / dt
                if abs(vx) < 30000 and abs(vz) < 30000:
                    vel = (vx, vz)
        ms["players"][short] = {"pos": info["pos"], "vel": vel, "seen": now,
                                "pose": info.get("physx_pose", 0)}

def move_on_other_states(ms, body, now):
    players = decode_players_v2(body)
    if not players:
        return
    if ms.get("my_short") is not None and ms["my_short"] in players:
        move_seed_my_pos(ms, players[ms["my_short"]]["pos"], now)
    for short, info in players.items():
        if ms.get("my_short") is not None and short == ms["my_short"]:
            continue
        prev = ms["players"].get(short)
        vel  = prev["vel"] if prev else (0.0, 0.0)
        if prev:
            dt = now - prev["seen"]
            if 0.01 < dt < 2.0:
                vx = (info["pos"][0] - prev["pos"][0]) / dt
                vz = (info["pos"][2] - prev["pos"][2]) / dt
                if abs(vx) < 30000 and abs(vz) < 30000:
                    vel = (vx, vz)
        ms["players"][short] = {"pos": info["pos"], "vel": vel, "seen": now,
                                "pose": info.get("physx_pose", 0)}

def move_dispatch(ms, cmd, body, now, send=None):
    try:
        if cmd == CMD_PLAYER_JOIN:
            move_on_join(ms, body, now)
        elif cmd in (CMD_DEAD, CMD_KNOCK_DOWN, CMD_PENDING_REVIVE):
            move_on_down(ms, body)
        elif cmd == CMD_REVIVE:
            move_on_revive(ms, body)
        elif cmd == CMD_GRI_SYNC:
            move_on_gri(ms, body)
        elif cmd == CMD_SAFE_ZONE:
            move_on_safe_zone(ms, body, now)
        elif cmd == CMD_SYNC_TIME:
            move_on_server_time(ms, body, now, send)
        elif cmd == CMD_MY_STATE:
            move_on_my_state(ms, body, now)
        elif cmd == CMD_PLAYER_STATE_SYNC_WAITINGPHASE:
            move_on_waiting_phase(ms, body, now)
        elif cmd == CMD_OTHER_STATES:
            move_on_other_states(ms, body, now)
    except Exception as e:
        ms["errors"] = ms.get("errors", 0) + 1
        if ms["errors"] <= 10:
            print(f"[MOVE] handler cmd={cmd} error: {e}", flush=True)

def move_is_teammate(ms, short):
    if ms.get("my_short") is not None and short == ms["my_short"]:
        return False
    entry = ms["roster"].get(short)
    if entry is None:
        return False
    full_id = entry[0]
    p_uid = entry[2] if len(entry) > 2 else None
    if ms.get("host_uid") is not None and (p_uid == ms["host_uid"] or full_id == ms["host_uid"]):
        return True
    if ms.get("my_id") is not None:
        return ((full_id >> 24) & 0xFF) == ((ms["my_id"] >> 24) & 0xFF)
    return ((full_id >> 24) & 0xFF) == 1

def move_nearest_enemy(ms):
    my = ms.get("my_pos")
    if not my or not ms.get("players"):
        return None, float("inf")
    nearest = None
    min_d = float("inf")
    for short, p in ms["players"].items():
        if move_is_teammate(ms, short):
            continue
        d = math.hypot(p["pos"][0] - my[0], p["pos"][2] - my[2])
        if d < min_d:
            min_d = d
            nearest = (short, p, d)
    return nearest, min_d

def move_is_near_enemy(ms, threshold=5000.0):
    _near, d = move_nearest_enemy(ms)
    return d <= threshold

def move_get_teammates(ms, now):
    my = ms.get("my_pos")
    if not my or not ms.get("players"):
        return {}
    mates = {}
    for short, p in ms["players"].items():
        if short == ms.get("my_short") or now - p["seen"] > TARGET_STALE:
            continue
        if move_is_teammate(ms, short):
            d = math.hypot(p["pos"][0] - my[0], p["pos"][2] - my[2])
            mates[short] = (p, d)
    return mates

def move_get_enemies(ms, now):
    my = ms.get("my_pos")
    if not my or not ms.get("players"):
        return {}
    enemies = {}
    for short, p in ms["players"].items():
        if short == ms.get("my_short") or now - p["seen"] > TARGET_STALE:
            continue
        if not move_is_teammate(ms, short):
            d = math.hypot(p["pos"][0] - my[0], p["pos"][2] - my[2])
            enemies[short] = (p, d)
    return enemies

def move_circle_point(ms, my, center, radius):
    """Next point on a circle (radius) around centre = (x, _, z), one step of arc ahead of where we are now.
    Taken from our real angle every tick, so it self-corrects and never leaves us standing."""
    cx, cz = center[0], center[2]
    dx, dz = my[0] - cx, my[2] - cz
    if math.hypot(dx, dz) > 50.0:
        ang = math.atan2(dz, dx)
    else:
        ang = ms.get("orbit_angle")
        if ang is None:
            ang = random.uniform(0.0, 2.0 * math.pi)
    ang += ms.get("orbit_dir", 1.0) * (MOVE_STEP / max(radius, 300.0))
    ms["orbit_angle"] = ang % (2.0 * math.pi)
    return (cx + radius * math.cos(ang), my[1], cz + radius * math.sin(ang))

def move_zone_orbit_point(ms, my, now):
    """Keep the bot in the MIDDLE of the zone: run at the centre, then patrol a small circle around it
    (non-stop movement, never standing still)."""
    c = ms.get("zone_center")
    if c is not None and ms.get("zone_radius", 0) > 0:
        cx, cz = c[0], c[-1]
    else:
        anchor = ms.get("anchor_pos") or my
        cx, cz = anchor[0], anchor[2]
    ov = ms.get("hold_override")
    if ov is not None:
        if now < ms.get("hold_override_until", 0.0):
            cx, cz = ov
        else:
            ms["hold_override"] = None
            print(f"{move_tag(ms)} [ZONE] retrying the true zone centre {c}", flush=True)
    hold_r = move_zone_hold_radius(ms)
    ms["hold_r"] = hold_r
    dist = math.hypot(my[0] - cx, my[2] - cz)
    leave = ZONE_RUSH_LEAVE if ms.get("nav_mode") == "HOLD" else ZONE_RUSH_ENTER
    if dist > hold_r * leave:
        ms["nav_mode"] = "RUSH"
        ms["orbit_angle"] = None
        return (int(cx), my[1], int(cz)), 0.0
    ms["nav_mode"] = "HOLD"
    pt = move_circle_point(ms, my, (cx, my[1], cz), hold_r)
    return (int(pt[0]), pt[1], int(pt[2])), 0.0

def move_update_decision(ms, now):
    my = ms.get("my_pos") or get_default_pos(ms)
    mates = move_get_teammates(ms, now)
    enemies = move_get_enemies(ms, now)
    cur_target = ms.get("target")
    cur_mode = ms.get("target_mode")
    time_on_target = now - ms.get("target_switch_time", 0.0)
    decision_due = now >= ms.get("next_decision_time", 0.0)
    near_mates = {s: item for s, item in mates.items() if item[1] <= TEAMMATE_NEAR_DIST}
    if near_mates:
        if cur_mode == "follow_teammate_near" and cur_target in near_mates and time_on_target < PLAYER_SWITCH_INTERVAL:
            return
        candidates = list(near_mates.keys())
        if len(candidates) > 1 and cur_target in candidates:
            candidates.remove(cur_target)
        chosen = min(candidates, key=lambda s: near_mates[s][1]) if candidates else cur_target
        ms["target"] = chosen
        ms["target_mode"] = "follow_teammate_near"
        ms["target_switch_time"] = now
        ms["next_decision_time"] = now + PLAYER_SWITCH_INTERVAL
        return
    if not decision_due and time_on_target < PLAYER_SWITCH_INTERVAL:
        if cur_mode in ("zone_center", "follow_enemie", "follow_teammate"):
            return
    if not mates and enemies:
        roll_mode = "follow_enemie"
    else:
        total_p = CHANCE_TEAMMATE_BR + CHANCE_ENEMY_BR + CHANCE_ZONE_BR
        roll = random.uniform(0.0, total_p)
        if roll < CHANCE_TEAMMATE_BR:
            roll_mode = "follow_teammate"
        elif roll < (CHANCE_TEAMMATE_BR + CHANCE_ENEMY_BR):
            roll_mode = "follow_enemie"
        else:
            roll_mode = "zone_center"
    if roll_mode == "follow_teammate" and mates:
        candidates = list(mates.keys())
        if len(candidates) > 1 and cur_target in candidates:
            candidates.remove(cur_target)
        chosen = min(candidates, key=lambda s: mates[s][1]) if candidates else cur_target
        ms["target"] = chosen
        ms["target_mode"] = "follow_teammate"
    elif (roll_mode == "follow_enemie" or not mates) and enemies:
        candidates = list(enemies.keys())
        if len(candidates) > 1 and cur_target in candidates:
            candidates.remove(cur_target)
        chosen = min(candidates, key=lambda s: enemies[s][1]) if candidates else cur_target
        ms["target"] = chosen
        ms["target_mode"] = "follow_enemie"
    else:
        ms["target"] = None
        ms["target_mode"] = "zone_center"
    ms["target_switch_time"] = now
    ms["next_decision_time"] = now + PLAYER_SWITCH_INTERVAL

def move_pick_target(ms, now, mode):
    my = ms["my_pos"]
    cands = {}
    for short, p in ms["players"].items():
        if short == ms["my_short"] or now - p["seen"] > TARGET_STALE:
            continue
        mate = move_is_teammate(ms, short)
        if mode == "follow_teammate" and not mate:
            continue
        if mode == "follow_enemie" and mate:
            continue
        cands[short] = math.hypot(p["pos"][0] - my[0], p["pos"][2] - my[2])
    if not cands:
        chosen = None
    elif ms["target"] in cands:
        chosen = ms["target"]
    else:
        chosen = min(cands, key=cands.get)
    ms["target"] = chosen
    return chosen

def move_target_pos(p, now):
    gap = now - p["seen"]
    if gap <= 0.05 or gap > TARGET_COAST:
        return p["pos"]
    vx, vz = p["vel"]
    return (p["pos"][0] + vx * gap, p["pos"][1], p["pos"][2] + vz * gap)

def move_aim_point(ms, now):
    mode_cfg = move_mode()
    my = ms.get("my_pos") or get_default_pos(ms)
    # 0. anti-stuck escape beats everything for a short burst
    if now < ms.get("escape_until", 0.0):
        h = ms.get("escape_heading", 0.0)
        ms["nav_mode"] = "ESCAPE"
        return (my[0] + math.cos(h) * ESCAPE_REACH, my[1], my[2] + math.sin(h) * ESCAPE_REACH), 0.0
    # 1. zone first: default mode, or any mode when we drift past the danger fraction of the zone
    zc, zr = ms.get("zone_center"), ms.get("zone_radius", 0.0)
    if mode_cfg == "zone_center":
        return move_zone_orbit_point(ms, my, now)
    if zc is not None and zr > 0:
        if math.hypot(my[0] - zc[0], my[2] - zc[-1]) > zr * ZONE_DANGER_FRACTION:
            return move_zone_orbit_point(ms, my, now)
    if mode_cfg == "auto":
        move_update_decision(ms, now)
        mode = ms.get("target_mode", "zone_center")
        target = ms.get("target")
        if mode in ("br_follow_near", "follow_teammate_near") and target in ms.get("players", {}):
            p = ms["players"][target]
            ms["nav_mode"] = "FOLLOW"
            return move_target_pos(p, now), float(follow_distance)
        if mode == "follow_teammate" and target in ms.get("players", {}):
            p = ms["players"][target]
            ms["nav_mode"] = "FOLLOW"
            return move_target_pos(p, now), float(follow_distance)
        if mode == "follow_enemie" and target in ms.get("players", {}):
            p = ms["players"][target]
            ms["nav_mode"] = "FOLLOW"
            return move_target_pos(p, now), 350.0
        return move_zone_orbit_point(ms, my, now)
    short = move_pick_target(ms, now, mode_cfg)
    if short is not None:
        ms["nav_mode"] = "FOLLOW"
        return move_target_pos(ms["players"][short], now), float(follow_distance)
    return move_zone_orbit_point(ms, my, now)

def move_patrol_point(ms, my, now):
    anchor = ms.get("anchor_pos") or my
    rad = math.radians((now * 60.0) % 360.0)
    return (anchor[0] + MOVE_PATROL_RADIUS * math.cos(rad), my[1],
            anchor[2] + MOVE_PATROL_RADIUS * math.sin(rad))

def move_pid(ms):
    if ms.get("my_id") is not None:
        return ms["my_id"]
    if ms.get("my_short") is not None:
        team = ms.get("my_team") or 1
        return (team << 24) | ms["my_short"]
    acc = ms.get("account_id", 0)
    return (acc & 0xFFFF) | 0x01000000

def move_plan(ms, now):
    my = ms["my_pos"]
    if my is None:
        my = get_default_pos(ms)
        ms["my_pos"] = my
    aim = move_aim_point(ms, now)
    if aim is None:
        point, stop_dist = move_patrol_point(ms, my, now), 0.0
    else:
        point, stop_dist = aim
    dx = point[0] - my[0]
    dz = point[2] - my[2]
    dist = math.hypot(dx, dz)
    new_y = int(my[1] + (point[1] - my[1]) * MOVE_CLIMB_RATE)
    skip_dodge = ms.get("nav_mode") == "ESCAPE"
    if dist <= stop_dist or dist < 1.0:
        # arrived at the thing we follow: keep moving (circle it) instead of standing still
        ms["nav_mode"] = "ORBIT_TARGET"
        point = move_circle_point(ms, my, point, max(stop_dist, 600.0))
        dx = point[0] - my[0]
        dz = point[2] - my[2]
        dist = math.hypot(dx, dz)
        if dist < 1.0:
            a = random.uniform(0.0, 2.0 * math.pi)
            dx, dz, dist = math.cos(a), math.sin(a), 1.0
        skip_dodge = True
    if not skip_dodge and ms["blocked_ticks"] >= BLOCK_TICKS:
        if now > ms["slide_until"]:
            ms["slide_sign"]  = -ms["slide_sign"]
            ms["slide_until"] = now + SLIDE_HOLD
            ms["dodge_tries"] = min(ms["dodge_tries"] + 1, 6)
        reach = MOVE_DODGE * ms["dodge_tries"]
        ux, uz = dx / dist, dz / dist
        px, pz = -uz * ms["slide_sign"], ux * ms["slide_sign"]
        return (int(my[0] + px * reach), new_y, int(my[2] + pz * reach)), dist, True
    ms["dodge_tries"] = 1
    step = (MOVE_STEP_FAST if dist > 10000.0 else MOVE_STEP)
    if dist <= step:
        step = dist
    nx = my[0] + dx / dist * step
    nz = my[2] + dz / dist * step
    return (int(nx), new_y, int(nz)), dist, True

def move_stuck_reset_window(ms, now):
    ms["stuck_win_start"] = now
    ms["win_cmd_ticks"] = 0
    ms["srv_path"] = 0.0
    ms["srv_samples"] = 0

def move_fresh_server_pos(ms, now, max_age=0.5):
    srv = ms.get("server_pos")
    if srv is not None and now - ms.get("server_pos_time", -1e9) <= max_age:
        return srv
    return None

def move_escape_probe(ms, now):
    """Escaping: every ESCAPE_PROBE_SEC look at what the server really did. Still blocked -> turn and try another heading."""
    moved   = ms.get("srv_path_total", 0.0) - ms.get("esc_path_mark", 0.0)
    samples = ms.get("srv_samples_total", 0) - ms.get("esc_samples_mark", 0)
    cmd     = MOVE_STEP * max(1, ms.get("esc_probe_ticks", 0))
    if samples >= 2 and moved < cmd * 0.3:
        i = ms.get("esc_sweep_i", 0) + 1
        ms["esc_sweep_i"] = i
        turn = math.radians(60.0 * i) * (1.0 if i % 2 else -1.0)      # +60, -120, +180, -240 ... sweeps all around
        ms["escape_heading"] = ms.get("escape_heading", 0.0) + turn
    srv = move_fresh_server_pos(ms, now)
    if srv is not None:
        ms["my_pos"] = srv                   # plan from where the server really has us, not from our dead-reckoning
    ms["esc_probe_end"]    = now + ESCAPE_PROBE_SEC
    ms["esc_probe_ticks"]  = 0
    ms["esc_path_mark"]    = ms.get("srv_path_total", 0.0)
    ms["esc_samples_mark"] = ms.get("srv_samples_total", 0)

def move_check_stuck(ms, now):
    """Stuck = we keep commanding movement but the position the SERVER echoes back barely changes."""
    if now < ms.get("escape_until", 0.0):
        ms["esc_probe_ticks"] = ms.get("esc_probe_ticks", 0) + 1
        if now >= ms.get("esc_probe_end", 0.0):
            move_escape_probe(ms, now)
        return
    t0 = ms.get("stuck_win_start")
    if t0 is None:
        move_stuck_reset_window(ms, now)
        return
    if now - t0 < STUCK_WINDOW:
        return
    cmd_ticks = ms.get("win_cmd_ticks", 0)
    path      = ms.get("srv_path", 0.0)
    samples   = ms.get("srv_samples", 0)
    move_stuck_reset_window(ms, now)
    if cmd_ticks < 5 or samples < STUCK_MIN_SAMPLES:
        return          # no reliable server feedback in this window -> cannot judge
    expected = MOVE_STEP * cmd_ticks
    if path >= expected * STUCK_MIN_RATIO:
        if path >= expected * 0.5 and ms.get("server_pos") is not None:
            ms["last_free_pos"] = ms["server_pos"]      # a place we really could walk through
        return
    # escalate while we keep getting stuck; forget after 10 s without a stuck event
    prev_tries = ms.get("stuck_tries", 0) if now - ms.get("last_stuck_at", -1e9) <= 10.0 else 0
    tries = min(prev_tries + 1, 8)
    ms["stuck_tries"] = tries
    ms["last_stuck_at"] = now
    ms["stuck_events"] = ms.get("stuck_events", 0) + 1
    srv = move_fresh_server_pos(ms, now, 2.0)
    if srv is not None:
        ms["my_pos"] = srv                        # start from where the server really has us
    my = ms.get("my_pos") or get_default_pos(ms)
    zc = ms.get("zone_center")
    if zc is not None:
        base = math.atan2(zc[-1] - my[2], zc[0] - my[0])
    else:
        base = math.radians(ms.get("yaw", 0.0))
    pts = [p for p in ms.get("stuck_pts", []) if now - p[0] <= 60.0] + [(now, my[0], my[2])]
    ms["stuck_pts"] = pts[-8:]
    if len(pts) >= 2:
        # tabu: pick the heading whose end point is farthest from the places we already got stuck at
        best = None
        for k in range(8):
            a = base + k * math.pi / 4.0
            ex, ez = my[0] + math.cos(a) * ESCAPE_REACH * 2.0, my[2] + math.sin(a) * ESCAPE_REACH * 2.0
            dmin = min(math.hypot(ex - p[1], ez - p[2]) for p in pts)
            score = dmin + 1500.0 * math.cos(a - base) + random.uniform(0.0, 800.0)
            if best is None or score > best[0]:
                best = (score, a)
        ang = best[1]
    else:
        ang = base + (math.pi / 2.0 if tries % 2 else -math.pi / 2.0)    # first time: slide sideways along the obstacle
    dur = min(ESCAPE_BASE_SEC + 0.5 * (tries - 1), ESCAPE_MAX_SEC)
    if tries >= 6:        # greedy "go round it" keeps failing (dead-end): break the symmetry with a long random walk
        ang = random.uniform(0.0, 2.0 * math.pi)
        dur = min(ESCAPE_MAX_SEC + 1.0 * (tries - 5), 8.0)
    zr = ms.get("zone_radius", 0.0)
    if zr > 0:
        dur = max(0.8, min(dur, 0.5 * zr / (MOVE_STEP * SEND_HZ)))
    ms["escape_heading"]   = ang
    ms["escape_until"]     = now + dur
    ms["esc_sweep_i"]      = 0
    ms["esc_probe_end"]    = now + ESCAPE_PROBE_SEC
    ms["esc_probe_ticks"]  = 0
    ms["esc_path_mark"]    = ms.get("srv_path_total", 0.0)
    ms["esc_samples_mark"] = ms.get("srv_samples_total", 0)
    ms["orbit_dir"]        = -ms.get("orbit_dir", 1.0)
    ms["blocked_ticks"]    = 0
    msg = ""
    # centre itself looks blocked (building / rock)? -> patrol a free spot right next to it for a while
    times = [t for t in ms.get("stuck_times", []) if now - t <= STUCK_LOCAL_WINDOW] + [now]
    ms["stuck_times"] = times
    if zc is not None and zr > 0 and len(times) >= STUCK_LOCAL_EVENTS:
        d = math.hypot(my[0] - zc[0], my[2] - zc[-1])
        near = d <= max(3.0 * move_zone_hold_radius(ms), min(30000.0, 0.5 * zr))
        free = ms.get("last_free_pos") or my
        if near and math.hypot(free[0] - zc[0], free[2] - zc[-1]) <= 0.6 * zr:
            ox, oz = free[0], free[2]
            if pts:      # push the patrol centre away from the places we bumped, so the circle clears the obstacle
                sx = sum(p[1] for p in pts) / len(pts); sz = sum(p[2] for p in pts) / len(pts)
                vx, vz = free[0] - sx, free[2] - sz
                vl = math.hypot(vx, vz)
                if vl > 1.0:
                    push = move_zone_hold_radius(ms) * 1.6
                    ox, oz = free[0] + vx / vl * push, free[2] + vz / vl * push
            ms["hold_override"] = (ox, oz)
            ms["hold_override_until"] = now + HOLD_OVERRIDE_SEC
            ms["stuck_times"] = []
            msg = (f" | centre looks blocked -> patrolling free spot ({int(ox)},{int(oz)}) "
                   f"for {HOLD_OVERRIDE_SEC:.0f}s")
    print(f"{move_tag(ms)} [STUCK] #{ms['stuck_events']} server moved us {move_m(path)} but we commanded "
          f"{move_m(expected)} in {STUCK_WINDOW:.1f}s -> ESCAPE heading={math.degrees(ang) % 360:.0f}deg "
          f"for {dur:.1f}s (try {tries}){msg}", flush=True)

def move_log_tick(ms, now, pos, moving, yaw):
    tag = move_tag(ms)
    nav = ms.get("nav_mode")
    if nav != ms.get("nav_prev"):
        print(f"{tag} [NAV] {ms.get('nav_prev')} -> {nav}", flush=True)
        ms["nav_prev"] = nav
    zs = move_zone_status(ms)
    if zs is not None:
        d, zr, where = zs
        if where != ms.get("zone_where_prev") and now - ms.get("zone_where_print_at", 0.0) >= ZONE_PRINT_GAP:
            print(f"{tag} [ZONE] we are now {where} | {move_m(d)} from centre | zone r={move_m(zr)} "
                  f"stage={ms.get('zone_stage')}", flush=True)
            ms["zone_where_prev"] = where
            ms["zone_where_print_at"] = now
    elif not ms.get("warned_no_zone") and (now - ms.get("start_time", now)) > 10.0 and ms.get("zone_center") is None:
        ms["warned_no_zone"] = True
        print(f"{tag} [ZONE] no CMD117 received yet - patrolling the spawn point until a zone arrives", flush=True)
    if ms["ticks"] == 1 or ms["ticks"] % 15 == 0:
        mates   = sum(1 for s in ms["players"] if move_is_teammate(ms, s))
        enemies = len(ms["players"]) - mates
        if zs is not None:
            d, zr, where = zs
            ztxt = (f"Zone: stage={ms.get('zone_stage')} c={ms['zone_center']} r={move_m(zr)} "
                    f"d={move_m(d)} [{where}]")
        else:
            ztxt = "Zone: none yet"
        age = now - ms.get("server_pos_time", -1e9)
        srv = f"LIVE({age:.1f}s)" if age < 2.0 else "NONE"
        print(f"{tag} [MOVE] Tick={ms['ticks']} | Pos={pos} | {ztxt} | Nav={nav} | "
              f"Speed={500 if moving else 0} | Srv={srv} | Stuck={ms.get('stuck_events', 0)} "
              f"Resync={ms.get('resyncs', 0)} | Enemies={enemies} Mates={mates} | Yaw={yaw:.0f}", flush=True)

def move_tick_core(ms, now):
    """One movement tick (everything except the socket send). Returns (new_pos, old_pos, yaw) or None."""
    if not ms.get("alive", True):
        return None
    if ms["my_pos"] is None and (now - ms.get("start_time", now)) < 3.0:
        return None
    move_check_stuck(ms, now)
    new_pos, _dist, moving = move_plan(ms, now)
    old_pos = ms["my_pos"] or new_pos
    dx = new_pos[0] - old_pos[0]
    dz = new_pos[2] - old_pos[2]
    if math.hypot(dx, dz) >= 1:
        ms["yaw"] = math.degrees(math.atan2(dx, dz)) % 360.0
        yaw = ms["yaw"]
    else:
        yaw = move_next_yaw(ms)
    ms["my_pos"] = new_pos
    if moving:
        ms["win_cmd_ticks"] = ms.get("win_cmd_ticks", 0) + 1
    ms["ticks"] = ms.get("ticks", 0) + 1
    move_log_tick(ms, now, new_pos, moving, yaw)
    return new_pos, old_pos, yaw

def move_server_time(ms, now):
    if ms["server_tick"] is None:
        if ms["joined_at"] is None:
            return 0
        return int((now - ms["joined_at"]) * 1000.0) & 0xFFFFFFFF
    elapsed = now - ms["tick_local"]
    ticks = ms["server_tick"] + elapsed * ms["tick_rate"]
    return int(ticks * 1000.0 / ms["tick_rate"]) & 0xFFFFFFFF

def move_next_yaw(ms):
    # FIXED: gentle heading update (was spinning 90-144 deg every tick — looked broken)
    near = move_is_near_enemy(ms, threshold=5000.0)
    spin_step = 12.0 if near else 8.0
    ms["yaw"] = (ms.get("yaw", 0.0) + spin_step) % 360.0
    return ms["yaw"]

async def move_send_position_async(ms, old_pos, new_pos, yaw, now, sock, addr, udp_key, order, loop):
    # FIXED: match working MEHEDI_udp movement packet
    dx = new_pos[0] - old_pos[0]
    dz = new_pos[2] - old_pos[2]
    d  = math.hypot(dx, dz)
    if d >= 1:
        ux, uz = dx / d, dz / d
        vel  = (int(ux * 500), 0, int(uz * 500))
        rot  = (int(ux * 100), 0, int(uz * 100))
        tdir = (int(ux * 100), int(uz * 100))
        aim  = (ux, 0.0, uz)
        pose = POSE_DASHING
        state = 0
    else:
        rad = math.radians(yaw)
        fx, fz = math.sin(rad), math.cos(rad)
        vel  = (0, 0, 0)
        rot  = (int(fx * 100), 0, int(fz * 100))
        tdir = (int(fx * 100), int(fz * 100))
        aim  = (fx, 0.0, fz)
        pose = POSE_STANDING
        state = 0
    body = build_player_state_2001(
        pid   = move_pid(ms),
        pos   = new_pos,
        rot   = rot,
        tdir  = tdir,
        vel   = vel,
        aim   = aim,
        st    = move_server_time(ms, now),
        state = state,
        pose  = pose,
        ping  = 90,
    )
    pkt = encode_udp(2001, 0, 0, 0, body, udp_key, order)
    try:
        await loop.sock_sendall(sock, pkt)
    except Exception as e:
        print(f"[UDP:{ms.get('account_id','?')}] move send error: {e}", flush=True)


def _f2v(f):
    return struct.unpack("<I", struct.pack("<f", float(f)))[0]


def build_player_state_2001(pid, pos, rot, tdir, vel, aim, st, state=0, pose=0, plat=0, ping=1000):
    o = bytearray()
    _put_varint(o, pid)
    _put_zig(o, pos[0]); _put_zig(o, pos[1]); _put_zig(o, pos[2])
    _put_zig(o, rot[0]); _put_zig(o, rot[1]); _put_zig(o, rot[2])
    _put_zig(o, tdir[0]); _put_zig(o, tdir[1])
    _put_zig(o, vel[0]); _put_zig(o, vel[1]); _put_zig(o, vel[2])
    o.append(state & 0xFF)
    o.append(pose & 0xFF)
    _put_varint(o, _f2v(aim[0])); _put_varint(o, _f2v(aim[1])); _put_varint(o, _f2v(aim[2]))
    _put_varint(o, plat)
    o.append(0); _put_varint(o, ping); o.append(0); _put_varint(o, 0); o.append(0)
    _put_varint(o, int(st) & 0xFFFFFFFF)
    return bytes(o)


def exit_game(key, iv):
    fields = {
        1: 3
    }

    return create_packet(encode_protobuf(fields), '0324', key, iv)


def invite_player_in_team(target_uid, key, iv):
    fields = {
        1: 2,
        2: {
            1: int(target_uid),
            2: "BD",
            4: 1
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def create_team_br_rank(region, game_version, key, iv):
    fields = {
        "1": 1,
        "2": {
            "2": "b'\\x01'",
            "3": 1,
            "4": 3,
            "5": "en",
            "8": [
                {
                    "1": "IDC1",
                    "2": 221,
                    "3": str(region)
                },
                {
                    "1": "IDC2",
                    "2": 231,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 272,
                    "3": str(region)
                }
            ],
            "9": 2,
            "10": "b\"\\x01\\t\\n\\x0b\\x12\\x19 ')\"",
            "11": 1,
            "13": 1,
            "14": {
                "1": "088B823F7EAE48D802010100000000010014000200110002CAD64C0713F8F907467625141100000138e848dc0e748c3f6aa04d81000000ff00000100cacfa16d",
                "2": 39,
                "3": "b'\\x7fX[P\\x11\\x00\\x06N\\x07QQ\\x0c\\x01\\x05\\x06Q\\x06PQ\\x0c\\t\\n\\x0c\\x04\\x01\\r\\x05\\x00\\x01\\x0b\\x00\\x05\\x02\\r\\x04T\\x01V\\x02S\\x11\\x04\\x01O|\\\\GAK\\x19\\x06\\x1e\\x04\\x19\\x10\\x08\\x03K\\x05T\\x7ft\\x01ZhBc~}gKGtd[yw\\x0fw\\x0f`y\\x03\\x7f\\x7f\\x08\\x13\\x02E{ZgSwU\\x7fO\\x7fg~vQTvwOY{Q\\\\[[VTaF\\x0b\\x11S_]M\\x1ed}\\x1fvFB\\x04LdkfG\\x05AESHYEd\\x12K\\x7fME\\x08o}}[Fk\\x1eA\\r\\x0f\\x12\\x07\\x01IZrM`bEVrL^oU_\\tzcA\\x19\\x07cyAjAwvn\\x08\\x11\\tJF\\x02`\\x1cRbe\\x1ah\\x08rAoZ@RC~^K\\x1ax\\x19ZH@x\\x0c\\x14\\x07NuwPqZKAS|Y\\x1d\\x08Dsb\\x03~N@OrXVQ\\x05`}\\x0e\\x1a\\x08K\\x02XdCTFIg{B}sUi\\x00CD|`oCzm~P|g\\x08\\x13\\x02\\x01M\\x7fOx{Ee\\x05U\\x0b\\x01Y\\x05}HWp_Adj`BQd`]\\x06\\x0f\\x16\\x03Oq\\x1a\\x06Qab\\x07vC\\x1b\\x01_\\x05_c\\x07PC\\x19Z\\x03t\\x12w\\x1cb\\x02\\x0c\\x15\\x06IVJ~P@\\x7fkp\\x07cl\\x05Ahhq\\x00aEU\\x1dFJ\\x04~tr\\x08\\x11\\x03\\x06NDw\\x05\\x12P^G|Vz@^egKCB\\x04\\x05Ix\\x01@Y|Np\\n\\x16\\x07MYDFY{__\\\\t@SC_\\x1edtQAT\\x7fcF\\x19\\x0bajD\\x04'",
                "4": "{_]\\",
                "6": 12,
                "7": "b'\\x11db\\x02vaR\\x17\\x1d'",
                "8": str(game_version),
                "9": 3,
                "10": 1,
                "11": "b'\\x03bbSQ6zr1M2nBAtV2KyoVlcl7h0wG5Vf4Veb7Rdr3M42aCJ90Mf9yOnfgp3Q4dkH2h+SWYceZIWBvTsewdYHLs4/BQTLjbak2/7+9XX1hsJJrxVh1ABET+TN6q12DU7mX2DJ9ZbLH8UUfF6w1zqg255EseDe1wzjDM6Vt4mPthYmBRaLD4i1yySLB1osdH2jj5cktEt9O0f6Qpn0GqtrwVi8hMBGyzSxYWO1HAVeSnCQY2SzQ11RIxfmJ0wHhrq05uKhgr/fqIQbWKuNTctx15nAI8wBc+CZnwRg1ZBbGOfBEJCGEt/5DVSJ8i/4TG+2hDbYGgx38ICraQWHGSGcTJKr8/nf27u5kDM50jNRknSbqHkU4NFYgHL8dkAApKucL7+lvGRsdYhnD37tcvevANGxnnmg19Ql35mP2RYU9xGlbJm2w03FlCL/6m3tE3JOi6x6R4FONskAh346zsNMiohR4Dy1hslClH5Dn6PyEwoLeiW6INNQAYxcV0EWA7tTq2Fj7SwA2XUbziijxbsZ6AcWW8tar00z5+hVHEaEljDXA9c3XHWTdKAAIBLJPxigT0tm6o5UvLa4Vi29V5vE3rg7WHnXfBq26lNnMnEVuklaxerxZyu/tmQWen7Qzp+h2YHKTdRMn++Yz3slGAM4OGnU56ELtMnJT6FdqP6PNQb2dIJ5HwylS00T45LTvCA19/QzEJFo='"
            },
            "19": 329,
            "21": "b'7OR\\x19U'",
            "24": [
                {
                    "1": 3,
                    "2": 394
                },
                {
                    "1": 4,
                    "2": 391
                },
                {
                    "1": 5,
                    "2": 192
                },
                {
                    "1": 29,
                    "2": 204
                },
                {
                    "1": 22,
                    "2": 120
                },
                {
                    "1": 14,
                    "2": 175
                },
                "b'\\x08\\x15'"
            ],
            "27": "a_6534489873065906362"
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def _rd_varint(b, p):
    v = 0
    sh = 0
    while p < len(b):
        c = b[p]; p += 1
        v |= (c & 0x7F) << sh
        if not (c & 0x80):
            return v, p
        sh += 7
        if sh > 70:
            break
    return v, p


def _wr_varint(o, v):
    v = int(v) & 0xFFFFFFFFFFFFFFFF
    while v >= 0x80:
        o.append((v & 0x7F) | 0x80); v >>= 7
    o.append(v)


def _wr_zig(o, v):
    _wr_varint(o, (int(v) << 1) ^ (int(v) >> 63))


def _wr_str(o, s):
    b = s.encode("utf-8") if isinstance(s, str) else bytes(s)
    _wr_zig(o, len(b)); o.extend(b)


def _wr_byte(o, v):
    o.append(int(v) & 0xFF)


def _put_varint(o, v):
    while v >= 0x80:
        o.append((v & 0x7F) | 0x80); v >>= 7
    o.append(v)


def _put_zig(o, v):
    v = int(v)
    _put_varint(o, ((v << 1) ^ (v >> 63)) & 0xFFFFFFFFFFFFFFFF)


def _put_string(o, s):
    raw = s.encode() if isinstance(s, str) else s
    _put_zig(o, len(raw)); o += raw


def _build_sync_time_ack(server_tick):
    o = bytearray()
    _put_varint(o, int(server_tick) & 0xFFFFFFFF)
    return bytes(o)


def build_ping_body(tick=None):
    if tick is None:
        tick = int(time.time() * 1000) & 0xFFFFFFFF
    o = bytearray()
    _put_zig(o, tick)
    _put_zig(o, 0)
    _put_zig(o, 0)
    _put_zig(o, 0)
    return bytes(o)


def _tea_enc_block(blk, k):
    y, z = struct.unpack("<2I", blk)
    s = 0
    for _ in range(16):
        s = (s + 0x9E3779B9) & 0xFFFFFFFF
        y = (y + ((((z << 4) & 0xFFFFFFFF) + k[0]) ^ (z + s) ^ ((z >> 5) + k[1]))) & 0xFFFFFFFF
        z = (z + ((((y << 4) & 0xFFFFFFFF) + k[2]) ^ (y + s) ^ ((y >> 5) + k[3]))) & 0xFFFFFFFF
    return struct.pack("<2I", y, z)


def _tea_dec_block(blk, k):
    y, z = struct.unpack("<2I", blk)
    s = (0x9E3779B9 << 4) & 0xFFFFFFFF
    for _ in range(16):
        z = (z - ((((y << 4) & 0xFFFFFFFF) + k[2]) ^ (y + s) ^ ((y >> 5) + k[3]))) & 0xFFFFFFFF
        y = (y - ((((z << 4) & 0xFFFFFFFF) + k[0]) ^ (z + s) ^ ((z >> 5) + k[1]))) & 0xFFFFFFFF
        s = (s - 0x9E3779B9) & 0xFFFFFFFF
    return struct.pack("<2I", y, z)


def tea_encrypt(data, key):
    SALT_LEN = 2
    ZERO_LEN = 7
    k = list(struct.unpack("<4I", key[:16]))
    n = 1 + SALT_LEN + len(data) + ZERO_LEN
    r = n % 8
    n += (8 - r if r else 0)
    pad = n - (1 + SALT_LEN + len(data) + ZERO_LEN)
    plain = bytearray(n)
    plain[0] = pad
    plain[1 + pad + SALT_LEN : 1 + pad + SALT_LEN + len(data)] = data
    out = bytearray(n)
    iv_p = iv_c = bytes(8)
    for off in range(0, n, 8):
        blk = bytes(a ^ b for a, b in zip(plain[off:off+8], iv_c))
        c = bytes(a ^ b for a, b in zip(_tea_enc_block(blk, k), iv_p))
        out[off:off+8] = c
        iv_p, iv_c = blk, c
    return bytes(out)


def tea_decrypt(buf, key):
    SALT_LEN = 2
    ZERO_LEN = 7
    if len(buf) < 16 or len(buf) % 8:
        return None
    k = list(struct.unpack("<4I", key[:16]))
    pad = _tea_dec_block(buf[0:8], k)[0] & 7
    out_len = len(buf) - pad - 1 - SALT_LEN - ZERO_LEN
    if out_len < 0:
        return None
    plain = bytearray(len(buf))
    iv_p = iv_c = bytes(8)
    for off in range(0, len(buf), 8):
        c = buf[off:off+8]
        t = bytes(a ^ b for a, b in zip(c, iv_p))
        blk = _tea_dec_block(t, k)
        plain[off:off+8] = bytes(a ^ b for a, b in zip(blk, iv_c))
        iv_p, iv_c = blk, c
    at = 1 + pad + SALT_LEN
    if bytes(plain[at + out_len:]) != bytes(ZERO_LEN):
        return None
    return bytes(plain[at:at + out_len])


def _crc7_table():
    t = []
    for b in range(256):
        c = 0
        for i in range(8):
            top = ((c >> 6) & 1) ^ ((b >> (7 - i)) & 1)
            c = (c << 1) & 0x7F
            if top:
                c ^= 0x09
        t.append(c)
    return t


CRC7 = _crc7_table()


def crc7_byte(crc, b):
    return CRC7[((crc << 1) ^ b) & 0xFF]


def crc7_u16(crc, v):
    return crc7_byte(crc7_byte(crc, v & 0xFF), (v >> 8) & 0xFF)


def crc7_buf(crc, data):
    for b in data:
        crc = CRC7[((crc << 1) ^ b) & 0xFF]
    return crc


def parse_mask(mask):
    if len(mask) != 5:
        return [0, 1, 2, 3, 4]
    o = [int(c) for c in mask]
    return o if sorted(o) == [0, 1, 2, 3, 4] else [0, 1, 2, 3, 4]


def is_reliable(cmd, so):
    if cmd == 2 or not 1 <= so <= 5:
        return False
    return bool((0x13 >> (so - 1)) & 1)


def gen_msg_key(cmd, so):
    if is_reliable(cmd, so):
        return random.randrange(90, 100)
    return random.randrange(100, 110)


def encode_udp(cmd, so, oid, flags, body, key, order):
    reliable = is_reliable(cmd, so)
    payload = tea_encrypt(body, key) if flags & 1 else body
    k = key[0]
    kk = k | (k << 8)
    m = {
        0: so ^ k,
        1: cmd ^ kk,
        2: oid ^ kk,
        3: flags ^ k,
        4: len(payload) ^ kk,
    }
    out = bytearray([gen_msg_key(cmd, so), 0])
    crc = 0
    for fid in order:
        if fid == 2 and not reliable:
            continue
        v = m[fid]
        if fid in (0, 3):
            crc = crc7_byte(crc, v)
            out.append(v)
        else:
            crc = crc7_u16(crc, v)
            out += struct.pack("<H", v)
    out += payload
    out[1] = crc7_buf(crc, payload)
    return bytes(out)


def decode_udp(pkt, key, order):
    if len(pkt) < 8:
        return None
    k  = key[0]
    kk = k | (k << 8)
    mk, crc = pkt[0], pkt[1]
    if not (90 <= mk <= 110):
        return None
    if crc7_buf(0, pkt[2:]) != crc:
        return None
    reliable = mk < 100
    hdr = 10 if reliable else 8
    if len(pkt) < hdr:
        return None
    off = 2
    f   = {2: 0}
    for fid in order:
        if fid == 2 and not reliable:
            continue
        if fid in (0, 3):
            f[fid] = pkt[off] ^ k
            off += 1
        else:
            f[fid] = struct.unpack_from("<H", pkt, off)[0] ^ kk
            off += 2
    payload = pkt[hdr:]
    body = tea_decrypt(payload, key) if f.get(3, 0) & 1 else payload
    return {
        "MsgKey":     mk,
        "Cmd":        f.get(1, 0),
        "OrderID":    f.get(2, 0),
        "Flags":      f.get(3, 0),
        "SendOption": f.get(0, 0),
        "reliable":   reliable,
        "body":       body,
    }


def build_udp_hello(account_id, prefix, key, order):
    raw = f"{int(account_id)}_{prefix}".encode()
    body = struct.pack("<i", len(raw)) + raw + bytes(9)
    return encode_udp(1, 1, 0, 1, body, key, order)


def split_jwt_token(jwt):
    raw = int(len(jwt) * 0.85)
    p1  = raw - (raw % 40)
    while 40 + 100 + p1 > 1300 and p1 > 40:
        p1 -= 40
    return jwt[:p1], jwt[p1:]


def build_join_prepare_body(tok1):
    o = bytearray()
    _put_string(o, tok1)
    return bytes(o)


def build_448_body(
    account_id, match_id, game_mode, map_id,
    country, client_version, client_version_code, client_url,
    session_tag, client_ip, client_fingerprint, token_part2,
    match_mode=2
):
    o = bytearray()
    _wr_varint(o, account_id)
    _wr_varint(o, match_id)
    _wr_byte(o, 1)
    _wr_byte(o, game_mode)
    _wr_varint(o, match_id)
    _wr_byte(o, map_id)
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 1)
    _wr_byte(o, 1)
    _wr_byte(o, 3)
    _wr_byte(o, 1)
    _wr_byte(o, 1)
    _wr_str(o, country)
    _wr_varint(o, 0)
    _wr_byte(o, 1)
    _wr_byte(o, 3)
    _wr_byte(o, 0)
    _wr_byte(o, 1)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 4)
    _wr_str(o, client_version)
    _wr_str(o, client_version_code)
    _wr_str(o, client_url)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_str(o, "")
    _wr_byte(o, 1)
    _wr_str(o, "")
    _wr_str(o, "")
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_str(o, "")
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 1)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_varint(o, 0)
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 1)
    _wr_str(o, "")
    _wr_varint(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 0)
    _wr_byte(o, 3)
    _wr_byte(o, match_mode)
    _wr_byte(o, 0)
    _wr_varint(o, session_tag)
    _wr_byte(o, 2)
    _wr_byte(o, 0)
    _wr_str(o, client_ip)
    _wr_str(o, client_fingerprint)
    _wr_str(o, token_part2)
    return bytes(o)


async def process_game_udp(json_data, account_id, region, game_version, stronghold_raw):
    if not isinstance(json_data, dict):
        return

    f5 = json_data.get(5)
    if not isinstance(f5, dict):
        return

    if not f5.get(2) or not f5.get(4):
        print(f"{Fore.RED}[UDP:{account_id}] missing server_addr/jwt{Style.RESET_ALL}")
        return

    sock = None
    try:
        ip, port     = f5.get(2).split(":")
        port         = int(port)
        udp_key      = bytes.fromhex(f5.get(3))
        order        = parse_mask(str(f5.get(42)) if f5.get(42) else "01234")
        jwt_str      = f5.get(4)
        part1, part2 = split_jwt_token(jwt_str)
        prefix       = "3186"

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
        sock.connect((ip, port))

        loop = asyncio.get_running_loop()

        # Movement CMDs always (throttled); other CMDs max 2 times — no hex spam
        _MOVE_CMDS = {1, 2, 3, 101, 103, 107, 117, 139, 256, 393, 407, 447, 448, 1901, 2000, 2001, 2012, 2038}
        _cmd_seen = {}

        def _log_send(pkt, label):
            # skip per-tick position spam; handshake still shown
            if "2001" in label:
                return
            print(f"{Fore.GREEN}[UDP:{account_id}] → SEND  {label}  {len(pkt)}B{Style.RESET_ALL}")

        def _log_recv(data, dec):
            if not dec:
                c = _cmd_seen.get("_undec", 0)
                if c < 2:
                    print(f"{Fore.MAGENTA}[UDP:{account_id}] ← RECV undecoded {len(data)}B{Style.RESET_ALL}")
                    _cmd_seen["_undec"] = c + 1
                return
            cmd = dec.get("Cmd") or dec.get("Command")
            name = MESSAGE_ID_TO_NAME.get(cmd, f"CMD_{cmd}")
            if cmd in _MOVE_CMDS:
                # per-packet prints block the single event loop (stdout pipe + squad log regex);
                # with several parallel matches that starves every match's movement tick.
                c = _cmd_seen.get(("m", cmd), 0)
                _cmd_seen[("m", cmd)] = c + 1
                if c >= 3 and c % 300 != 0:
                    return
                print(f"{Fore.CYAN}[UDP:{account_id}] ← RECV Cmd={cmd} ({name}) {len(data)}B oid={dec.get('OrderID')}{Style.RESET_ALL}")
            else:
                c = _cmd_seen.get(cmd, 0)
                if c < 2:
                    print(f"{Fore.YELLOW}[UDP:{account_id}] ← RECV Cmd={cmd} ({name}) {len(data)}B [backend #{c+1}]{Style.RESET_ALL}")
                    _cmd_seen[cmd] = c + 1

        hello = build_udp_hello(json_data.get(1), prefix, udp_key, order)
        await loop.sock_sendall(sock, hello)
        _log_send(hello, "Cmd=1 (HELLO)")

        got_server_hello = False
        got_server_ack   = False
        deadline_hello   = loop.time() + 15.0
        last_send_hello  = loop.time()
        acked_hello_oids = set()

        while loop.time() < deadline_hello and not (got_server_hello and got_server_ack):
            try:
                data = await asyncio.wait_for(loop.sock_recv(sock, 65535), timeout=0.5)
            except asyncio.TimeoutError:
                if loop.time() - last_send_hello >= 1.0:
                    await loop.sock_sendall(sock, hello)
                    _log_send(hello, "Cmd=1 (HELLO) retry")
                    last_send_hello = loop.time()
                continue

            dec = decode_udp(data, udp_key, order)
            _log_recv(data, dec)
            if dec is None:
                continue

            if dec["Cmd"] == 1 and not got_server_hello:
                got_server_hello = True
                if dec["OrderID"] not in acked_hello_oids:
                    acked_hello_oids.add(dec["OrderID"])
                    ack_pkt = encode_udp(2, 0, 0, 0, bytes([1, 0]), udp_key, order)
                    await loop.sock_sendall(sock, ack_pkt)
                    _log_send(ack_pkt, "Cmd=2 (ACK for server HELLO)")

            if dec["Cmd"] == 2 and not got_server_ack and not got_server_hello:
                got_server_ack = True
                print(f"{Fore.GREEN}[UDP:{account_id}] our HELLO acked by server{Style.RESET_ALL}")

            if got_server_hello and not got_server_ack:
                got_server_ack = True
                print(f"{Fore.GREEN}[UDP:{account_id}] our HELLO acked by server{Style.RESET_ALL}")

        if not (got_server_hello and got_server_ack):
            print(f"{Fore.RED}[UDP:{account_id}] HELLO handshake incomplete — abort{Style.RESET_ALL}")
            return

        print(f"{Fore.GREEN}[UDP:{account_id}] HELLO handshake complete{Style.RESET_ALL}")

        pkt_447 = encode_udp(447, 2, 0, 1, build_join_prepare_body(part1), udp_key, order)
        await loop.sock_sendall(sock, pkt_447)
        _log_send(pkt_447, f"Cmd=447 (JOIN_PREPARE)  {len(part1)}B")

        got_ack_447  = False
        deadline_447 = loop.time() + 10.0
        last_447     = loop.time()
        acked_oids   = set()

        while loop.time() < deadline_447 and not got_ack_447:
            try:
                data = await asyncio.wait_for(loop.sock_recv(sock, 65535), timeout=0.3)
            except asyncio.TimeoutError:
                if loop.time() - last_447 >= 1.0:
                    await loop.sock_sendall(sock, pkt_447)
                    _log_send(pkt_447, "Cmd=447 (JOIN_PREPARE) resend")
                    last_447 = loop.time()
                continue

            dec = decode_udp(data, udp_key, order)
            _log_recv(data, dec)
            if dec is None:
                continue

            if dec["Cmd"] == 2:
                got_ack_447 = True
                print(f"{Fore.GREEN}[UDP:{account_id}] 447 ACK received{Style.RESET_ALL}")
                break

            if dec["reliable"] and dec["OrderID"] not in acked_oids:
                acked_oids.add(dec["OrderID"])
                req = (dec["OrderID"] + 1) & 0xFFFF
                ack_pkt = encode_udp(2, 0, 0, 0, struct.pack("<H", req), udp_key, order)
                await loop.sock_sendall(sock, ack_pkt)
                _log_send(ack_pkt, f"Cmd=2 (ACK)  req={req}")

        if not got_ack_447:
            print(f"{Fore.RED}[UDP:{account_id}] 447 no ACK — abort{Style.RESET_ALL}")
            return

        if isinstance(stronghold_raw, (bytes, bytearray)):
            stronghold_str = stronghold_raw.decode("utf-8", errors="ignore")
        else:
            stronghold_str = str(stronghold_raw) if stronghold_raw else "csoversea.stronghold.freefiremobile.com;0.0.0.0;34.126.76.45;34.87.177.14;34.87.170.230;35.185.183.57"

        fingerprint = "d21389b1e7a092f0d6516dbc3733e7e74467eacf82869f1d7ca440f94d594201"

        body_448 = build_448_body(
            account_id          = int(json_data.get(1)),
            match_id            = int(f5.get(1)),
            game_mode           = int(f5.get(7)),
            map_id              = int(f5.get(6)),
            country             = str(region),
            client_version      = str(game_version),
            client_version_code = "2019121229",
            client_url          = stronghold_str,
            session_tag         = int(time.time() * 1_000_000) & 0xFFFFFFFFFFFFFFFF,
            client_ip           = str(ip),
            client_fingerprint  = fingerprint,
            token_part2         = part2,
        )
        pkt_448 = encode_udp(448, 2, 1, 1, body_448, udp_key, order)
        await loop.sock_sendall(sock, pkt_448)
        _log_send(pkt_448, f"Cmd=448 (JOIN_POST)  {len(body_448)}B")

        acc_id = json_data.get(1) or account_id or 0
        gmode  = int(f5.get(7) or 8)
        ms = move_new_state(acc_id, mode_name="BR_RANK", game_mode=gmode)
        ms["account_id"] = account_id
        ms["start_time"] = loop.time()

        def _send(cmd, so, oid, flags, body):
            try:
                pkt = encode_udp(cmd, so, oid, flags, body, udp_key, order)
                try:
                    sock.send(pkt)
                except BlockingIOError:
                    pass
                except Exception:
                    pass
                return pkt
            except Exception:
                return None

        async def _send_move(new_pos, old_pos, yaw):
            # === FIXED to match working MEHEDI_udp pkt_position ===
            # flags=0 (plain), pose=2 DASHING when moving, rot from direction
            dx  = new_pos[0] - old_pos[0]
            dz  = new_pos[2] - old_pos[2]
            d   = math.hypot(dx, dz)
            if d >= 1:
                ux, uz = dx / d, dz / d
                vel    = (int(ux * 500), 0, int(uz * 500))
                rot    = (int(ux * 100), 0, int(uz * 100))
                tdir   = (int(ux * 100), int(uz * 100))
                aim    = (ux, 0.0, uz)
                pose   = POSE_DASHING
                state  = 0
            else:
                rad = math.radians(yaw)
                fx, fz = math.sin(rad), math.cos(rad)
                vel    = (0, 0, 0)
                rot    = (int(fx * 100), 0, int(fz * 100))
                tdir   = (int(fx * 100), int(fz * 100))
                aim    = (fx, 0.0, fz)
                pose   = POSE_STANDING
                state  = 0
            body = build_player_state_2001(
                pid   = move_pid(ms),
                pos   = new_pos,
                rot   = rot,
                tdir  = tdir,
                vel   = vel,
                aim   = aim,
                st    = move_server_time(ms, loop.time()),
                state = state,
                pose  = pose,
                ping  = 90,   # was 1000 — realistic ping
            )
            # flags=0 REQUIRED — encrypted body breaks C2S movement on current server
            pkt = encode_udp(2001, 0, 0, 0, body, udp_key, order)
            try:
                await loop.sock_sendall(sock, pkt)
            except Exception as e:
                print(f"[UDP:{account_id}] move send error: {e}", flush=True)

        async def _move_tick_async(now):
            try:
                res = move_tick_core(ms, now)
                if res is None:
                    return
                new_pos, old_pos, yaw = res
                await _send_move(new_pos, old_pos, yaw)
            except Exception as e:
                ms["errors"] = ms.get("errors", 0) + 1
                if ms["errors"] <= 10:
                    print(f"[UDP:{account_id}] move tick error: {e}", flush=True)

        main_acked_oids = set()
        game_over       = asyncio.Event()
        t_start         = loop.time()

        async def _recv_loop():
            last_recv = loop.time()
            NO_DATA_TIMEOUT = 30.0

            while not game_over.is_set():
                try:
                    data = await asyncio.wait_for(loop.sock_recv(sock, 65535), timeout=1.0)
                except asyncio.TimeoutError:
                    if loop.time() - last_recv > NO_DATA_TIMEOUT:
                        print(f"{Fore.YELLOW}[UDP:{account_id}] No data for {NO_DATA_TIMEOUT}s — closing connection{Style.RESET_ALL}")
                        game_over.set()
                        break
                    continue
                except Exception as e:
                    print(f"{Fore.RED}[UDP:{account_id}] recv error: {e}{Style.RESET_ALL}")
                    game_over.set()
                    break

                last_recv = loop.time()

                dec = decode_udp(data, udp_key, order)
                _log_recv(data, dec)
                if dec is None:
                    continue

                cmd  = dec["Cmd"]
                oid  = dec["OrderID"]
                body = dec["body"]

                if dec["reliable"] and oid not in main_acked_oids:
                    main_acked_oids.add(oid)
                    req = (oid + 1) & 0xFFFF
                    ack_pkt = encode_udp(2, 0, 0, 0, struct.pack("<H", req), udp_key, order)
                    try:
                        await loop.sock_sendall(sock, ack_pkt)
                        _log_send(ack_pkt, f"Cmd=2 (ACK)  req={req}")
                    except Exception:
                        pass

                if cmd in (103, 407):
                    print(f"{Fore.RED}[UDP:{account_id}] MATCH END (cmd={cmd}) — UDP stop, TCP stays ON{Style.RESET_ALL}")
                    game_over.set()
                    break

                if body is not None:
                    move_dispatch(ms, cmd, body, loop.time(), _send)

            print(f"{Fore.YELLOW}[UDP:{account_id}] recv_loop exited{Style.RESET_ALL}")

        async def _move_loop():
            next_ping = loop.time() + 4.0
            next_move = loop.time() + MOVE_INTERVAL

            while not game_over.is_set():
                now = loop.time()

                if now >= next_ping:
                    try:
                        ping_pkt = encode_udp(3, 0, 0, 0, build_ping_body(), udp_key, order)
                        await loop.sock_sendall(sock, ping_pkt)
                    except Exception:
                        pass
                    next_ping = now + 4.0

                if now >= next_move:
                    next_move += MOVE_INTERVAL
                    if next_move < now:
                        next_move = now + MOVE_INTERVAL
                    await _move_tick_async(now)

                if ms["my_id"] is None and not ms.get("warned_join", False) and (now - t_start) > 8.0:
                    ms["warned_join"] = True
                    print(f"[UDP:{account_id}] [MOVE] Fallback ID 0x{move_pid(ms):08X} active", flush=True)

                sleep_sec = min(next_move, next_ping) - loop.time()
                if sleep_sec > 0:
                    try:
                        await asyncio.wait_for(game_over.wait(), timeout=sleep_sec)
                        break
                    except asyncio.TimeoutError:
                        pass

            print(f"{Fore.YELLOW}[UDP:{account_id}] move_loop exited{Style.RESET_ALL}")

        recv_task = asyncio.create_task(_recv_loop())
        move_task = asyncio.create_task(_move_loop())

        try:
            await asyncio.gather(recv_task, move_task)
        except Exception as e:
            print(f"{Fore.RED}[UDP:{account_id}] gather error: {e}{Style.RESET_ALL}")
        finally:
            recv_task.cancel()
            move_task.cancel()
            for t in (recv_task, move_task):
                try:
                    await t
                except (asyncio.CancelledError, Exception):
                    pass

    except Exception as e:
        print(f"{Fore.RED}[UDP:{account_id}] error: {e}{Style.RESET_ALL}")
        import traceback; traceback.print_exc()
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass


def start_solo_lw(account_id, region, game_version, key, iv):
    fields = {
        "1": 1,
        "2": {
            "1": "b'\\x0b'",
            "2": 43,
            "7": [
                {
                    "1": "IDC1",
                    "2": 9,
                    "3": str(region)
                },
                {
                    "1": "IDC2",
                    "2": 29,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 60,
                    "3": str(region)
                }
            ],
            "8": 1,
            "9": "b\"\\x01\\t\\n\\x0b\\x12\\x19 ')\"",
            "11": 1,
            "12": {
                "1": "088B823F7EA964D7020101000000000D0014000100060002F8E7584E0F000000467625141100000138e848dc0e748c3f6aa04d81000000ff00000100cacfa16d",
                "2": 51,
                "3": "b'\\x7fXTP\\x10\\x05\\x02E\\x06QQ\\x0c\\x01\\n\\x06P\\x03TZ\\r\\t\\n\\x0c\\x04\\x0e\\r\\x04\\x05\\x05\\x00\\x01\\x05\\x02\\r\\x04[\\x01W\\x07W\\x1a\\x05\\x01O|\\\\HAJ\\x1c\\x02\\x15\\x05\\x19\\x10\\x08\\x03D\\x05Uzp\\n[hBc~rgJBpoZyw\\x0fw\\x00`x\\x06{t\\t\\x13\\x02E{UgRrQtN\\x7fg~v^TwrKRzQ\\\\[[YT`C\\x0f\\x1aR_]M\\x1ek}\\x1esBI\\x05LdkfH\\x05@@WCXEd\\x12KpMD\\rkv|[Fk\\x1eN\\r\\x0e\\x17\\x03\\nHZrM`mEWwHUnU_\\tzlA\\x18\\x02gr@jAwva\\x08\\x10\\x0cNM\\x03`\\x1cRbj\\x1ai\\rvJnZ@RCq^J\\x1f|\\x12[H@x\\x0c\\x1b\\x07Ops[pZKASsY\\x1c\\r@xc\\x03~N@@rYSU\\x0ea}\\x0e\\x1a\\x08D\\x02YaG_GIg{BrsTl\\x04HE|`oCum\\x7fUxl\\t\\x13\\x02\\x01MpOy~An\\x04U\\x0b\\x01Y\\n}IRtT@dj`B^daX\\x02\\x04\\x17\\x03Oq\\x1a\\tQ`g\\x03}B\\x1b\\x01_\\x05Pc\\x06UG\\x12[\\x03t\\x12w\\x13b\\x03\\t\\x11\\rHVJ~PO\\x7fju\\x03hm\\x05Ahh~\\x00`@Q\\x16GJ\\x04~t}\\x08\\x10\\x06\\x02EEw\\x05\\x12PQG}S~K_egKCM\\x04\\x04L|\\nAY|Np\\x05\\x16\\x06H]OGY{__StAVGT\\x1fdtQA[\\x7fbC\\x1d\\x00`jD\\x04'",
                "4": "z_]\\",
                "6": 12,
                "7": "b'\\x17vt\\rc\\x03\\x17\\x1d'",
                "8": str(game_version),
                "9": 3,
                "10": 1,
                "11": "b'\\x03bbSQ6yem94DMAtV2KyoVlStlRFBuPFciWfcJrVxuReL/4t1d+j3nMvO1f1VJYcd2d/mRvOrMSGQmFqxsq2yhqa4/Q2A1rddZdduFywnoPzNTGMS/+mXfyATpRcY9tsLhfNN+iZsNRogspIj4T/3xGeEsFzdkYEOyn2vPmPEHBy/6iyzT6N6seVxYBA1xwkawdeNZx6SAN23Qh5wu3gkHUXIM+1P8w+WVIUJzUcq6cc9HnXuIh9ewBIA/6W5cMLzIoYWVzdemQX0gZNFeNvlRxMLozmNxCptLVO2SXNCs0fdnSH/9TtRJJVCEFESWqJJ9zQdcrRDKYW5hzXiU28b0k1v27CTg4230qCIQeM/FV7YLBAOFvmQmA3Arp+R9AMrzEqwnMf1Khhq+TJS9x74/LyW/ajgHcbwruc17mO2ziZ1qUfcMpnFYHFsElR/wJiEvA2by5n4Gefjr4uqPSbrDiic2h9HrBu/YqFv8+put3KtEV3FEia5hpmArklxl+BDS7WH+cHZb36dpJ8ZqEIpV+T4cLaGZyd1c5rTQRfWx4eUxovmNSHx7wYDxceFZ5Du6aiJYi0NCHpuxyoYSRe7UKrMpMoiU/7KUJQKVLE9e5afA6KCTkjYbCg/1YsAOyg8PqWDJq2+FZoPVoEZPHD0fFECclt214KZ3VMsQ7NuB9ZaKfbonEqU3IgBAo5zdAS4f7FCjhNhrt3s='"
            },
            "20": [
                {
                    "1": 3,
                    "2": 394
                },
                {
                    "1": 4,
                    "2": 391
                },
                {
                    "1": 5,
                    "2": 192
                },
                {
                    "1": 29,
                    "2": 204
                },
                {
                    "1": 22,
                    "2": 120
                },
                {
                    "1": 14,
                    "2": 175
                },
                "b'\\x08\\x15'"
            ],
            "21": "a_6534489873065906362"
        }
    }

    return create_packet(encode_protobuf(fields), '0324', key, iv)


def exit_team(account_id, key, iv):
    fields = {
        1: 7,
        2: {
            1: int(account_id)
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def create_br_evolution_team(region, game_version, key, iv):
    fields = {
        "1": 1,
        "2": {
            "2": "b'\\x01'",
            "3": 85,
            "4": 3,
            "5": "en",
            "8": [
                {
                    "1": "IDC2",
                    "2": 18446744073709551615,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 18446744073709551615,
                    "3": str(region)
                },
                {
                    "1": "IDC1",
                    "2": 18446744073709551615,
                    "3": str(region)
                }
            ],
            "9": 1,
            "10": "b'\\x01\\x07\\t\\n\\x0b\\x12\\x19\\x1a \"\\')'",
            "11": 1,
            "13": 1,
            "14": {
                "1": "088B823F75E72D5402010100000000010013000200100002E0D167540F000000467625141100000138e848dc0e748c3f6aa04d81000000ff00000100cacfa16d",
                "2": 43,
                "3": "b'\\x7fX[V\\x17\\t\\x07E\\x05TS\\x0c\\x01\\x05\\x00W\\x0fQZ\\x0e\\x0c\\x08\\x0c\\x04\\x01\\x0b\\x03\\t\\x00\\x00\\x02\\x00\\x00\\r\\x04T\\x07P\\x0bR\\x1a\\x06\\x04M|\\\\GGM\\x10\\x07\\x15\\x06\\x1c\\x12\\x08\\x03K\\x03Rvu\\nXm@c~}aMNuoY|u\\x0fw\\x0ff\\x7f\\n~t\\n\\x16\\x00E{ZaU~TtMze~vQRp~NRyT^[[VRgO\\n\\x1aQZ_M\\x1ed{\\x19\\x7fGI\\x06IfkfG\\x03GLRC[@f\\x12K\\x7fKC\\x01nv\\x7f^Dk\\x1eA\\x0b\\t\\x1b\\x06\\nK_pM`bCP{MUmP]\\tzcG\\x1f\\x0ebrCoCwvn\\x0e\\x17\\x00KM\\x00e\\x1eRbe\\x1cn\\x01sJm_BRC~XM\\x13y\\x12XMBx\\x0c\\x14\\x01H|v[s_IAS|_\\x1b\\x01Ex`\\x06|N@Ot^_P\\x0ebx\\x0c\\x1a\\x08K\\x04^mB_DLe{B}uS`\\x01HFyboCzkxY}l\\n\\x16\\x00\\x01M\\x7fI~rDn\\x07P\\t\\x01Y\\x05{N^qTCah`BQbfT\\x07\\x04\\x14\\x06Mq\\x1a\\x06Wgk\\x06}A\\x1e\\x03_\\x05_e\\x01YB\\x12X\\x06v\\x12w\\x1cd\\x04\\x05\\x14\\rKSH~P@ymy\\x06hn\\x00Chhq\\x06gLT\\x16DO\\x06~tr\\x0e\\x17\\n\\x07EFr\\x07\\x12P^Az_{K\\\\`eKCB\\x02\\x03@y\\nB\\\\~Np\\n\\x10\\x01DXOD\\\\y__\\\\rFZBT\\x1cavQATyeO\\x18\\x00coF\\x04'",
                "4": "yZ_\\",
                "6": 12,
                "7": "b'\\x17\\x00\\x0c}Xe`\\x15\\x1d'",
                "8": str(game_version),
                "9": 3,
                "10": 1,
                "11": "b'\\x03bbSQ69FffPcRAdV2KyoVlQ9A7D7vFHmHKb+QNR0P/OO+dIWBLA2zgQ/uYw1wb+KaMHwTzDL3iPt6H4TxAcHoCElgUNTMsp3rZtE9gezzw1PNViHXclpnXQlCPDZ3GFSpeIRpgS8mvmxG43RdPmibe0G2rrBloBr5YcPCr0GS0+3ULe0NW+EuhsEQagECjD7xiI7aCEGPto2/PkH3GuN45xRK9MZqvKFc24TucPL29R3m3RxCKAlJbBrRvo5uB760+9WQluDjY+m9ceHe/BSnT/su4VL7WXu1ULm42mKklTnn7qW/Gn7s3thxaRXgIxBU8ISjyW/spYFw6qhmAT2hfyC/2VMW4gjy6bL9xlXfjPwU7dHg8eK8Cof7hvFX5mG69FTyuzR0EpNcryjFeVioRFC7eZVrcNfMCIlIfVZTAUGHgGzeqHQ5ERSbd2Ju/iC6Xg25txeleLLgEeaFerrfX4dGsocndVish4TV+CjLzJEbFnU27CdcsxEYpaXhe063SP//LbUb/ensKPwkMbhVW7oaBWi7df0zgDk69xNsB2NsRmLDHzS9duo1RAdwUugs4VB0YrNOJRnMzdxonQWprBwWgun/eKC8OaiPBXzhRDbooFxHWzwAKloePHUIrwd89xizOks='"
            },
            "19": 329,
            "21": "b'7OR\\x19'",
            "24": [
                {
                    "1": 3,
                    "2": 394
                },
                {
                    "1": 4,
                    "2": 391
                },
                {
                    "1": 5,
                    "2": 192
                },
                {
                    "1": 29,
                    "2": 204
                },
                {
                    "1": 22,
                    "2": 120
                },
                {
                    "1": 14,
                    "2": 175
                },
                "b'\\x08\\x15'"
            ],
            "27": "a_6534489873065906362",
            "30": "https://dl-sg-production.freefiremobile.com/D5A73B5E05EC88BB7181_7104104913_107_1767710870_0"
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def start_br_evolution(account_id, region, key, iv):
    fields = {
        1: 9,
        2: {
            1: int(account_id),
            7: [
                {
                    "1": "IDC2",
                    "2": 18446744073709551615,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 18446744073709551615,
                    "3": str(region)
                },
                {
                    "1": "IDC1",
                    "2": 18446744073709551615,
                    "3": str(region)
                }
            ]
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def create_team_cs_rank(region, game_version, key, iv):
    fields = {
        "1": 1,
        "2": {
            "2": "b'\\x01'",
            "3": 15,
            "4": 3,
            "5": "en",
            "8": [
                {
                    "1": "IDC1",
                    "2": 48,
                    "3": str(region)
                },
                {
                    "1": "IDC2",
                    "2": 76,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 99,
                    "3": str(region)
                }
            ],
            "9": 6,
            "10": "b\"\\x01\\x07\\t\\n\\x0b\\x12\\x19\\x1a ')\"",
            "11": 1,
            "13": 1,
            "14": {
                "1": "08F9A33B6E779711020427022222000000800003007D002FA91B08810D9B1C44467625140001040c38e848dc0e748c3f6aa04d81000000ff0b0e0702cacfa16d",
                "2": 333,
                "3": "b'\\x7fXY]\\x12\\x03\\x03L\\x02RR\\x0c\\x01\\x07\\x0bR\\x05US\\t\\n\\t\\x0c\\x04\\x03\\x00\\x06\\x03\\x04\\t\\x05\\x06\\x01\\r\\x04V\\x0cU\\x01V\\x13\\x01\\x02L|\\\\ELH\\x1a\\x03\\x1c\\x01\\x1a\\x13\\x08\\x03I\\x08W|q\\x03_kAc~\\x7fjHDqf^zt\\x0fw\\rmz\\x00z}\\r\\x10\\x01E{XjPtP}J|d~vSYutJ[~R_[[TYbE\\x0e\\x13V\\\\^M\\x1efp\\x1cuC@\\x01OgkfE\\x08BFVJ\\\\Fg\\x12K}@F\\x0bj\\x7fxXEk\\x1eC\\x00\\x0c\\x11\\x02\\x03L|qWCgB~QK@Jw\\x01Nb\\x02K~~ii\\x7fF\\x08RZ\\x05\\x12\\nOD\\x07c\\x1fRbg\\x17k\\x0bwCjYCRC|SH\\x19}\\x1b_KCx\\x0c\\x16\\nM\\x1dkbSBvCEswS\\x00ctk~\\x7fpfl\\x05zDEif\\r\\x1a\\x08I~hF\\\\gEGc\\\\fKE\\x07rtgD_Z\\x05L~z\\x7fY_\\r\\x10\\x01\\x01MQ\\x7frq\\x1cv\\x04\\x04I|\\x1aGKUkQ\\t^cgzgGb\\x03\\x07\\r\\x13\\x00Lq\\x1a\\x04\\\\ba\\x02tF\\x18\\x02_\\x05]n\\x04SF\\x1b_\\x00w\\x12w\\x1eo\\x01\\x0f\\x10\\x04LUI~PBrhs\\x02ai\\x06Bhhs\\rbFP\\x1fCI\\x07~tp\\x05\\x12\\x00\\x03LAt\\x06\\x12P\\\\J\\x7fU\\x7fB[fdKC@\\t\\x06J}\\x03EZ\\x7fNp\\x08\\x1b\\x04N\\\\FCZx__^yCPF]\\x1bgwQAVr`E\\x1c\\tdiG\\x04'",
                "4": "~\\^\\",
                "6": 12,
                "7": "b'\\x1cgPjwR\\x05\\x14\\x1d'",
                "8": str(game_version),
                "9": 3,
                "10": 1,
                "11": "b'\\x03bbSQ685GwGvEAtV2KyoVlRUWPioSjSwmlRKnCdyqJ6fOuzhrK7rd9zSBxZo3TEckEL2+OmZj+DDvXsVwn1emWV9Z9MFLCV4F43tG3Qux7wOvq+HCD7J7NDl13Piv5VshY6+1AJH481tcAJwoQxK4cJ+fcK2FvTZO4cSCPNhwPyG23hBRthYTFttGn9klO3Nfnp7k8P2qWlMZruQKJmErq3lchl6tC1bMtKauo+5zITgFSDa90vCCPKoUwt5+EWHp5wSKFT3rBL7dtQWubehBoudiBTbsilUhbV0+KimhcMtll4pCyEMnKTRVSD+c92tPdXmf/O01ibdR7JwwFeXn6rpeXOg7i6fhfZ5DEtSq1eSC0he0xt6wtLwMh8/beAAaxsUiwfx2Bggfst3Nks80E7t51iyH7sAXC6ALZY56jhSoMJxbaylApKP8cAPBX45duu4lAo2JAGUab7WWLnh4Zge0iH8qmDqf2vDG7NftZRmf0yVpemZgPJhE8/e37K2//+ee/sYvwhjvv9PxIAf1IWb6VPWIrxAW5M25vs+CvZNq+rs091Nux7PjprZvteaCMi8wLHmT0F31VMQhNYl3rWgoqPctIhcZi/9/1iq4AAoLioDD95RNr9UmiEpg0MYUVj15PCveu12i0jf5dPg7R6i5CA1h0xgN/qBz1yueUAsAAkfMzWRvmF+2Ds8gsluB'"
            },
            "19": 324,
            "21": "b'7OR\\x19U'",
            "24": [
                {
                    "1": 3,
                    "2": 394
                },
                {
                    "1": 4,
                    "2": 391
                },
                {
                    "1": 5,
                    "2": 192
                },
                {
                    "1": 29,
                    "2": 204
                },
                {
                    "1": 22,
                    "2": 120
                },
                {
                    "1": 14,
                    "2": 175
                },
                {
                    "1": 21
                }
            ],
            "27": "a_6534489873065906362",
            "30": "https://dl-sg-production.freefiremobile.com/D5A73B5E05EC88BB7181_7104104913_107_1767710870_0"
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def start_game(account_id, key, iv):
    fields = {
        1: 9,
        2: {
            1: account_id,
        },
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def send_chat(sender_uid, chat_id, chat_type, message, chat_key, key, iv, account_id):
    fields = {
        1: int(account_id),
        2: int(chat_id),
        3: int(chat_type),
        4: str(message) if message else None,
        5: int(datetime.now().timestamp()),
        8: str(chat_key) if chat_key else None,
        9: {
            1: "KAWSAR",
            2: 902037031,
            3: 901037021,
            4: 312,
            5: 827001005,
            8: "KAWSAR",
            10: 1,
            11: 554,
            13: {1: 2},
            14: {1: int(account_id), 2: 8, 3: b"\x01\x06\x02"},
            18: {1: int(account_id), 3: 6, 4: ""}
        },
        10: "en",
        13: {
            1: "https://lh3.googleusercontent.com/a/ACg8ocKUtmlPUNJL7Tk9jW7Unh4Y1UGAPQcVWEV9mxVsPibjK-9ngw=s96-c",
            2: 1, 3: 1
        },
        14: {1: {1: 1, 2: 4, 3: 15, 4: 1, 5: int(datetime.now().timestamp()), 6: "BD"}}
    }
    proto = create_proto(fields).hex()
    proto = "080112" + encrypt_chat_packet(len(proto) // 2, Tp='msg') + proto
    return create_packet(proto, "1224", key, iv)


def encrypt_chat_packet(H, Tp):
    e, H = [], int(H)
    while H:
        e.append((H & 0x7F) | (0x80 if H > 0x7F else 0))
        H >>= 7
    return bytes(e).hex() if Tp == 'msg' else None


def create_vr(n):
    if n < 0:
        return b''
    out = []
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            break
    return bytes(out)


def create_variant(field, value):
    return create_vr((field << 3) | 0) + create_vr(value)


def create_length(field, value):
    header = (field << 3) | 2
    encoded = value.encode() if isinstance(value, str) else value
    return create_vr(header) + create_vr(len(encoded)) + encoded


def create_proto(fields):
    out = bytearray()
    for field, value in fields.items():
        if isinstance(field, str):
            field = int(field)
        if isinstance(value, dict):
            out.extend(create_length(field, create_proto(value)))
        elif isinstance(value, int):
            out.extend(create_variant(field, value))
        elif isinstance(value, (str, bytes)):
            out.extend(create_length(field, value))
    return bytes(out)


async def process_0300(json_data, account_id, region, game_version, stronghold_raw, shared=None):
    if not isinstance(json_data, dict):
        return
    f4 = json_data.get(4)
    f5 = json_data.get(5) if isinstance(json_data.get(5), dict) else None
    if not f5:
        return

    if f4 == 11:
        tag = f"{Fore.CYAN}[QUEUE:{account_id}]{Style.RESET_ALL}"
        try:
            acc_id   = json_data.get(1)
            map_id   = f5.get(1)
            mode_id  = f5.get(2)
            sub_type = f5.get(5)

            MODE_NAMES = {1: "Battle Royale", 15: "Clash Squad", 43: "Lone Wolf", 62: "Social Island", 23: "Training Ground"}
            BR_TYPE = {1: "Normal", 2: "Ranked"}
            CS_TYPE = {1: "Normal", 6: "Ranked"}
            LW_TYPE = {1: "Normal", 2: "Normal", 5: "Normal"}
            mode_name = MODE_NAMES.get(mode_id, f"Unknown ({mode_id})")

            if mode_id == 1:
                sub_label = BR_TYPE.get(sub_type, f"type={sub_type}")
            elif mode_id == 15:
                sub_label = CS_TYPE.get(sub_type, f"type={sub_type}")
            elif mode_id == 43:
                sub_label = LW_TYPE.get(sub_type, f"type={sub_type}")
            else:
                sub_label = f"type={sub_type}"

            print(f"{tag} {Fore.CYAN}QUEUE INFO{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}account_id :{Style.RESET_ALL} {Fore.YELLOW}{acc_id}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}mode       :{Style.RESET_ALL} {Fore.MAGENTA}{mode_name}{Style.RESET_ALL} ({sub_label})")
            print(f"{tag} {Fore.GREEN}map_id     :{Style.RESET_ALL} {Fore.YELLOW}{map_id}{Style.RESET_ALL}")
        except Exception as e:
            print(f"{tag} {Fore.RED}ERROR: {e}{Style.RESET_ALL}")
        return

    if f4 == 5:
        tag = f"{Fore.GREEN}[MATCH:{account_id}]{Style.RESET_ALL}"
        try:
            acc_id      = json_data.get(1)
            match_id    = f5.get(1)
            match_id2   = f5.get(36)
            server_addr = f5.get(2)
            token       = f5.get(3)
            jwt         = f5.get(4)
            map_val     = f5.get(6)
            mode_val    = f5.get(7)
            match_type  = f5.get(8)
            idc         = f5.get(42)
            clan_info   = f5.get(38)
            clan_id_m   = clan_info.get(1) if isinstance(clan_info, dict) else None
            clan_name_m = clan_info.get(2) if isinstance(clan_info, dict) else None

            MODE_NAMES = {1: "Battle Royale", 15: "Clash Squad", 43: "Lone Wolf", 62: "Social Island", 23: "Training Ground"}
            mode_name = MODE_NAMES.get(mode_val, f"Unknown ({mode_val})")

            print(f"{tag} {Fore.CYAN}MATCH FOUND{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}account_id :{Style.RESET_ALL} {Fore.YELLOW}{acc_id}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}match_id   :{Style.RESET_ALL} {Fore.YELLOW}{match_id}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}match_id2  :{Style.RESET_ALL} {Fore.YELLOW}{match_id2}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}server     :{Style.RESET_ALL} {Fore.MAGENTA}{server_addr}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}key        :{Style.RESET_ALL} {Fore.BLUE}{token}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}jwt        :{Style.RESET_ALL} {Fore.BLUE}{jwt}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}map_id     :{Style.RESET_ALL} {Fore.YELLOW}{map_val}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}mode       :{Style.RESET_ALL} {Fore.MAGENTA}{mode_val} ({mode_name}){Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}match_type :{Style.RESET_ALL} {Fore.YELLOW}{match_type}{Style.RESET_ALL}")
            print(f"{tag} {Fore.GREEN}musk       :{Style.RESET_ALL} {Fore.YELLOW}{idc}{Style.RESET_ALL}")

            if clan_id_m:
                print(f"{tag} {Fore.CYAN}OPPONENT CLAN{Style.RESET_ALL}")
                print(f"{tag} {Fore.GREEN}clan_id    :{Style.RESET_ALL} {Fore.BLUE}{clan_id_m}{Style.RESET_ALL}")
                print(f"{tag} {Fore.GREEN}clan_name  :{Style.RESET_ALL} {Fore.BLUE}{clan_name_m}{Style.RESET_ALL}")

            _spawn_match(json_data, account_id, region, game_version, stronghold_raw, shared=shared)

        except Exception as e:
            print(f"{tag} {Fore.RED}ERROR: {e}{Style.RESET_ALL}")
        return


async def process_0500(json_data, account_id, game_version, region, key, iv, chat_writer, online_writer, shared=None):
    if not isinstance(json_data, dict):
        return
    f1 = json_data.get(1)
    f2 = json_data.get(2)
    f4 = json_data.get(4)
    f5 = json_data.get(5) if isinstance(json_data.get(5), dict) else None

    if f1 != account_id:
        return

    if f2 == 5 and f4 == 3 and f5:
        owner_uid   = f5.get(1)
        f2_inner    = f5.get(2) if isinstance(f5.get(2), dict) else {}
        inviter_uid = f2_inner.get(1)
        group_id    = f5.get(8)
        if not isinstance(inviter_uid, int) or inviter_uid <= 0:
            inviter_uid = owner_uid
        if not isinstance(owner_uid, int) or owner_uid <= 0:
            return
        accept_now = accept_all_team_invite or (owner_uid in admin_uids) or (inviter_uid in admin_uids)
        print(f"{Fore.CYAN}[ONLINE:{account_id}]{Style.RESET_ALL} {Fore.GREEN}Team invite{Style.RESET_ALL} owner={Fore.YELLOW}{owner_uid}{Style.RESET_ALL} inviter={Fore.YELLOW}{inviter_uid}{Style.RESET_ALL} group={Fore.BLUE}{group_id}{Style.RESET_ALL} | accept_all={accept_all_team_invite} accept_now={accept_now}")
        if accept_now and isinstance(group_id, str) and group_id:
            pkt = accept_group_invite(owner_uid, group_id, game_version, region, key, iv)
            await send_packet(pkt, 'online', chat_writer=chat_writer, online_writer=online_writer)
            print(f"{Fore.GREEN}[ONLINE:{account_id}] Invite accepted -> owner={owner_uid} inviter={inviter_uid} group={group_id}{Style.RESET_ALL}")
        elif not accept_now:
            print(f"{Fore.YELLOW}[ONLINE:{account_id}] owner={owner_uid} inviter={inviter_uid} not in admin_uids, accept_all_team_invite=False - skipped{Style.RESET_ALL}")
        else:
            print(f"{Fore.RED}[ONLINE:{account_id}] invite missing group_id{Style.RESET_ALL}")
        return

    if f2 == 5 and f4 in (6, 58) and f5:
        tag = f"{Fore.MAGENTA}[TEAM:{account_id}]{Style.RESET_ALL}"
        members_raw = f5.get(6)
        members = members_raw if isinstance(members_raw, list) else ([members_raw] if isinstance(members_raw, dict) else [])
        actual_members = len(members)

        if f4 == 56:
            owner_uid = account_id
        elif members and isinstance(members[0], dict):
            owner_uid = members[0].get(1)
        else:
            owner_uid = f5.get(1)

        if f4 == 6:
            action = "Join Team"
        elif f4 == 58:
            action = "Leader Change"
        else:
            action = f"type={f4}"

        team_chat_id = f5.get(17)
        team_code    = f5.get(11)
        mode_id      = f5.get(8)
        sub_type     = f5.get(10)
        map_id       = f5.get(7)
        slot_id      = f5.get(4)
        idc          = f5.get(29)
        group_code1  = f5.get(14)
        group_code2  = f5.get(31)
        group_code3  = f5.get(33)

        MODE_NAMES = {1: "Battle Royale", 15: "Clash Squad", 43: "Lone Wolf", 62: "Social Island", 23: "Training Ground"}
        BR_TYPE = {1: "Normal", 2: "Ranked"}
        CS_TYPE = {1: "Normal", 6: "Ranked"}
        LW_TYPE = {1: "Normal", 2: "Ranked", 5: "Normal"}
        mode_name = MODE_NAMES.get(mode_id, f"Unknown ({mode_id})")
        if mode_id == 1:
            sub_label = BR_TYPE.get(sub_type, f"type={sub_type}")
        elif mode_id == 15:
            sub_label = CS_TYPE.get(sub_type, f"type={sub_type}")
        elif mode_id == 43:
            sub_label = LW_TYPE.get(sub_type, f"type={sub_type}")
        else:
            sub_label = f"type={sub_type}"

        if mode_id == 43:
            team_size = 2
        elif slot_id == 1:
            team_size = 2
        elif slot_id == 3:
            team_size = 4
        else:
            team_size = actual_members
        SIZE_NAME = {1: "Solo", 2: "Duo", 3: "Trio", 4: "Squad"}
        size_name = "Duo" if (mode_id == 43 and f5.get(32) == 1) else SIZE_NAME.get(team_size, f"{team_size}p")

        print(f"{tag} {Fore.CYAN}TEAM INFO{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}action       :{Style.RESET_ALL} {Fore.CYAN}{action}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}team_chat_id :{Style.RESET_ALL} {Fore.CYAN}{team_chat_id}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}owner_uid    :{Style.RESET_ALL} {Fore.CYAN}{owner_uid}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}team_code    :{Style.RESET_ALL} {Fore.YELLOW}{team_code}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}mode         :{Style.RESET_ALL} {Fore.MAGENTA}{mode_name}{Style.RESET_ALL} (id={mode_id}, {Fore.MAGENTA}{sub_label}{Style.RESET_ALL})")
        print(f"{tag} {Fore.GREEN}map_id       :{Style.RESET_ALL} {Fore.YELLOW}{map_id}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}team_size    :{Style.RESET_ALL} {Fore.YELLOW}{team_size}{Style.RESET_ALL} ({size_name}, joined={actual_members})")
        print(f"{tag} {Fore.GREEN}idc          :{Style.RESET_ALL} {Fore.YELLOW}{idc}{Style.RESET_ALL}")
        print(f"{tag} {Fore.CYAN}GROUP CODES{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}code[14] :{Style.RESET_ALL} {Fore.BLUE}{group_code1}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}code[31] :{Style.RESET_ALL} {Fore.BLUE}{group_code2}{Style.RESET_ALL}")
        print(f"{tag} {Fore.GREEN}code[33] :{Style.RESET_ALL} {Fore.BLUE}{group_code3}{Style.RESET_ALL}")
        print(f"{tag} {Fore.CYAN}TEAM MEMBERS ({actual_members}/{team_size}){Style.RESET_ALL}")
        for idx, m in enumerate(members, 1):
            if not isinstance(m, dict):
                continue
            uid        = m.get(1)
            name       = m.get(2)
            region_m   = m.get(3, "?")
            level_m    = m.get(5, "?")
            br_rank    = m.get(10, "?")
            br_pts     = m.get(11, "?")
            cs_rank    = m.get(19, "?")
            clan_id_m  = m.get(51)
            clan_name_m = m.get(52) if isinstance(m.get(52), str) else None
            is_owner   = f" {Fore.YELLOW}[OWNER]{Style.RESET_ALL}" if uid == owner_uid else ""
            if isinstance(name, str) and len(name) % 2 == 0:
                try:
                    dn = bytes.fromhex(name).decode("utf-8")
                    if dn and dn != name:
                        name = dn
                except Exception:
                    pass
            print(f"{tag} {Fore.YELLOW}[{idx}]{Style.RESET_ALL}{is_owner}")
            print(f"{tag}   {Fore.GREEN}uid      :{Style.RESET_ALL} {Fore.CYAN}{uid}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}name     :{Style.RESET_ALL} {Fore.WHITE}{name}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}region   :{Style.RESET_ALL} {Fore.MAGENTA}{region_m}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}level    :{Style.RESET_ALL} {Fore.YELLOW}{level_m}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}BR_rank  :{Style.RESET_ALL} {Fore.YELLOW}{br_rank}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}BR_pts   :{Style.RESET_ALL} {Fore.YELLOW}{br_pts}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}CS_rank  :{Style.RESET_ALL} {Fore.YELLOW}{cs_rank}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}clan_name:{Style.RESET_ALL} {Fore.BLUE}{clan_name_m or 'None'}{Style.RESET_ALL}")
            print(f"{tag}   {Fore.GREEN}clan_id  :{Style.RESET_ALL} {Fore.BLUE}{clan_id_m or 'None'}{Style.RESET_ALL}")

        if f4 == 6 and shared is not None:
            leader_uid  = shared.get("leader_uid")
            id_map      = shared.get("account_id_map", {})
            all_real_ids   = set(id_map.values())
            leader_real_id = id_map.get(leader_uid)
            expected = len(all_real_ids) - 1

            joined_bots = sum(
                1 for m in members
                if isinstance(m, dict)
                and m.get(1) in all_real_ids
                and m.get(1) != leader_real_id
            )
            print(f"{Fore.CYAN}[ONLINE:{account_id}] Bot members in team: {joined_bots}/{expected}{Style.RESET_ALL}")
            if joined_bots >= expected and not shared["all_joined"].is_set():
                print(f"{Fore.GREEN}[ONLINE:{account_id}] All {expected} bots joined! Signaling leader...{Style.RESET_ALL}")
                shared["all_joined"].set()
        return

    parts = [f"f{k}={Fore.YELLOW}{json_data.get(k)}{Style.RESET_ALL}" for k in (2, 3, 4) if json_data.get(k) is not None]
    print(f"{Fore.RED}[ONLINE:{account_id}] Unknown 0500 event{' ' + ' '.join(parts) if parts else ''}{Style.RESET_ALL}")


async def process_0600(json_data, account_id, jwt_token, server_url, release_version, chat_writer, online_writer):
    if not isinstance(json_data, dict):
        return
    f1 = json_data.get(1)
    f2 = json_data.get(2)
    f4 = json_data.get(4)
    f5 = json_data.get(5) if isinstance(json_data.get(5), dict) else None
    if not f5:
        return
    target_uid = f5.get(1)
    if not isinstance(target_uid, int) or target_uid <= 0:
        return
    if f1 != account_id:
        return
    if f2 != 6:
        return
    if f4 == 1:
        source = f5.get(7)
        src_name = "LOBBY" if source == 22 else ("GAME FRIENDS" if source == 26 else "UNKNOWN")
        print(f"{Fore.CYAN}[ONLINE:{account_id}]{Style.RESET_ALL} {Fore.GREEN}Friend request{Style.RESET_ALL} from {Fore.BLUE}{src_name}{Style.RESET_ALL} → {Fore.YELLOW}uid={target_uid}{Style.RESET_ALL} | auto_accept={auto_accept_friend}")
        if auto_accept_friend:
            await accept_friend_request(target_uid, account_id, jwt_token, server_url, release_version)
    elif f4 == 3:
        print(f"{Fore.CYAN}[ONLINE:{account_id}]{Style.RESET_ALL} {Fore.RED}Friend removed{Style.RESET_ALL} → {Fore.YELLOW}uid={target_uid}{Style.RESET_ALL}")


async def process_0b00(json_data, account_id):
    if not isinstance(json_data, dict):
        return
    f1 = json_data.get(1)
    f2 = json_data.get(2)
    f4 = json_data.get(4)
    if f1 != account_id:
        return
    if f2 == 11 and f4 == 9:
        print(f"{Fore.CYAN}[ONLINE:{account_id}]{Style.RESET_ALL} {Fore.MAGENTA}Someone liked the bot{Style.RESET_ALL}")
        return
    parts = [f"f{k}={Fore.YELLOW}{json_data.get(k)}{Style.RESET_ALL}" for k in (2, 3, 4) if json_data.get(k) is not None]
    print(f"{Fore.RED}[ONLINE:{account_id}] Unknown 0b00 event{' ' + ' '.join(parts) if parts else ''}{Style.RESET_ALL}")


def accept_group_invite(owner_uid, group_id, game_version, region, key, iv):
    fields = {
        "1": 4,
        "2": {
            "1": int(owner_uid),
            "3": int(owner_uid),
            "4": "b\"\\x01\\x07\\t\\n\\x0b\\x12\\x19\\x1a ')\"",
            "8": 1,
            "9": {
                "1": "08F9A33B6E779711020427022222000000800003007D002FA91B08810D9B1C44467625140001040c38e848dc0e748c3f6aa04d81000000ff0b0e0702cacfa16d",
                "2": 321,
                "3": "b'\\x7fXY]\\x12\\x03\\x03L\\x02RR\\x0c\\x01\\x07\\x0bR\\x05US\\t\\n\\t\\x0c\\x04\\x03\\x00\\x06\\x03\\x04\\t\\x05\\x06\\x01\\r\\x04V\\x0cU\\x01V\\x13\\x01\\x02L|\\\\ELH\\x1a\\x03\\x1c\\x01\\x1a\\x13\\x08\\x03I\\x08W|q\\x03_kAc~\\x7fjHDqf^zt\\x0fw\\rmz\\x00z}\\r\\x10\\x01E{XjPtP}J|d~vSYutJ[~R_[[TYbE\\x0e\\x13V\\\\^M\\x1efp\\x1cuC@\\x01OgkfE\\x08BFVJ\\\\Fg\\x12K}@F\\x0bj\\x7fxXEk\\x1eC\\x00\\x0c\\x11\\x02\\x03L|qWCgB~QK@Jw\\x01Nb\\x02K~~ii\\x7fF\\x08RZ\\x05\\x12\\nOD\\x07c\\x1fRbg\\x17k\\x0bwCjYCRC|SH\\x19}\\x1b_KCx\\x0c\\x16\\nM\\x1dkbSBvCEswS\\x00ctk~\\x7fpfl\\x05zDEif\\r\\x1a\\x08I~hF\\\\gEGc\\\\fKE\\x07rtgD_Z\\x05L~z\\x7fY_\\r\\x10\\x01\\x01MQ\\x7frq\\x1cv\\x04\\x04I|\\x1aGKUkQ\\t^cgzgGb\\x03\\x07\\r\\x13\\x00Lq\\x1a\\x04\\\\ba\\x02tF\\x18\\x02_\\x05]n\\x04SF\\x1b_\\x00w\\x12w\\x1eo\\x01\\x0f\\x10\\x04LUI~PBrhs\\x02ai\\x06Bhhs\\rbFP\\x1fCI\\x07~tp\\x05\\x12\\x00\\x03LAt\\x06\\x12P\\\\J\\x7fU\\x7fB[fdKC@\\t\\x06J}\\x03EZ\\x7fNp\\x08\\x1b\\x04N\\\\FCZx__^yCPF]\\x1bgwQAVr`E\\x1c\\tdiG\\x04'",
                "4": "~\\^\\",
                "6": 12,
                "7": "b'\\x1cgPjwR\\x05\\x14\\x1d'",
                "8": str(game_version),
                "9": 3,
                "10": 1,
                "11": "b'\\x03bbSQ6/nmEPfGAtV2KyoVlS7sx/7cAiIKre/M7Czc4CEaJINElctqfPSSjinULgPV1HU2kqxQ1e1ouLlVeOROgQUtzb5vaxFcPTh8HAcpC09us78pfa4RfRD2o2dOa/4F12Gq0yoN2kFEtCeorik/ekoFaJeFKe4BG8xeo89BB85UX4jCSzWtYvL3SCKTknJWlrsV12bYdv47BFSf/P3ViTVSQ+FFlcZHemFvC1vApoBY55XFLuZ5sE10Cnhc4BDyoRPxh3aAyUqbzV3xWGZTfiAnT2Kq6pIxPpXQjvVBoorKZZh/lFmVlu/grZIH/smIvVOS2F5raSznzMsZZbnuDqfvPAh28+YXFLWhVA2SSgpIuFGBayaQvSJfkP36cDpu5zJe4FvNBtjleDIPwyrZmt9waLpKmSarfdIJaoPyAEXERWc29j3iDtOWJ9GtACXOFG7aRZbSN7RI2DLZvTG3FeY2ZizAPGUHpUMc4ymMlAzLGSYFp8oro4eYfChXjjlEaCi4FnmCkO3a3iXB45FTxXR+nxU0RErieOiFb6DYWUn4QBWtR5I7g7GXQ/hcN/K14h7o6reiZtEF/BZfNAHfqrpFr3MfLslhd/lC+zvAQq2wgUi7YOuDxanPfFVmvYPX/7f7uNrWzJsFz+A+KkGmWZ44WWKH0KSQXe1GKSJyB1QqkRa6kCbsR50aCL/wOKchH6g='"
            },
            "10": str(group_id),
            "11": [
                {
                    "1": "IDC1",
                    "2": 46,
                    "3": str(region)
                },
                {
                    "1": "IDC2",
                    "2": 61,
                    "3": str(region)
                },
                {
                    "1": "IDC3",
                    "2": 89,
                    "3": str(region)
                }
            ],
            "13": "en",
            "16": "b'7OR\\x19U'",
            "20": [
                {
                    "1": 3,
                    "2": 394
                },
                {
                    "1": 4,
                    "2": 391
                },
                {
                    "1": 5,
                    "2": 192
                },
                {
                    "1": 29,
                    "2": 204
                },
                {
                    "1": 22,
                    "2": 120
                },
                {
                    "1": 14,
                    "2": 175
                },
                {
                    "1": 21
                }
            ],
            "23": "a_6534489873065906362",
            "24": "https://dl-sg-production.freefiremobile.com/D5A73B5E05EC88BB7181_7104104913_107_1767710870_0",
            "27": {
                "1": 2,
                "2": 4
            }
        }
    }

    return create_packet(encode_protobuf(fields), '0524', key, iv)


def decode_packet(data):
    def _varint(data, offset):
        result, shift = 0, 0
        while offset < len(data):
            b = data[offset]; offset += 1
            result |= (b & 0x7F) << shift
            if not (b & 0x80):
                return result, offset
            shift += 7
            if shift > 70:
                return None, offset
        return None, offset

    def _printable(raw):
        try:
            s = raw.decode('utf-8')
        except:
            return False
        if not s:
            return False
        return sum(1 for c in s if c.isprintable() or c in '\n\r\t') / len(s) >= 0.9

    def _parse(data, depth=0):
        if not data or depth > 20:
            return None, 0
        result = {}
        offset = 0
        n = len(data)
        while offset < n:
            try:
                key, offset = _varint(data, offset)
                if key is None or key == 0:
                    return None, 0
                field, wire = key >> 3, key & 7
                if field == 0:
                    return None, 0
                if wire == 0:
                    val, offset = _varint(data, offset)
                    if val is None:
                        return None, 0
                elif wire == 1:
                    if offset + 8 > n:
                        return None, 0
                    val = struct.unpack('<Q', data[offset:offset+8])[0]
                    offset += 8
                elif wire == 2:
                    length, offset = _varint(data, offset)
                    if length is None or offset + length > n:
                        return None, 0
                    raw = data[offset:offset+length]
                    offset += length
                    if not raw:
                        val = ""
                    elif _printable(raw):
                        val = raw.decode('utf-8', errors='replace')
                    else:
                        nested, consumed = _parse(raw, depth+1)
                        val = nested if nested and consumed == len(raw) else raw.hex()
                elif wire == 5:
                    if offset + 4 > n:
                        return None, 0
                    val = struct.unpack('<I', data[offset:offset+4])[0]
                    offset += 4
                else:
                    return None, 0
                if field in result:
                    if not isinstance(result[field], list):
                        result[field] = [result[field]]
                    result[field].append(val)
                else:
                    result[field] = val
            except:
                return None, 0
        return (result, offset) if offset == n else (None, 0)

    try:
        data = bytes.fromhex(data.replace(" ", "")) if isinstance(data, str) else data
        if not data:
            return None
        if len(data) > 5:
            declared = int.from_bytes(data[2:5], 'big')
            if declared == len(data) - 5:
                data = data[5:]
        result, _ = _parse(data)
        return result
    except:
        return None


def create_packet(Pk, N, K, V):
    Pk = bytes.fromhex(Pk) if isinstance(Pk, str) else bytes(Pk)
    N  = bytes.fromhex(N)  if isinstance(N, str)  else bytes(N)
    K  = bytes.fromhex(K)  if isinstance(K, str) else K
    V  = bytes.fromhex(V)  if isinstance(V, str) else V
    ct = AES.new(K, AES.MODE_CBC, V).encrypt(pad(Pk, 16))
    return N + len(ct).to_bytes(4, 'big') + ct


def fix_num(x):
    s = str(x)
    if len(s) < 4:
        return s
    parts = [s[i:i+3] for i in range(0, len(s), 3)]
    return "🗿".join(parts)


async def _heartbeat(writer, tag, interval=10):
    try:
        while True:
            await asyncio.sleep(interval)
            if writer is None or writer.is_closing():
                break
            try:
                writer.write(bytes.fromhex("0219"))
                await writer.drain()
                print(f"{Fore.BLUE}[{tag}] heartbeat sent: 0219{Style.RESET_ALL}")
            except Exception as e:
                print(f"{Fore.RED}[{tag}] heartbeat error: {e}{Style.RESET_ALL}")
                break
    except asyncio.CancelledError:
        pass


def build_auth_packet(account_id, jwt_token, timestamp, key, iv, typee):
    ct = AES.new(key, AES.MODE_CBC, iv).encrypt(pad(jwt_token.encode(), AES.block_size))
    header = bytes.fromhex('7724') + int(account_id).to_bytes(8, 'big') + int(timestamp).to_bytes(4, 'big')
    if typee == 'online':
        header += b'\x00\x00\x00\x00'
    header += len(ct).to_bytes(4, 'big')
    return (header + ct).hex()


async def send_packet(packet, packet_type, chat_writer=None, online_writer=None):
    if packet_type == 'chat':
        if chat_writer is None or chat_writer.is_closing():
            print(f"{Fore.RED}[PACKET] chat_writer not ready{Style.RESET_ALL}")
            return None
        try:
            chat_writer.write(packet)
            await chat_writer.drain()
            print(f"{Fore.GREEN}[PACKET] chat sent {len(packet)}B{Style.RESET_ALL} {Fore.CYAN}{packet.hex()}{Style.RESET_ALL}")
            return True
        except Exception as e:
            print(f"{Fore.RED}[PACKET] chat error: {e}{Style.RESET_ALL}")
            return None
    elif packet_type == 'online':
        if online_writer is None or online_writer.is_closing():
            print(f"{Fore.RED}[PACKET] online_writer not ready{Style.RESET_ALL}")
            return None
        try:
            online_writer.write(packet)
            await online_writer.drain()
            print(f"{Fore.GREEN}[PACKET] online sent {len(packet)}B{Style.RESET_ALL} {Fore.CYAN}{packet.hex()}{Style.RESET_ALL}")
            return True
        except Exception as e:
            print(f"{Fore.RED}[PACKET] online error: {e}{Style.RESET_ALL}")
            return None
    else:
        print(f"{Fore.RED}[PACKET] unknown type: {packet_type}{Style.RESET_ALL}")
        return None


async def tcp_chat(ip, port, auth_packet, key, iv, ready_event,
                   account_id, region, game_version, release_version,
                   server_url, jwt_token, writers):
    while True:
        try:
            reader, writer = await asyncio.open_connection(ip, int(port))
            writers['chat'] = writer

            print(f"{Fore.GREEN}[CHAT:{account_id}] Connected{Style.RESET_ALL}")
            writer.write(auth_packet)
            await writer.drain()
            if not ready_event.is_set():
                ready_event.set()

            hb_task = asyncio.create_task(_heartbeat(writer, f"CHAT:{account_id}"))

            while True:
                try:
                    header = await reader.readexactly(5)
                    length = int.from_bytes(header[1:5], 'big')
                    body   = await reader.readexactly(length) if length else b''
                except asyncio.IncompleteReadError:
                    print(f"{Fore.RED}[CHAT:{account_id}] Disconnected{Style.RESET_ALL}")
                    break
                data    = header + body
                hex_str = data.hex()
                print(f"{Fore.CYAN}[CHAT:{account_id}] received:{Style.RESET_ALL} {hex_str}")

                decoded = decode_packet(data)
                if decoded:
                    print(f"{Fore.YELLOW}[CHAT:{account_id}] decoded: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")

                if hex_str.startswith("1200") and decoded:
                    try:
                        f5 = decoded.get(5)
                        if not isinstance(f5, dict):
                            continue

                        sender_uid = f5.get(1)
                        chat_id    = f5.get(2)
                        chat_type  = f5.get(3)
                        message    = f5.get(4, "")
                        key_msg    = f5.get(8, "")

                        f9          = f5.get(9) if isinstance(f5.get(9), dict) else {}
                        sender_name = f9.get(1, "Unknown")

                        if not isinstance(sender_uid, int) or sender_uid <= 0:
                            continue
                        if sender_uid == account_id:
                            continue

                        msg_text = message.strip() if isinstance(message, str) else ""
                        key_text = (key_msg.decode("utf-8", errors="ignore").strip()
                                    if isinstance(key_msg, bytes) else
                                    key_msg.strip() if isinstance(key_msg, str) else "")

                        if msg_text or key_text:
                            reply_id   = sender_uid if chat_type == 2 else chat_id
                            reply_text = "[B][C][FF0000]IM KAWSAR | CTX TCP BOT! TG: @kawsar449x"
                            pkt = send_chat(sender_uid, reply_id, chat_type, reply_text,
                                            None, key, iv, account_id)
                            await send_packet(pkt, 'chat',
                                              chat_writer=writers.get('chat'),
                                              online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/cs"):
                                pkt = create_team_cs_rank(region, game_version, key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/st"):
                                pkt = start_game(account_id, key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/br"):
                                pkt = create_team_br_rank(region, game_version, key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/inv"):
                                parts = msg_text.strip().split()
                                target_uid = int(parts[1]) if len(parts) >= 2 else sender_uid
                                pkt = invite_player_in_team(target_uid, key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/lw"):
                                pkt = start_solo_lw(account_id, region, game_version, key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                            if msg_text.lower().startswith("/exit"):
                                pkt = exit_game(key, iv)
                                await send_packet(pkt, 'online',
                                                  chat_writer=writers.get('chat'),
                                                  online_writer=writers.get('online'))

                    except Exception as e:
                        print(f"{Fore.RED}[CHAT:{account_id}] handler error: {e}{Style.RESET_ALL}")

            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

        except Exception as e:
            print(f"{Fore.RED}[CHAT:{account_id}] ERROR: {e}{Style.RESET_ALL}")
            writers['chat'] = None
            await asyncio.sleep(1)


async def tcp_online(ip, port, auth_packet, key, iv,
                     account_id, region, game_version, release_version,
                     server_url, jwt_token, stronghold_raw, writers, shared=None):
    cycle_done = None
    if shared is not None:
        cycle_done = shared["cycle_done"].setdefault(account_id, asyncio.Event())

    after_match = False          # match এর পর reconnect চলছে কিনা

    while True:
        writer = None
        hb_task = None

        if after_match:
            # ── Match found → TCP gateway was closed, UDP match still running in
            #    the background. Wait exactly 2s, then reconnect the gateway. ──
            print(f"{Fore.YELLOW}[ONLINE:{account_id}] TCP gateway OFF — waiting 2s before reconnect (UDP match running in background){Style.RESET_ALL}")
            await asyncio.sleep(2)

        try:
            # connect এ timeout, যাতে কখনো আটকে না থাকে
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(ip, int(port)), timeout=5
            )
            writers['online'] = writer
            after_match = False

            print(f"{Fore.GREEN}[ONLINE:{account_id}] Connected{Style.RESET_ALL}")
            writer.write(auth_packet)
            await writer.drain()

            hb_task = asyncio.create_task(_heartbeat(writer, f"ONLINE:{account_id}"))

            if cycle_done is not None:
                cycle_done.set()

            while True:
                try:
                    header = await reader.readexactly(5)
                    length = int.from_bytes(header[1:5], 'big')
                    body   = await reader.readexactly(length) if length else b''
                except asyncio.IncompleteReadError:
                    print(f"{Fore.RED}[ONLINE:{account_id}] Disconnected{Style.RESET_ALL}")
                    break
                data = header + body
                decoded = decode_packet(data)
                op = data[:2].hex() if len(data) >= 2 else ""
                # log throttle: movement/match ops always; others max 2 times
                if not hasattr(reader, "_op_counts"):
                    reader._op_counts = {}
                cnt = reader._op_counts.get(op, 0)
                reader._op_counts[op] = cnt + 1
                if op in ("0300", "0500") or cnt < 2:
                    print(f"{Fore.MAGENTA}[ONLINE:{account_id}] recv op={op} {len(data)}B{Style.RESET_ALL}")
                    if decoded and op in ("0300", "0500") and cnt < 3:
                        # compact, not full json spam
                        f4 = decoded.get(4) if isinstance(decoded, dict) else None
                        print(f"{Fore.YELLOW}[ONLINE:{account_id}] decoded op={op} f4={f4}{Style.RESET_ALL}")

                cw = writers.get('chat')
                ow = writers.get('online')

                if data.startswith(bytes.fromhex("0600")):
                    await process_0600(decoded, account_id, jwt_token, server_url,
                                       release_version, cw, ow)

                if data.startswith(bytes.fromhex("0500")):
                    await process_0500(decoded, account_id, game_version, region,
                                       key, iv, cw, ow, shared)

                if data.startswith(bytes.fromhex("0b00")):
                    await process_0b00(decoded, account_id)

                if data.startswith(bytes.fromhex("0300")):
                    is_match = (isinstance(decoded, dict)
                                and decoded.get(4) == 5
                                and isinstance(decoded.get(5), dict))

                    if not is_match:
                        await process_0300(decoded, account_id, region,
                                           game_version, stronghold_raw, shared=shared)
                        continue

                    # ---------- MATCH FOUND ----------
                    # TCP gateway goes OFF now; UDP match keeps running in the
                    # background (parallel) — see _spawn_match / process_game_udp.
                    if cycle_done is not None:
                        cycle_done.clear()

                    print(f"{Fore.GREEN}[ONLINE:{account_id}] 0300 MATCH FOUND — TCP gateway OFF, UDP spawning in background{Style.RESET_ALL}")
                    try:
                        await process_0300(decoded, account_id, region,
                                           game_version, stronghold_raw, shared=shared)
                    except Exception as e:
                        print(f"{Fore.RED}[ONLINE:{account_id}] process_0300 error: {e}{Style.RESET_ALL}")

                    after_match = True
                    break   # close this TCP connection now; UDP task runs independently

        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"{Fore.RED}[ONLINE:{account_id}] ERROR: {e}{Style.RESET_ALL}")
            writers['online'] = None
            # match এর পরের reconnect fail করলে দ্রুত retry
            await asyncio.sleep(0.3 if after_match else 1)
        finally:
            if hb_task:
                hb_task.cancel()
            if writer is not None:
                try:
                    writer.transport.abort()
                except Exception:
                    pass


def decode_protobuf(data, raw_fields=None):
    if not isinstance(data, (bytes, bytearray)):
        return {}
    if raw_fields is None:
        raw_fields = ()
    result = {}
    pos = 0
    n = len(data)
    try:
        while pos < n:
            tag = 0; shift = 0; vb = 0
            while pos < n:
                b = data[pos]; pos += 1; vb += 1
                tag |= (b & 0x7F) << shift; shift += 7
                if not (b & 0x80): break
                if vb >= 10: return result
            else:
                return result
            field_num = tag >> 3; wire = tag & 0x07
            if field_num == 0: break
            if wire == 0:
                val = 0; shift = 0; vb = 0
                while pos < n:
                    b = data[pos]; pos += 1; vb += 1
                    val |= (b & 0x7F) << shift; shift += 7
                    if not (b & 0x80): break
                    if vb >= 10: return result
                else:
                    return result
                value = val
            elif wire == 1:
                if pos + 8 > n: return result
                raw8 = data[pos:pos+8]; pos += 8
                f = struct.unpack('<d', raw8)[0]
                value = struct.unpack('<Q', raw8)[0] if (f != f or abs(f) == float('inf')) else f
            elif wire == 2:
                ln = 0; shift = 0; vb = 0
                while pos < n:
                    b = data[pos]; pos += 1; vb += 1
                    ln |= (b & 0x7F) << shift; shift += 7
                    if not (b & 0x80): break
                    if vb >= 10: return result
                else:
                    return result
                if pos + ln > n: return result
                raw = bytes(data[pos:pos+ln]); pos += ln
                if field_num in raw_fields:
                    value = raw
                elif ln == 0:
                    value = ""
                else:
                    nested = decode_protobuf(raw, raw_fields) if len(raw) >= 4 else {}
                    value = raw
                    if nested:
                        enc = bytearray(); enc_ok = True
                        enc_stack = []
                        for ek, ev in nested.items():
                            enc_stack.append((int(ek), ev))
                        while enc_stack:
                            if not enc_ok: break
                            ek, ev = enc_stack.pop(0)
                            evs = ev if isinstance(ev, list) else [ev]
                            for item in evs:
                                if isinstance(item, bool): item = int(item)
                                if isinstance(item, int):
                                    tv = (ek << 3) | 0
                                    if tv < 0: tv &= 0xFFFFFFFFFFFFFFFF
                                    while True:
                                        tb = tv & 0x7F; tv >>= 7
                                        enc.append(tb | (0x80 if tv else 0))
                                        if not tv: break
                                    uv = item
                                    if uv < 0: uv &= 0xFFFFFFFFFFFFFFFF
                                    while True:
                                        ub = uv & 0x7F; uv >>= 7
                                        enc.append(ub | (0x80 if uv else 0))
                                        if not uv: break
                                elif isinstance(item, str):
                                    bb = item.encode('utf-8')
                                    tv = (ek << 3) | 2
                                    while True:
                                        tb = tv & 0x7F; tv >>= 7
                                        enc.append(tb | (0x80 if tv else 0))
                                        if not tv: break
                                    lv = len(bb)
                                    while True:
                                        lb = lv & 0x7F; lv >>= 7
                                        enc.append(lb | (0x80 if lv else 0))
                                        if not lv: break
                                    enc.extend(bb)
                                elif isinstance(item, (bytes, bytearray)):
                                    tv = (ek << 3) | 2
                                    while True:
                                        tb = tv & 0x7F; tv >>= 7
                                        enc.append(tb | (0x80 if tv else 0))
                                        if not tv: break
                                    lv = len(item)
                                    while True:
                                        lb = lv & 0x7F; lv >>= 7
                                        enc.append(lb | (0x80 if lv else 0))
                                        if not lv: break
                                    enc.extend(item)
                                elif isinstance(item, dict):
                                    sub = bytearray(); sub_ok = True
                                    sub_stack = []
                                    for sk, sv in item.items():
                                        sub_stack.append((int(sk), sv))
                                    while sub_stack:
                                        if not sub_ok: break
                                        sk, sv = sub_stack.pop(0)
                                        svs = sv if isinstance(sv, list) else [sv]
                                        for si in svs:
                                            if isinstance(si, bool): si = int(si)
                                            if isinstance(si, int):
                                                tv = (sk << 3) | 0
                                                while True:
                                                    tb = tv & 0x7F; tv >>= 7
                                                    sub.append(tb | (0x80 if tv else 0))
                                                    if not tv: break
                                                uv = si
                                                if uv < 0: uv &= 0xFFFFFFFFFFFFFFFF
                                                while True:
                                                    ub = uv & 0x7F; uv >>= 7
                                                    sub.append(ub | (0x80 if uv else 0))
                                                    if not uv: break
                                            elif isinstance(si, str):
                                                bb = si.encode('utf-8')
                                                tv = (sk << 3) | 2
                                                while True:
                                                    tb = tv & 0x7F; tv >>= 7
                                                    sub.append(tb | (0x80 if tv else 0))
                                                    if not tv: break
                                                lv = len(bb)
                                                while True:
                                                    lb = lv & 0x7F; lv >>= 7
                                                    sub.append(lb | (0x80 if lv else 0))
                                                    if not lv: break
                                                sub.extend(bb)
                                            elif isinstance(si, (bytes, bytearray)):
                                                tv = (sk << 3) | 2
                                                while True:
                                                    tb = tv & 0x7F; tv >>= 7
                                                    sub.append(tb | (0x80 if tv else 0))
                                                    if not tv: break
                                                lv = len(si)
                                                while True:
                                                    lb = lv & 0x7F; lv >>= 7
                                                    sub.append(lb | (0x80 if lv else 0))
                                                    if not lv: break
                                                sub.extend(si)
                                            else:
                                                sub_ok = False; break
                                        if not sub_ok: break
                                    if not sub_ok:
                                        enc_ok = False; break
                                    tv = (ek << 3) | 2
                                    while True:
                                        tb = tv & 0x7F; tv >>= 7
                                        enc.append(tb | (0x80 if tv else 0))
                                        if not tv: break
                                    lv = len(sub)
                                    while True:
                                        lb = lv & 0x7F; lv >>= 7
                                        enc.append(lb | (0x80 if lv else 0))
                                        if not lv: break
                                    enc.extend(sub)
                                else:
                                    enc_ok = False; break
                            if not enc_ok: break
                        if enc_ok and bytes(enc) == raw:
                            value = nested
                        else:
                            try:
                                s = raw.decode('utf-8')
                                ok = all(ord(c) >= 0x80 or 0x20 <= ord(c) <= 0x7E or c in '\t\n\r' for c in s)
                                value = s if ok else raw
                            except Exception:
                                value = raw
                    else:
                        try:
                            s = raw.decode('utf-8')
                            ok = all(ord(c) >= 0x80 or 0x20 <= ord(c) <= 0x7E or c in '\t\n\r' for c in s)
                            value = s if ok else raw
                        except Exception:
                            value = raw
            elif wire == 5:
                if pos + 4 > n: return result
                raw4 = data[pos:pos+4]; pos += 4
                f = struct.unpack('<f', raw4)[0]
                value = struct.unpack('<I', raw4)[0] if (f != f or abs(f) == float('inf')) else f
            else:
                break
            if field_num in result:
                if isinstance(result[field_num], list):
                    result[field_num].append(value)
                else:
                    result[field_num] = [result[field_num], value]
            else:
                result[field_num] = value
    except RecursionError:
        return {}
    except Exception:
        return result
    return result


def encode_protobuf(data):
    if not isinstance(data, dict):
        return b""
    out = bytearray()
    try:
        for k, v in data.items():
            f = int(k)
            items = v if isinstance(v, list) else [v]
            for item in items:
                if isinstance(item, str) and len(item) >= 3 and item[0] == 'b' and item[1] in ("'", '"') and item[-1] == item[1]:
                    try:
                        _tv = ast.literal_eval(item)
                        if isinstance(_tv, (bytes, bytearray)):
                            item = bytes(_tv)
                    except Exception:
                        pass
                if isinstance(item, bool):
                    item = int(item)
                if isinstance(item, int):
                    tv = (f << 3) | 0
                    if tv < 0:
                        tv &= 0xFFFFFFFFFFFFFFFF
                    while True:
                        tb = tv & 0x7F
                        tv >>= 7
                        out.append(tb | (0x80 if tv else 0))
                        if not tv:
                            break
                    uv = item
                    if uv < 0:
                        uv &= 0xFFFFFFFFFFFFFFFF
                    while True:
                        ub = uv & 0x7F
                        uv >>= 7
                        out.append(ub | (0x80 if uv else 0))
                        if not uv:
                            break
                elif isinstance(item, float):
                    tv = (f << 3) | 5
                    while True:
                        tb = tv & 0x7F
                        tv >>= 7
                        out.append(tb | (0x80 if tv else 0))
                        if not tv:
                            break
                    out.extend(struct.pack('<f', item))
                elif isinstance(item, str):
                    bb = item.encode('utf-8')
                    tv = (f << 3) | 2
                    while True:
                        tb = tv & 0x7F
                        tv >>= 7
                        out.append(tb | (0x80 if tv else 0))
                        if not tv:
                            break
                    lv = len(bb)
                    while True:
                        lb = lv & 0x7F
                        lv >>= 7
                        out.append(lb | (0x80 if lv else 0))
                        if not lv:
                            break
                    out.extend(bb)
                elif isinstance(item, (bytes, bytearray)):
                    tv = (f << 3) | 2
                    while True:
                        tb = tv & 0x7F
                        tv >>= 7
                        out.append(tb | (0x80 if tv else 0))
                        if not tv:
                            break
                    lv = len(item)
                    while True:
                        lb = lv & 0x7F
                        lv >>= 7
                        out.append(lb | (0x80 if lv else 0))
                        if not lv:
                            break
                    out.extend(item)
                elif isinstance(item, dict):
                    sub = bytearray()
                    for sk, sv in item.items():
                        sf = int(sk)
                        svs = sv if isinstance(sv, list) else [sv]
                        for si in svs:
                            if isinstance(si, str) and len(si) >= 3 and si[0] == 'b' and si[1] in ("'", '"') and si[-1] == si[1]:
                                try:
                                    _tv = ast.literal_eval(si)
                                    if isinstance(_tv, (bytes, bytearray)):
                                        si = bytes(_tv)
                                except Exception:
                                    pass
                            if isinstance(si, bool):
                                si = int(si)
                            if isinstance(si, int):
                                tv = (sf << 3) | 0
                                if tv < 0:
                                    tv &= 0xFFFFFFFFFFFFFFFF
                                while True:
                                    tb = tv & 0x7F
                                    tv >>= 7
                                    sub.append(tb | (0x80 if tv else 0))
                                    if not tv:
                                        break
                                uv = si
                                if uv < 0:
                                    uv &= 0xFFFFFFFFFFFFFFFF
                                while True:
                                    ub = uv & 0x7F
                                    uv >>= 7
                                    sub.append(ub | (0x80 if uv else 0))
                                    if not uv:
                                        break
                            elif isinstance(si, float):
                                tv = (sf << 3) | 5
                                while True:
                                    tb = tv & 0x7F
                                    tv >>= 7
                                    sub.append(tb | (0x80 if tv else 0))
                                    if not tv:
                                        break
                                sub.extend(struct.pack('<f', si))
                            elif isinstance(si, str):
                                bb = si.encode('utf-8')
                                tv = (sf << 3) | 2
                                while True:
                                    tb = tv & 0x7F
                                    tv >>= 7
                                    sub.append(tb | (0x80 if tv else 0))
                                    if not tv:
                                        break
                                lv = len(bb)
                                while True:
                                    lb = lv & 0x7F
                                    lv >>= 7
                                    sub.append(lb | (0x80 if lv else 0))
                                    if not lv:
                                        break
                                sub.extend(bb)
                            elif isinstance(si, (bytes, bytearray)):
                                tv = (sf << 3) | 2
                                while True:
                                    tb = tv & 0x7F
                                    tv >>= 7
                                    sub.append(tb | (0x80 if tv else 0))
                                    if not tv:
                                        break
                                lv = len(si)
                                while True:
                                    lb = lv & 0x7F
                                    lv >>= 7
                                    sub.append(lb | (0x80 if lv else 0))
                                    if not lv:
                                        break
                                sub.extend(si)
                            elif isinstance(si, dict):
                                subsub = encode_protobuf(si)
                                tv = (sf << 3) | 2
                                while True:
                                    tb = tv & 0x7F
                                    tv >>= 7
                                    sub.append(tb | (0x80 if tv else 0))
                                    if not tv:
                                        break
                                lv = len(subsub)
                                while True:
                                    lb = lv & 0x7F
                                    lv >>= 7
                                    sub.append(lb | (0x80 if lv else 0))
                                    if not lv:
                                        break
                                sub.extend(subsub)
                    tv = (f << 3) | 2
                    while True:
                        tb = tv & 0x7F
                        tv >>= 7
                        out.append(tb | (0x80 if tv else 0))
                        if not tv:
                            break
                    lv = len(sub)
                    while True:
                        lb = lv & 0x7F
                        lv >>= 7
                        out.append(lb | (0x80 if lv else 0))
                        if not lv:
                            break
                    out.extend(sub)
    except Exception:
        return bytes(out)
    return bytes(out)


def encrypt_aes(data):
    return AES.new(aes_key, AES.MODE_CBC, aes_iv).encrypt(pad(data, 16))


async def update():
    try:
        game_version = '1.132.1' #play_scraper("com.dts.freefireth").get('version')
        print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} play_version: {Fore.YELLOW}{game_version}{Style.RESET_ALL}")

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        url = f'{version_url}/live/ver.php?version={game_version}&lang=en&device=android&channel=android&appsttore=googleplay&region=BD&whitelist_version=1.3.0&whitelist_sp_version=1.0.0&device_name=google%20G011A&device_CPU=ARMv7%20VFPv3%20NEON%20VMH&device_GPU=Adreno%20(TM)%20640&device_mem=1993'
        
        headers = {
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "*/*",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1",
        }

        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, headers=headers, ssl=ssl_context) as response:
                text_data = await response.text()
                json_data = json.loads(text_data)

                release_version = json_data.get('latest_release_version', None)
                login_url = json_data.get('server_url', None)
                game_version = json_data.get('remote_version', game_version)

                gop_url_raw = json_data.get('gop_url', '')
                gop_urls = [u.strip() for u in gop_url_raw.split(';') if u.strip()]
                gop_url_1 = gop_urls[0] if len(gop_urls) > 0 else "https://ffmconnect.ppmainecoonghj.com"
                gop_url_2 = gop_urls[1] if len(gop_urls) > 1 else "https://ffmmsdk.ppmainecoonghj.com"

                vercfg_sign = json_data.get('vercfg_sign', None)

                cdn_url = json_data.get('cdn_url', '')
                abhotupdate_cdn_url = json_data.get('abhotupdate_cdn_url', '')
                field_106 = f'{cdn_url}|{abhotupdate_cdn_url}|ac2c27398b1d5d95a4b6b6e04fa94066'

                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} game_version: {Fore.GREEN}{game_version}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} release_version: {Fore.GREEN}{release_version}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} login_url: {Fore.MAGENTA}{login_url}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} gop_url_1: {Fore.MAGENTA}{gop_url_1}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} gop_url_2: {Fore.MAGENTA}{gop_url_2}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} vercfg_sign: {Fore.YELLOW}{vercfg_sign}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[UPDATE]{Style.RESET_ALL} field_106: {Fore.BLUE}{field_106}{Style.RESET_ALL}")

                return game_version, release_version, login_url, gop_url_1, gop_url_2, vercfg_sign, field_106

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[UPDATE] TimeoutError: Request timed out{Style.RESET_ALL}")
        return None, None, None, None, None, None, None 
    except Exception as e:
        print(f"{Fore.RED}[UPDATE] Exception: {e}{Style.RESET_ALL}")
        return None, None, None, None, None, None, None 


async def token_grant(uid, password, gop_url, game_version):
    try:
        gop_url = gop_url.rstrip("/")
        url  = f"{gop_url}/api/v2/oauth/guest/token:grant"
        host = gop_url.replace("https://", "").replace("http://", "").split("/")[0]
        ua_ver = game_version

        data = {
            "uid": int(uid),
            "password": str(password),
            "client_id": 100067,
            "client_secret": "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3",
            "client_type": 2,
            "response_type": "token"
        }

        headers = {
            "User-Agent": f"GarenaMSDK/4.0.42(SM-E135F ;Android 14;en;GB;app {ua_ver} 2019118332;)",
            "Content-Type": "application/json; charset=utf-8",
            "Accept": "application/json",
            "Cookie": "datadome=r_6Nar6zkzjU9DZ80_BcBzTGD1sLITCVeLbgwXdYLmz9SW~xsbeOJvtqxJvnAYLj9nub2EaOljgQZs5fCIyz_~Ys1xo1tiPPm05gkNHZuAEnAc9PI~N9NV6XN9TKPyAy",
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, json=data, ssl=ssl_context) as response:
                text = await response.text()

                if response.status != 200:
                    print(f"{Fore.RED}[TOKEN GRANT] Status: {response.status} | {text}{Style.RESET_ALL}")
                    return None, None, None

                json_data = json.loads(text)
                if json_data.get("code") != 0:
                    print(f"{Fore.RED}[TOKEN GRANT] Error: {json_data.get('error')}{Style.RESET_ALL}")
                    return None, None, None

                d = json_data.get("data", {})
                access_token = d.get("access_token")
                open_id      = d.get("open_id")
                platform     = d.get("platform")

                print(f"{Fore.CYAN}[TOKEN GRANT]{Style.RESET_ALL} access_token: {Fore.GREEN}{access_token}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[TOKEN GRANT]{Style.RESET_ALL} open_id: {Fore.GREEN}{open_id}{Style.RESET_ALL}")
                print(f"{Fore.CYAN}[TOKEN GRANT]{Style.RESET_ALL} platform: {Fore.GREEN}{platform}{Style.RESET_ALL}")

                return access_token, open_id, platform

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[TOKEN GRANT] TimeoutError{Style.RESET_ALL}")
        return None, None, None
    except Exception as e:
        print(f"{Fore.RED}[TOKEN GRANT] Exception: {e}{Style.RESET_ALL}")
        return None, None, None


def load_accounts(path="accounts.json"):
    try:
        if not os.path.exists(path):
            print(f"{Fore.RED}[LOAD] File not found: {path}{Style.RESET_ALL}")
            return []
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            data = [data]
        accounts = []
        for item in data:
            uid      = item.get("uid")
            password = item.get("password")
            if uid and password:
                accounts.append((int(uid), str(password)))
            else:
                print(f"{Fore.YELLOW}[LOAD] uid/password missing in one entry — skipped{Style.RESET_ALL}")
        print(f"{Fore.GREEN}[LOAD] Loaded {len(accounts)} account(s){Style.RESET_ALL}")
        return accounts
    except Exception as e:
        print(f"{Fore.RED}[LOAD] Error: {e}{Style.RESET_ALL}")
        return []


async def get_payload(access_token, open_id, platform, version, field_106, vercfg_sign):
    device_id = f"Google|{uuid.uuid4()}"

    base = {
        "3":   str(datetime.now())[:-7],
        "4":   "free fire",
        "5":   1,
        "7":   str(version),
        "8":   "Android OS 14 / API-34 (UP1A.231005.007/E135FXXSEEZE2)",
        "9":   "Handheld",
        "10":  "Stay Home-Teletalk",
        "11":  "WIFI",
        "12":  1672,
        "13":  750,
        "14":  "338",
        "15":  "ARMv7 VFPv3 NEON | 2002 | 8",
        "16":  3702,
        "17":  "Mali-G52",
        "18":  "OpenGL ES 3.2 v1.r38p1-01bet0-mbs2v41_0.6d20ec041e51b2f2d25dfc265586ebe8",
        "19":  device_id,
        "20":  "103.31.178.214",
        "21":  "en",
        "22":  str(open_id),
        "23":  str(platform),
        "24":  "Handheld",
        "25":  "samsung SM-E135F",
        "26":  "BD",
        "29":  str(access_token),
        "30":  1,
        "41":  "Stay Home-Teletalk",
        "42":  "WIFI",
        "57":  "7428b253defc164018c604a1ebbfebdf",
        "60":  52037,
        "61":  18051,
        "62":  3723,
        "63":  3,
        "64":  18179,
        "65":  52037,
        "66":  18179,
        "67":  52037,
        "73":  2,
        "74":  "/data/app/~~f9xTnTWXrGkeZB1JS0QkEA==/com.dts.freefireth-6nRjKl7PemImz8FAA9VXVw==/lib/arm",
        "76":  1,
        "77":  "b8e0cd5e295eee42f5860d3c86e483dd|/data/app/~~f9xTnTWXrGkeZB1JS0QkEA==/com.dts.freefireth-6nRjKl7PemImz8FAA9VXVw==/base.apk",
        "78":  3,
        "79":  1,
        "81":  "32",
        "83":  "2019121229",
        "85":  3,
        "86":  "OpenGLES2",
        "87":  8191,
        "88":  int(platform),
        "92":  16616,
        "93":  "android",
        "94":  "KqsHTykiTnBCQxxTsXMOs+ifvZqUqPvJMPvqqsJmo78GiUGYGGLj53qBNujYzYqpgnKwsKBv5J7JA5kJjidiUXMQo8ZKaRrpt0ZZSAMQ3V3Qll/S",
        "95":  111207,
        "96":  '{"cur_rate":null,"support_etc2":false}',
        "97":  1,
        "99":  str(platform),
        "100": str(platform),
        "102": "b'K\\x00EC\\x05\\r\\n\\x013'",
        "104": 21000,
        "105": 1,
        "106": field_106,
        "107": "1.7808b26c4b1c200c",
    }

    major = dict(base)
    major["99"] = str(platform)

    login_data = dict(base)
    login_data["90"]  = "P\u0101bna"
    login_data["91"]  = "E"
    login_data["99"]  = "0"
    login_data["103"] = 1

    proto1 = encode_protobuf(major)
    proto2 = encode_protobuf(login_data)

    return encrypt_aes(proto1), encrypt_aes(proto2)


async def major_login(payload, login_url, release_version):
    try:
        url = f"{login_url}MajorLogin"
        headers = {
            "Accept": "*/*",
            "Authorization": "Bearer ",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[MAJOR LOGIN] Status: {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content[64:], raw_fields={22, 23})

                if 1 in decoded and 8 in decoded:
                    return decoded

                print(f"{Fore.CYAN}[MAJOR LOGIN]{Style.RESET_ALL} response: {Fore.GREEN}{json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return None

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[MAJOR LOGIN] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[MAJOR LOGIN] Exception: {e}{Style.RESET_ALL}")
        return None


async def change_bio(bio_text, account_id, jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/UpdateSocialBasicInfo"
        fields = {
            5: "",
            6: "",
            8: str(bio_text),
            9: 1,
            11: "",
            12: "",
            16: ""
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[CHANGE BIO] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[CHANGE BIO] Success — bio set to: {Fore.YELLOW}{bio_text}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[CHANGE BIO] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[CHANGE BIO] Exception: {e}{Style.RESET_ALL}")
        return None


async def choose_emote(emote_id, account_id, jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/ChooseEmote"
        fields = {
            "6": {
                "1": 1,
                "2": int(emote_id)
            }
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[CHOOSE EMOTE] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[CHOOSE EMOTE] Success — emote={emote_id}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[CHOOSE EMOTE] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[CHOOSE EMOTE] Exception: {e}{Style.RESET_ALL}")
        return None


async def accept_friend_request(target_uid, account_id, jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/ConfirmFriendRequest"
        fields = {
            "1": int(target_uid),
            "2": int(account_id)
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)
        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                if response.status == 200:
                    resp = await response.read()
                    print(f"{Fore.GREEN}[FRIEND ACCEPT] uid={target_uid} OK{Style.RESET_ALL}")
                    decoded = decode_protobuf(resp)
                    return decoded
                print(f"{Fore.RED}[FRIEND ACCEPT] HTTP {response.status}{Style.RESET_ALL}")
                return None
    except Exception as e:
        print(f"{Fore.RED}[FRIEND ACCEPT ERROR] {e}{Style.RESET_ALL}")
        return None


async def get_login_data(payload, jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/GetLoginData"
        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[LOGIN DATA] Status: {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content, raw_fields={44})
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[LOGIN DATA] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[LOGIN DATA] Exception: {e}{Style.RESET_ALL}")
        return None


async def give_account_newbie_roles(jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/GiveAccountNewbieRoles"
        fields = {
            1: 3
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[NEWBIE ROLES] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[NEWBIE ROLES] Success{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}[NEWBIE ROLES] response: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[NEWBIE ROLES] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[NEWBIE ROLES] Exception: {e}{Style.RESET_ALL}")
        return None


async def claim_avatar_proficiency_award(jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/ClaimAvatarProficiencyAward"
        fields = {
            1: 101000011,
            2: 1
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[CLAIM AVATAR PROF] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[CLAIM AVATAR PROF] Success{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}[CLAIM AVATAR PROF] response: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[CLAIM AVATAR PROF] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[CLAIM AVATAR PROF] Exception: {e}{Style.RESET_ALL}")
        return None


async def choose_head_pic(jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/ChooseHeadPic"
        fields = {
            1: 902000119
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[CHOOSE HEAD PIC] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[CHOOSE HEAD PIC] Success{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}[CHOOSE HEAD PIC] response: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[CHOOSE HEAD PIC] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[CHOOSE HEAD PIC] Exception: {e}{Style.RESET_ALL}")
        return None


async def select_preset_loadout(jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/SelectPresetLoadout"
        fields = {
            "1": {
                "1": 101000037
            },
            "2": {
                "1": 101000037,
                "2": {
                    "0": ""
                },
                "3": {
                    "88": "c6258a20"
                },
                "4": {
                    "0": 0
                }
            },
            "6": {
                "1": {
                    "1": 1,
                    "2": 101000037,
                    "3": {
                        "1": 3,
                        "2": 4106
                    },
                    "6": "PRESET 1"
                }
            },
            "11": 1
        }
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[SELECT PRESET] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[SELECT PRESET] Success{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}[SELECT PRESET] response: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[SELECT PRESET] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[SELECT PRESET] Exception: {e}{Style.RESET_ALL}")
        return None


# ---------- clan info (name, level, glory) ----------
def _pb_fields(data):
    """minimal protobuf reader: {field: [value, ...]}; varints -> int, length-delimited -> bytes."""
    out, p, n = {}, 0, len(data)
    while p < n:
        try:
            tag, p = _rd_varint(data, p)
            fn, wt = tag >> 3, tag & 7
            if wt == 0:
                v, p = _rd_varint(data, p)
            elif wt == 2:
                ln, p = _rd_varint(data, p)
                v = bytes(data[p:p + ln]); p += ln
            elif wt == 1:
                v = data[p:p + 8]; p += 8
            elif wt == 5:
                v = data[p:p + 4]; p += 4
            else:
                break
        except Exception:
            break
        out.setdefault(fn, []).append(v)
    return out

def _pb_int(f, k, d=0):
    v = f.get(k, [d])[0]
    return v if isinstance(v, int) else d

def _pb_str(f, k):
    v = f.get(k, [b""])[0]
    return v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)

CLAN_API_HOST = "https://clientbp.ppmainecoonghj.com"

async def get_clan_info(jwt_token, server_url, release_version, clan_id):
    """GetClanMainPageInfo + GetClanMembers -> clan dict (with members[], sorted by weekly glory) or None.
    Tries the known clan host first, then the account's own server_url."""
    payload = encrypt_aes(encode_protobuf({"1": int(clan_id), "2": 1}))
    hdrs_main = {
        "User-Agent": "UnityPlayer/2022.3.47f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "Accept": "*/*", "Accept-Encoding": "deflate, gzip",
        "Authorization": f"Bearer {jwt_token}",
        "Content-Type": "application/x-www-form-urlencoded",
        "X-GA": "v1 1", "X-GA-SV": str(int(time.time())),
        "ReleaseVersion": str(release_version or "OB55"),
        "X-Unity-Version": "2022.3.47f1",
    }
    hdrs_members = {**hdrs_main,
        "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "X-Unity-Version": "2018.4.12f1",
    }
    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

    info, members = {}, []
    hosts = [CLAN_API_HOST] + ([server_url] if server_url and server_url != CLAN_API_HOST else [])
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
            for host in hosts:
                if not info:
                    try:
                        async with sess.post(f"{host}/GetClanMainPageInfo", headers=hdrs_main, data=payload, ssl=ssl_ctx) as r:
                            if r.status == 200:
                                raw = await r.read()
                                if raw and len(raw) >= 10:
                                    g = _pb_fields(_pb_fields(raw).get(1, [b""])[0] or b"")
                                    if g:
                                        info = {
                                            "clan_id": _pb_int(g, 1, int(clan_id)) or int(clan_id),
                                            "name": _pb_str(g, 2), "leader_uid": _pb_int(g, 4),
                                            "region": _pb_str(g, 13), "level": _pb_int(g, 5),
                                            "capacity": _pb_int(g, 6), "member_count": _pb_int(g, 7),
                                            "honor_points": _pb_int(g, 39),
                                            "weekly_glory": _pb_int(g, 37), "total_glory": _pb_int(g, 36),
                                        }
                    except Exception as e:
                        print(f"{Fore.YELLOW}[CLAN-INFO] main page {host}: {e}{Style.RESET_ALL}", flush=True)
                if not members:
                    try:
                        async with sess.post(f"{host}/GetClanMembers", headers=hdrs_members, data=payload, ssl=ssl_ctx) as r:
                            if r.status == 200:
                                raw = await r.read()
                                if raw and len(raw) >= 10:
                                    for m in _pb_fields(raw).get(1, []):
                                        if not isinstance(m, (bytes, bytearray)):
                                            continue
                                        mf = _pb_fields(m)
                                        basic = _pb_fields(mf.get(1, [b""])[0] or b"")
                                        uid = _pb_int(basic, 1)
                                        if uid:
                                            members.append({
                                                "uid": uid, "nickname": _pb_str(basic, 3),
                                                "region": _pb_str(basic, 5), "level": _pb_int(basic, 6),
                                                "role": {3: "leader", 2: "co-leader"}.get(_pb_int(mf, 4, 1), "member"),
                                                "total_glory": _pb_int(mf, 10), "weekly_glory": _pb_int(mf, 11),
                                            })
                    except Exception as e:
                        print(f"{Fore.YELLOW}[CLAN-INFO] members {host}: {e}{Style.RESET_ALL}", flush=True)
                if info and members:
                    break
    except Exception as e:
        print(f"{Fore.RED}[CLAN-INFO] {e}{Style.RESET_ALL}", flush=True)
        return None
    if not info and not members:
        return None
    if not info:       # main page failed: keep the card alive with what the member list tells us
        info = {"clan_id": int(clan_id), "name": "", "leader_uid": 0, "region": "", "level": 0,
                "capacity": 0, "member_count": len(members), "honor_points": 0,
                "weekly_glory": sum(m["weekly_glory"] for m in members),
                "total_glory": sum(m["total_glory"] for m in members)}
    members.sort(key=lambda x: x["weekly_glory"], reverse=True)
    info["member_count"] = len(members) or info.get("member_count", 0)
    info["members"] = members
    return info


GUILD_CREDS = {}      # latest login creds of any bot -> lets guild info load even when a squad is stopped
GUILDS = {}           # guild_id(str) -> {"info": clan dict|None, "at": ts, "err": str}
GUILD_REFRESH_SEC = 120

async def refresh_guild(gid):
    gid = str(gid)
    c = GUILD_CREDS.get("c")
    ent = GUILDS.setdefault(gid, {"info": None, "at": 0, "err": ""})
    if not c:
        ent["err"] = "no bot logged in yet - start a squad once"
        return ent
    ci = await get_clan_info(c[0], c[1], c[2], gid)
    if ci:
        ci.pop("members", None)
        ent["info"], ent["at"], ent["err"] = ci, time.time(), ""
    else:
        ent["err"] = "clan info request failed"
    return ent

async def refresh_all_guilds():
    gids = {str(q.guild_id) for q in SQUADS.values()}
    for g in gids:
        try:
            await refresh_guild(g)
        except Exception as e:
            print(f"[GUILD] {g}: {e}", flush=True)

async def _guild_loop():
    while True:
        await refresh_all_guilds()
        # no bot logged in yet -> retry quickly instead of waiting a full interval
        await asyncio.sleep(GUILD_REFRESH_SEC if GUILD_CREDS.get("c") else 10)


async def request_join_clan(clan_id, jwt_token, server_url, release_version):
    try:
        url = f"{server_url}/RequestJoinClan"
        fields = {"1": int(clan_id), "2": 1}
        proto_bytes = encode_protobuf(fields)
        payload = encrypt_aes(proto_bytes)

        headers = {
            "Accept": "*/*",
            "Authorization": f"Bearer {jwt_token}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": str(release_version),
            "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1"
        }

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, headers=headers, data=payload, ssl=ssl_context) as response:
                content = await response.read()

                if response.status != 200:
                    print(f"{Fore.RED}[REQUEST JOIN CLAN] HTTP {response.status}{Style.RESET_ALL}")
                    return None

                decoded = decode_protobuf(content)
                print(f"{Fore.GREEN}[REQUEST JOIN CLAN] Success clan_id={clan_id}{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}[REQUEST JOIN CLAN] response: {json.dumps(decoded, indent=2, default=str)}{Style.RESET_ALL}")
                return decoded

    except asyncio.TimeoutError:
        print(f"{Fore.RED}[REQUEST JOIN CLAN] TimeoutError{Style.RESET_ALL}")
        return None
    except Exception as e:
        print(f"{Fore.RED}[REQUEST JOIN CLAN] Exception: {e}{Style.RESET_ALL}")
        return None


async def _auto_play(account_id, region, game_version, key, iv, writers, shared):
    """
    Match-in-match parallel loop (leader only — this task only runs for the leader):

      TCP gateway ready → team flow (exit+create team) → match start (leader)
      → match found → TCP gateway OFF (UDP match keeps running in background)
      → wait 2s → TCP gateway reconnect → team flow → match start → ... (loop)

    Every match's UDP session (_spawn_match in process_0300) runs as an independent
    background task, so multiple matches are in flight in parallel while this loop
    keeps cycling the TCP gateway every ~2s + search time.
    """
    leader_uid = shared["leader_uid"]
    cycle      = 0
    await asyncio.sleep(1)

    cycle_done = shared["cycle_done"].setdefault(account_id, asyncio.Event())

    while True:
        cycle += 1
        tag = f"{Fore.CYAN}[AUTO:{account_id}#{cycle}]{Style.RESET_ALL}"

        # ---- TCP gateway must be connected + authed before sending team packets ----
        try:
            await asyncio.wait_for(cycle_done.wait(), timeout=60)
        except asyncio.TimeoutError:
            print(f"{tag} {Fore.YELLOW}TCP gateway not ready in 60s, retrying...{Style.RESET_ALL}")
            await asyncio.sleep(2)
            continue

        cycle_done.clear()                # will be re-set only after next reconnect
        shared["all_joined"].clear()

        # ---- team flow: exit old team, create new team ----
        await send_packet(exit_team(account_id, key, iv), 'online',
                          chat_writer=writers.get('chat'), online_writer=writers.get('online'))
        await asyncio.sleep(0.5)

        print(f"{tag} Creating BR Rank team...")
        await send_packet(create_team_br_rank(region, game_version, key, iv), 'online',
                          chat_writer=writers.get('chat'), online_writer=writers.get('online'))
        await asyncio.sleep(2)

        # ---- invite guests, if this leader has any teammates configured ----
        others_guest = [u for u in shared["all_account_ids"] if u != leader_uid]
        for guest_uid in others_guest:
            real_id = shared["account_id_map"].get(guest_uid)
            if not real_id:
                print(f"{tag} {Fore.RED}No real id for {guest_uid}, skip{Style.RESET_ALL}")
                continue
            await send_packet(invite_player_in_team(real_id, key, iv), 'online',
                              chat_writer=writers.get('chat'), online_writer=writers.get('online'))
            await asyncio.sleep(0.3)

        if others_guest:
            try:
                await asyncio.wait_for(shared["all_joined"].wait(), timeout=30)
                print(f"{tag} {Fore.GREEN}All joined, starting{Style.RESET_ALL}")
            except asyncio.TimeoutError:
                print(f"{tag} {Fore.YELLOW}30s timeout, starting anyway{Style.RESET_ALL}")

        # ---- match start (leader only — this coroutine only ever runs for the leader) ----
        print(f"{tag} Starting match (leader)...")
        await send_packet(start_game(account_id, key, iv), 'online',
                          chat_writer=writers.get('chat'), online_writer=writers.get('online'))

        # ---- wait for: match found -> TCP gateway OFF -> 2s -> TCP gateway reconnect ----
        #      (UDP match keeps running in the background the whole time, in parallel
        #       with every other match already spawned from earlier cycles.)
        try:
            await asyncio.wait_for(cycle_done.wait(), timeout=90)
            print(f"{tag} {Fore.GREEN}TCP gateway reconnected -> next cycle (match running in background){Style.RESET_ALL}")
        except asyncio.TimeoutError:
            print(f"{tag} {Fore.YELLOW}No match/reconnect in 90s, retrying anyway{Style.RESET_ALL}")

        await asyncio.sleep(0.2)


async def run_account(guest_uid, guest_password,
                      game_version, release_version, login_url,
                      gop_url_1, vercfg_sign, field_106,
                      shared):

    print(f"{Fore.CYAN}[ACCOUNT:{guest_uid}] Starting...{Style.RESET_ALL}")

    access_token, open_id, platform = await token_grant(
        guest_uid, guest_password, gop_url_1, game_version)
    if not access_token:
        print(f"{Fore.RED}[ACCOUNT:{guest_uid}] Token grant failed!{Style.RESET_ALL}")
        return

    major_login_payload, login_data_payload = await get_payload(
        access_token, open_id, platform, game_version, field_106, vercfg_sign)

    major_login_response = await major_login(major_login_payload, login_url, release_version)
    if not major_login_response:
        print(f"{Fore.RED}[ACCOUNT:{guest_uid}] MajorLogin failed!{Style.RESET_ALL}")
        return

    account_id     = major_login_response.get(1)
    shared["account_id_map"][guest_uid] = account_id
    shared["account_id_map"][guest_uid] = account_id
    shared["cycle_done"].setdefault(account_id, asyncio.Event())
    region         = major_login_response.get(2)
    jwt_token      = major_login_response.get(8)
    server_url     = major_login_response.get(10)
    stronghold_raw = major_login_response.get(16, "")
    timestamp      = major_login_response.get(21)
    key            = major_login_response.get(22)
    iv             = major_login_response.get(23)

    print(f"{Fore.GREEN}[ACCOUNT:{guest_uid}] account_id={account_id} region={region}{Style.RESET_ALL}")

    shared.setdefault("creds", {})[guest_uid] = (jwt_token, server_url, release_version)
    GUILD_CREDS["c"] = (jwt_token, server_url, release_version, time.time())
    await change_bio(bio_text, account_id, jwt_token, server_url, release_version)
    await choose_emote(default_emote_id, account_id, jwt_token, server_url, release_version)
    await give_account_newbie_roles(jwt_token, server_url, release_version)
    await claim_avatar_proficiency_award(jwt_token, server_url, release_version)
    await choose_head_pic(jwt_token, server_url, release_version)
    await select_preset_loadout(jwt_token, server_url, release_version)
    await request_join_clan(shared.get("clan_id", target_clan_id), jwt_token, server_url, release_version)

    login_data_response = await get_login_data(login_data_payload, jwt_token, server_url, release_version)
    if not login_data_response:
        print(f"{Fore.RED}[ACCOUNT:{guest_uid}] GetLoginData failed!{Style.RESET_ALL}")
        return

    chat_server   = login_data_response.get(32)
    online_server = login_data_response.get(14)
    nickname      = login_data_response.get(4)

    print(f"{Fore.GREEN}[ACCOUNT:{guest_uid}] nickname={nickname} chat={chat_server} online={online_server}{Style.RESET_ALL}")

    chat_ip,   chat_port   = chat_server.split(":")
    online_ip, online_port = online_server.split(":")

    auth_chat   = bytes.fromhex(build_auth_packet(account_id, jwt_token, timestamp, key, iv, 'chat'))
    auth_online = bytes.fromhex(build_auth_packet(account_id, jwt_token, timestamp, key, iv, 'online'))

    writers     = {'chat': None, 'online': None}
    ready_event = asyncio.Event()

    is_leader = (guest_uid == shared["leader_uid"])

    chat_task = asyncio.create_task(tcp_chat(
        chat_ip, chat_port, auth_chat, key, iv, ready_event,
        account_id, region, game_version, release_version,
        server_url, jwt_token, writers
    ))
    await ready_event.wait()
    online_task = asyncio.create_task(tcp_online(
        online_ip, online_port, auth_online, key, iv,
        account_id, region, game_version, release_version,
        server_url, jwt_token, stronghold_raw, writers, shared
    ))

    if is_leader:
        asyncio.create_task(_auto_play(
            account_id, region, game_version, key, iv, writers, shared
        ))

    print(f"{Fore.GREEN}[ACCOUNT:{guest_uid}] LIVE!{Style.RESET_ALL}")
    await asyncio.gather(chat_task, online_task)


# =====================================================================
#  SQUAD MANAGER + WEB CONTROL PANEL
#  (everything below is only orchestration: game logic / packets above
#   are untouched; each squad = its own `shared` dict + its own file)
# =====================================================================
ON_RAILWAY         = bool(os.environ.get("RAILWAY_ENVIRONMENT") or os.environ.get("RAILWAY_PROJECT_ID"))
# persistent folder: set ZONE_DATA_DIR (or attach a Railway Volume - its mount path is picked up
# automatically). Without a volume Railway wipes files on every deploy.
DATA_DIR            = (os.environ.get("ZONE_DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")
                       or os.path.dirname(os.path.abspath(__file__)))
SQUADS_DIR          = os.path.join(DATA_DIR, "squads")   # one json file per squad
GEN_API_URL         = os.environ.get("GEN_API_URL") or "http://45.156.84.53:5000/mehedi"
GEN_REGION          = "bd"
ACCOUNTS_PER_SQUAD  = 4                              # gen=4 -> leader + 3 guests
WEB_HOST            = os.environ.get("ZONE_HOST", "0.0.0.0")      # 127.0.0.1 = only reachable from the VPS itself
WEB_PORT            = int(os.environ.get("ZONE_PORT") or os.environ.get("PORT") or "8080")   # Railway sets $PORT
WEB_TOKEN           = os.environ.get("ZONE_TOKEN", "")   # optional panel password
WEB_CERT            = os.environ.get("ZONE_CERT", "")    # optional: https straight from this script
WEB_KEY             = os.environ.get("ZONE_KEY", "")
SQUAD_RELOGIN_AFTER = 6 * 60 * 60                    # same 6h re-login as the old runner
LOG_KEEP            = 800
HERE                = os.path.dirname(os.path.abspath(__file__))

squad_ctx = contextvars.ContextVar("zone_squad", default=None)
_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_LONG = re.compile(r"[A-Za-z0-9_\-\.=+/]{60,}")      # mask jwt/keys in panel logs
_RE_MATCH_FOUND = re.compile(r"\[MATCH:(\d+)\] MATCH FOUND")
_RE_ACC_EVENT   = re.compile(r"\[ACCOUNT:(\d+)\] (LIVE!|Token grant failed|MajorLogin failed|GetLoginData failed)")


class _Tee:
    """stdout wrapper: console output unchanged + copy of every line into the
    log of the squad that printed it (squad is found through a contextvar)."""
    def __init__(self, real):
        self.real = real

    def write(self, s):
        try:
            self.real.write(s)
        except Exception:
            pass
        sq = squad_ctx.get()
        if sq is not None and s:
            sq.feed(s)
        return len(s)

    def flush(self):
        try:
            self.real.flush()
        except Exception:
            pass

    def __getattr__(self, name):
        return getattr(self.real, name)


def _install_task_factory(loop):
    """every task created inside a squad is remembered, so Stop can cancel
    the whole squad (accounts, TCP loops, parallel UDP matches) cleanly."""
    def factory(lp, coro, **kw):
        t = asyncio.Task(coro, loop=lp, **kw)
        sq = squad_ctx.get()
        if sq is not None:
            sq.tasks.add(t)
            t.add_done_callback(sq.tasks.discard)
        return t
    loop.set_task_factory(factory)


class Squad:
    def __init__(self, data, path):
        self.path       = path
        self.id         = data["squad_id"]
        self.guild_id   = int(data["guild_id"])
        self.region     = data.get("region", "BD")
        self.created    = data.get("created", time.time())
        self.accounts   = list(data.get("accounts", []))
        self.auto_start = bool(data.get("auto_start", False))
        self.generating = False
        self.error      = ""
        self.task       = None
        self.tasks      = set()
        self.logs       = collections.deque(maxlen=LOG_KEEP)
        self.seq        = 0
        self._buf       = ""
        self.restarts   = 0
        self.started_at = 0.0
        self.phase      = "stopped"
        self._reset_stats()

    # ---------- persistence ----------
    def to_file(self):
        return {
            "squad_id": self.id, "guild_id": self.guild_id, "region": self.region,
            "created": self.created, "auto_start": self.auto_start,
            "accounts": self.accounts,
        }

    def save(self):
        os.makedirs(SQUADS_DIR, exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.to_file(), f, indent=2, ensure_ascii=False)
        os.replace(tmp, self.path)

    # ---------- logs / stats ----------
    def _reset_stats(self):
        self.matches    = 0      # matches found by the leader (= squad matches)
        self.udp_found  = 0      # UDP sessions started (every account)
        self.udp_ended  = 0
        self.cycles     = 0      # team-flow cycles
        self.acc_state  = {}     # uid -> live / failed
        self.clan       = None   # latest clan info + bot glory (see _clan_loop)
        self.glory_base = {}     # bot uid -> total glory when first seen this run

    @property
    def leader_real_id(self):
        try:
            return int(self.accounts[0].get("account_id"))
        except Exception:
            return None

    async def _clan_loop(self, shared):
        """every 2 min (or on manual refresh): read the clan page, add up the glory of this squad's bots."""
        self.clan_kick = asyncio.Event()
        while True:
            try:
                creds = shared.get("creds", {}).get(shared["leader_uid"])
                bots = {int(v) for v in shared["account_id_map"].values() if v}
                if creds and bots:
                    ci = await get_clan_info(creds[0], creds[1], creds[2], self.guild_id)
                    if ci:
                        rows = []
                        for m in ci.pop("members"):
                            if m["uid"] in bots:
                                base = self.glory_base.setdefault(m["uid"], m["total_glory"])
                                m["gained"] = max(0, m["total_glory"] - base)
                                rows.append(m)
                        ci["bots"] = rows
                        ci["has_bot"] = bool(rows)
                        ci["bot_count"] = len(rows)
                        ci["bots_weekly"] = sum(m["weekly_glory"] for m in rows)
                        ci["bots_total"] = sum(m["total_glory"] for m in rows)
                        ci["bots_gained"] = sum(m["gained"] for m in rows)
                        ci["updated"] = time.time()
                        self.clan = ci
                        print(f"[CLAN] {ci.get('name')} | lvl {ci.get('level')} | bots {len(rows)} | "
                              f"gained {ci['bots_gained']:,} | weekly {ci['bots_weekly']:,}", flush=True)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"[CLAN] error: {e}", flush=True)
            try:
                await asyncio.wait_for(self.clan_kick.wait(), GUILD_REFRESH_SEC)
            except asyncio.TimeoutError:
                pass
            self.clan_kick.clear()

    def feed(self, s):
        self._buf += s
        while "\n" in self._buf:
            line, self._buf = self._buf.split("\n", 1)
            line = _ANSI.sub("", line).rstrip("\r")
            if line.strip():
                self._on_line(line)

    def log(self, msg):
        self.feed(msg + "\n")

    def _on_line(self, line):
        self.seq += 1
        shown = _LONG.sub(lambda m: m.group(0)[:10] + "…", line)[:400]
        self.logs.append((self.seq, time.strftime("%H:%M:%S"), shown))
        m = _RE_MATCH_FOUND.search(line)
        if m:
            self.udp_found += 1
            if self.leader_real_id and int(m.group(1)) == self.leader_real_id:
                self.matches += 1
            return
        if "UDP match ended" in line:
            self.udp_ended += 1
            return
        if "Creating BR Rank team" in line:
            self.cycles += 1
            return
        m = _RE_ACC_EVENT.search(line)
        if m:
            self.acc_state[int(m.group(1))] = "live" if m.group(2) == "LIVE!" else "failed"

    def logs_since(self, since):
        return [{"n": n, "t": t, "m": m} for (n, t, m) in list(self.logs) if n > since]

    # ---------- status ----------
    @property
    def alive(self):
        return self.task is not None and not self.task.done()

    @property
    def status(self):
        if self.generating:
            return "generating"
        if not self.alive:
            return "error" if self.error and self.phase == "error" else "stopped"
        return self.phase

    def summary(self):
        accs = []
        for a in self.accounts:
            uid = int(a["uid"])
            accs.append({
                "uid": uid, "nickname": a.get("nickname") or "",
                "account_id": a.get("account_id"),
                "state": self.acc_state.get(uid, "idle" if not self.alive else "login"),
            })
        return {
            "id": self.id, "guild_id": self.guild_id, "status": self.status,
            "error": self.error, "accounts": accs,
            "matches": self.matches,
            "udp_active": max(0, self.udp_found - self.udp_ended),
            "udp_total": self.udp_found, "cycles": self.cycles,
            "restarts": self.restarts,
            "uptime": int(time.time() - self.started_at) if (self.alive and self.started_at) else 0,
            "log_seq": self.seq, "created": self.created,
            "clan": self.clan,
        }

    # ---------- run control ----------
    def start(self):
        if self.alive or self.generating:
            return False
        if not self.accounts:
            self.error, self.phase = "no accounts in this squad", "error"
            return False
        self.error = ""
        self.auto_start = True
        self.save()
        tok = squad_ctx.set(self)            # tasks created now belong to this squad
        try:
            self.task = asyncio.create_task(self._supervise())
        finally:
            squad_ctx.reset(tok)
        return True

    async def stop(self):
        self.auto_start = False
        try:
            self.save()
        except Exception:
            pass
        pending = [t for t in list(self.tasks) if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.wait(pending, timeout=8)
        self.task = None
        self.phase = "stopped"
        self.log("[PANEL] squad stopped")

    def _kill_children(self):
        me = asyncio.current_task()
        for t in list(self.tasks):
            if t is not me and not t.done():
                t.cancel()

    async def _supervise(self):
        """keeps the squad alive: re-login every 6h (jwt expiry, like the old
        runner) and on crashes, with backoff. Game flow itself is unchanged."""
        backoff = 5
        self.log(f"[PANEL] squad {self.id} starting | guild {self.guild_id} | {len(self.accounts)} account(s)")
        while True:
            t0 = time.time()
            try:
                self.phase = "starting"
                await asyncio.wait_for(self._once(), timeout=SQUAD_RELOGIN_AFTER)
                self.log("[PANEL] all accounts ended")
            except asyncio.TimeoutError:
                self.log("[PANEL] 6h reached - re-login")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.error = str(e)
                self.log(f"[PANEL] error: {e}")
            self._kill_children()
            self.restarts += 1
            self.phase = "restarting"
            if time.time() - t0 > 120:
                backoff = 5
            self.log(f"[PANEL] restarting in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def _once(self):
        ver = await get_versions()
        if not ver:
            raise RuntimeError("version fetch (update) failed")
        gv, rv, lu, g1, g2, vs, f106 = ver
        accounts = [(int(a["uid"]), str(a["password"])) for a in self.accounts]
        self._reset_stats()
        shared = {
            "all_account_ids": [uid for uid, _ in accounts],
            "leader_uid":      accounts[0][0],
            "online_events":   {},
            "all_joined":      asyncio.Event(),
            "account_id_map":  {},
            "cycle_done":      {},
            "clan_id":         self.guild_id,       # per-squad guild
        }
        tasks = [
            asyncio.create_task(run_account(uid, pwd, gv, rv, lu, g1, vs, f106, shared))
            for uid, pwd in accounts
        ]
        self.glory_base = {}
        if getattr(self, "_clan_task", None) and not self._clan_task.done():
            self._clan_task.cancel()
        self._clan_task = asyncio.create_task(self._clan_loop(shared))
        self.tasks.add(self._clan_task)
        self.phase = "running"
        self.started_at = time.time()
        print(f"[PANEL] running {len(tasks)} account(s) simultaneously | leader uid={accounts[0][0]} | guild={self.guild_id}")
        await asyncio.gather(*tasks)


# ---------- shared helpers ----------
SQUADS = {}                                  # squad_id -> Squad
_ver_cache = {"t": 0.0, "v": None}
_ver_lock = None
_gen_lock = None


async def get_versions():
    """update() once, reuse for all squads for 20 min."""
    global _ver_lock
    if _ver_lock is None:
        _ver_lock = asyncio.Lock()
    async with _ver_lock:
        if _ver_cache["v"] and time.time() - _ver_cache["t"] < 1200:
            return _ver_cache["v"]
        r = await update()
        if r and r[0] and r[2] and r[3]:
            _ver_cache["v"], _ver_cache["t"] = r, time.time()
            return r
        return _ver_cache["v"]               # stale copy if available, else None


async def gen_accounts(count, log):
    """gen API -> `count` fresh guest accounts (retries for missing ones)."""
    got, seen, attempts = [], set(), 0
    timeout = aiohttp.ClientTimeout(total=120)       # render cold start can be slow
    async with aiohttp.ClientSession(timeout=timeout) as s:
        while len(got) < count and attempts < 4:
            attempts += 1
            need = count - len(got)
            url = f"{GEN_API_URL}?region={GEN_REGION}&gen={need}"
            try:
                async with s.get(url) as r:
                    data = await r.json(content_type=None)
            except Exception as e:
                log(f"[GEN] attempt {attempts} failed: {e}")
                await asyncio.sleep(3)
                continue
            added = 0
            for a in (data.get("accounts") or []):
                try:
                    uid = int(a["uid"])
                    if uid in seen or not a.get("password"):
                        continue
                    seen.add(uid)
                    got.append({
                        "uid": uid, "password": str(a["password"]),
                        "account_id": int(a["account_id"]) if a.get("account_id") else None,
                        "nickname": a.get("nickname") or "",
                        "region": a.get("region") or "BD",
                    })
                    added += 1
                except Exception:
                    continue
            log(f"[GEN] attempt {attempts}: +{added} ({len(got)}/{count})")
    return got


def _new_squad(guild_id):
    os.makedirs(SQUADS_DIR, exist_ok=True)
    n = 1
    while os.path.exists(os.path.join(SQUADS_DIR, f"{guild_id}_{n}.json")) or f"{guild_id}_{n}" in SQUADS:
        n += 1
    sid = f"{guild_id}_{n}"
    sq = Squad({"squad_id": sid, "guild_id": guild_id, "created": time.time(), "accounts": []},
               os.path.join(SQUADS_DIR, f"{sid}.json"))
    sq.save()
    SQUADS[sid] = sq
    return sq


async def _generate_for(sq, per_squad, start_now):
    global _gen_lock
    if _gen_lock is None:
        _gen_lock = asyncio.Lock()
    sq.generating = True
    try:
        async with _gen_lock:
            sq.log(f"[GEN] requesting {per_squad} account(s) from gen API...")
            accs = await gen_accounts(per_squad, sq.log)
        if not accs:
            sq.error, sq.phase = "gen API returned no accounts", "error"
            sq.log("[GEN] failed - no accounts")
            return
        sq.accounts = accs
        sq.save()
        sq.log(f"[GEN] {len(accs)} account(s) saved -> {sq.path}")
    except Exception as e:
        sq.error, sq.phase = f"gen error: {e}", "error"
        return
    finally:
        sq.generating = False
    if start_now:
        sq.start()


def load_squads():
    if not os.path.isdir(SQUADS_DIR):
        return
    for fn in sorted(os.listdir(SQUADS_DIR)):
        if not fn.endswith(".json"):
            continue
        p = os.path.join(SQUADS_DIR, fn)
        try:
            with open(p, "r", encoding="utf-8") as f:
                d = json.load(f)
            d.setdefault("squad_id", fn[:-5])
            sq = Squad(d, p)
            SQUADS[sq.id] = sq
        except Exception as e:
            print(f"[SQUADS] cannot load {fn}: {e}")
    print(f"[SQUADS] loaded {len(SQUADS)} squad(s) from {SQUADS_DIR}")


# ---------- web api ----------
def _ok(data=None, status=200):
    return web.json_response({"ok": True, **(data or {})}, status=status)


def _err(msg, status=400):
    return web.json_response({"ok": False, "error": msg}, status=status)


def _get(request):
    return SQUADS.get(request.match_info.get("id", ""))


@web.middleware
async def _auth(request, handler):
    if WEB_TOKEN and request.path.startswith("/api/"):
        if not hmac.compare_digest(request.headers.get("X-Token", ""), WEB_TOKEN):
            return _err("unauthorized", 401)
    return await handler(request)


_NOCACHE = {"Cache-Control": "no-cache, no-store, must-revalidate"}


async def h_index(request):
    p = os.path.join(HERE, "index.html")
    if not os.path.exists(p):
        return web.Response(text="index.html not found next to zone_1.py", status=404)
    return web.FileResponse(p, headers=_NOCACHE)


# ---------- PWA: manifest, service worker, icons ----------
_MANIFEST = {
    "name": "Zone Squad Control", "short_name": "Zone",
    "description": "Squad manager control panel",
    "id": "/", "start_url": "/", "scope": "/",
    "display": "standalone", "orientation": "any",
    "background_color": "#0e1116", "theme_color": "#0e1116",
    "icons": [
        {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
        {"src": "/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
    ],
}

# app shell only; /api/* is never cached (live data). Network first, so a new
# index.html always wins; the cached copy is only the offline fallback.
_SW_JS = """\
const CACHE = 'zone-shell-v1';
const SHELL = ['/', '/manifest.webmanifest', '/icon-192.png', '/icon-512.png'];
self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(SHELL)).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys()
    .then(ks => Promise.all(ks.filter(k => k !== CACHE).map(k => caches.delete(k))))
    .then(() => self.clients.claim()));
});
self.addEventListener('fetch', e => {
  const r = e.request, u = new URL(r.url);
  if (r.method !== 'GET' || u.origin !== location.origin || u.pathname.startsWith('/api/')) return;
  e.respondWith(fetch(r).then(res => {
    if (res.ok) { const cp = res.clone(); caches.open(CACHE).then(c => c.put(r, cp)); }
    return res;
  }).catch(() => caches.match(r).then(m => m || caches.match('/'))));
});
"""

_ICON_CACHE = {}


def _png(size, maskable=False):
    """Z-on-dark icon, rendered with 3x3 supersampling, written as a PNG
    with zlib only (no Pillow needed on the VPS)."""
    import zlib
    key = (size, maskable)
    if key in _ICON_CACHE:
        return _ICON_CACHE[key]
    disk = os.path.join(HERE, "pwa_cache", "icon-%d%s.png" % (size, "m" if maskable else ""))
    try:                                         # rendered once, then read from disk
        with open(disk, "rb") as fh:
            _ICON_CACHE[key] = fh.read()
            return _ICON_CACHE[key]
    except OSError:
        pass
    bg, fg, ring = (14, 17, 22), (63, 185, 80), (46, 160, 67)
    pad = 0.20 if maskable else 0.08            # maskable keeps content in the safe zone
    lo, hi = pad + 0.20 * (1 - 2 * pad), 1 - pad - 0.20 * (1 - 2 * pad)
    th = 0.085 * (1 - 2 * pad)

    def dseg(px, py, ax, ay, bx, by):
        dx, dy = bx - ax, by - ay
        t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)))
        return math.hypot(px - (ax + t * dx), py - (ay + t * dy))

    def px_at(x, y):
        u, v = x / size, y / size
        r = 0.18 if not maskable else 0.0
        # rounded-square mask (transparent corners) for the non-maskable icon
        cx, cy = min(u, 1 - u), min(v, 1 - v)
        if r and cx < r and cy < r and math.hypot(r - cx, r - cy) > r:
            return None
        d = min(dseg(u, v, lo, lo, hi, lo), dseg(u, v, hi, lo, lo, hi), dseg(u, v, lo, hi, hi, hi))
        if d <= th:
            return fg
        if abs(math.hypot(u - .5, v - .5) - (0.5 - pad * 0.55)) < 0.012 and not maskable:
            return ring
        return bg

    rows = []
    for y in range(size):
        row = bytearray([0])
        for x in range(size):
            acc = [0, 0, 0, 0]
            for sy in range(2):
                for sx in range(2):
                    c = px_at(x + (sx + .5) / 2, y + (sy + .5) / 2)
                    if c is None:
                        continue
                    acc[0] += c[0]; acc[1] += c[1]; acc[2] += c[2]; acc[3] += 1
            n = acc[3]
            row += bytes((acc[0] // n, acc[1] // n, acc[2] // n, int(255 * n / 4))) if n else b"\0\0\0\0"
        rows.append(bytes(row))
    raw = zlib.compress(b"".join(rows), 9)

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)
    out = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
           + chunk(b"IDAT", raw) + chunk(b"IEND", b""))
    _ICON_CACHE[key] = out
    try:
        os.makedirs(os.path.dirname(disk), exist_ok=True)
        with open(disk, "wb") as fh:
            fh.write(out)
    except OSError:
        pass
    return out


async def h_manifest(request):
    return web.Response(text=json.dumps(_MANIFEST), content_type="application/manifest+json",
                        headers=_NOCACHE)


async def h_sw(request):
    # must be served from "/" so the worker controls the whole panel
    return web.Response(text=_SW_JS, content_type="application/javascript",
                        headers={**_NOCACHE, "Service-Worker-Allowed": "/"})


def _icon_handler(size, maskable=False):
    async def h(request):
        loop = asyncio.get_running_loop()
        data = await loop.run_in_executor(None, _png, size, maskable)
        return web.Response(body=data, content_type="image/png",
                            headers={"Cache-Control": "public, max-age=86400"})
    return h


async def h_health(request):
    return web.Response(text="ok")


async def h_list(request):
    items = sorted(SQUADS.values(), key=lambda q: q.created)
    return _ok({"squads": [q.summary() for q in items], "server_time": time.time()})


async def h_create(request):
    try:
        b = await request.json()
    except Exception:
        return _err("invalid json")
    gid = str(b.get("guild_id", "")).strip()
    if not gid.isdigit():
        return _err("guild_id must be numbers only")
    n_squads = max(1, min(20, int(b.get("squads", 1) or 1)))
    per = max(1, min(ACCOUNTS_PER_SQUAD, int(b.get("per_squad", ACCOUNTS_PER_SQUAD) or ACCOUNTS_PER_SQUAD)))
    start_now = bool(b.get("start", True))
    created = []
    for _ in range(n_squads):
        sq = _new_squad(int(gid))
        created.append(sq.id)
        asyncio.create_task(_generate_for(sq, per, start_now))
    return _ok({"created": created})


async def h_import(request):
    """existing accounts: [{uid,password}] -> new squad file"""
    try:
        b = await request.json()
    except Exception:
        return _err("invalid json")
    gid = str(b.get("guild_id", "")).strip()
    if not gid.isdigit():
        return _err("guild_id must be numbers only")
    accs = []
    for a in (b.get("accounts") or [])[:ACCOUNTS_PER_SQUAD]:
        try:
            accs.append({"uid": int(a["uid"]), "password": str(a["password"]),
                         "account_id": a.get("account_id"), "nickname": a.get("nickname", "")})
        except Exception:
            continue
    if not accs:
        return _err("no valid accounts (format uid:password)")
    sq = _new_squad(int(gid))
    sq.accounts = accs
    sq.save()
    if b.get("start", True):
        sq.start()
    return _ok({"created": [sq.id]})


async def h_start(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    return _ok({"started": sq.start()})


async def h_stop(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    await sq.stop()
    return _ok()


async def h_guilds(request):
    return _ok({"guilds": GUILDS, "server_time": time.time(), "every": GUILD_REFRESH_SEC})


async def h_guilds_refresh(request):
    await refresh_all_guilds()
    for q in SQUADS.values():
        k = getattr(q, "clan_kick", None)
        if k:
            k.set()
    return _ok({"guilds": GUILDS, "server_time": time.time()})


async def h_restart(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    await sq.stop()
    sq.restarts = 0
    return _ok({"started": sq.start()})


async def h_delete(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    await sq.stop()
    SQUADS.pop(sq.id, None)
    try:
        os.remove(sq.path)
    except Exception:
        pass
    return _ok()


async def h_guild(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    try:
        b = await request.json()
    except Exception:
        return _err("invalid json")
    gid = str(b.get("guild_id", "")).strip()
    if not gid.isdigit():
        return _err("guild_id must be numbers only")
    was_running = sq.alive
    if was_running:
        await sq.stop()
    sq.guild_id = int(gid)
    sq.save()
    if was_running:
        sq.start()
    return _ok({"restarted": was_running})


async def h_logs(request):
    sq = _get(request)
    if not sq:
        return _err("squad not found", 404)
    try:
        since = int(request.query.get("since", "0"))
    except Exception:
        since = 0
    return _ok({"lines": sq.logs_since(since), "seq": sq.seq})


# ---------- web-editable settings (existing config globals, saved in settings.json) ----------
SETTINGS_FILE = os.path.join(DATA_DIR, "settings.json")


def get_settings():
    return {
        "bio_text": bio_text,
        "default_emote_id": default_emote_id,
        "admin_uids": list(admin_uids),
        "accept_all_team_invite": bool(accept_all_team_invite),
        "auto_accept_friend": bool(auto_accept_friend),
        "gen_region": GEN_REGION,
    }


def apply_settings(d, save=True):
    g = globals()
    if "bio_text" in d:
        g["bio_text"] = str(d["bio_text"])
    if "default_emote_id" in d:
        g["default_emote_id"] = int(d["default_emote_id"])
    if "admin_uids" in d:
        raw = d["admin_uids"]
        if isinstance(raw, str):
            raw = re.split(r"[\s,;]+", raw.strip())
        g["admin_uids"] = [int(x) for x in raw if str(x).strip()]
    if "accept_all_team_invite" in d:
        g["accept_all_team_invite"] = bool(d["accept_all_team_invite"])
    if "auto_accept_friend" in d:
        g["auto_accept_friend"] = bool(d["auto_accept_friend"])
    if "gen_region" in d:
        r = str(d["gen_region"]).strip().lower()
        if not re.fullmatch(r"[a-z]{2,4}", r):
            raise ValueError("gen_region must be like bd")
        g["GEN_REGION"] = r
    if save:
        with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(get_settings(), f, indent=2, ensure_ascii=False)


def load_settings():
    if os.path.exists(SETTINGS_FILE):
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                apply_settings(json.load(f), save=False)
            print("[SETTINGS] loaded settings.json")
        except Exception as e:
            print(f"[SETTINGS] cannot load settings.json: {e}")


async def h_settings_get(request):
    return _ok({"settings": get_settings()})


async def h_settings_set(request):
    try:
        b = await request.json()
        apply_settings(b)
    except Exception as e:
        return _err(f"invalid settings: {e}")
    return _ok({"settings": get_settings()})


async def h_start_all(request):
    n = 0
    for sq in list(SQUADS.values()):
        if sq.start():
            n += 1
            await asyncio.sleep(0.5)
    return _ok({"started": n})


async def h_stop_all(request):
    await asyncio.gather(*[q.stop() for q in list(SQUADS.values()) if q.alive])
    return _ok()


def build_app():
    app = web.Application(middlewares=[_auth])
    app.router.add_get("/", h_index)
    app.router.add_get("/index.html", h_index)
    app.router.add_get("/manifest.webmanifest", h_manifest)
    app.router.add_get("/manifest.json", h_manifest)
    app.router.add_get("/sw.js", h_sw)
    app.router.add_get("/icon-192.png", _icon_handler(192))
    app.router.add_get("/icon-512.png", _icon_handler(512))
    app.router.add_get("/icon-maskable-512.png", _icon_handler(512, True))
    app.router.add_get("/apple-touch-icon.png", _icon_handler(180))
    app.router.add_get("/favicon.ico", _icon_handler(64))
    app.router.add_get("/health", h_health)
    app.router.add_get("/api/squads", h_list)
    app.router.add_get("/api/guilds", h_guilds)
    app.router.add_post("/api/guilds/refresh", h_guilds_refresh)
    app.router.add_get("/api/settings", h_settings_get)
    app.router.add_post("/api/settings", h_settings_set)
    app.router.add_post("/api/squads", h_create)
    app.router.add_post("/api/squads/import", h_import)
    app.router.add_post("/api/squads/start_all", h_start_all)
    app.router.add_post("/api/squads/stop_all", h_stop_all)
    app.router.add_post("/api/squads/{id}/start", h_start)
    app.router.add_post("/api/squads/{id}/stop", h_stop)
    app.router.add_post("/api/squads/{id}/restart", h_restart)
    app.router.add_post("/api/squads/{id}/guild", h_guild)
    app.router.add_get("/api/squads/{id}/logs", h_logs)
    app.router.add_delete("/api/squads/{id}", h_delete)
    return app


def _guess_public_ip():
    """best effort address to print: the interface the VPS uses to reach the internet"""
    try:
        so = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        so.connect(("8.8.8.8", 80))
        ip = so.getsockname()[0]
        so.close()
        return ip
    except Exception:
        return "<vps-ip>"


# ---------- entry ----------
def _railway_token():
    """public Railway url + no password = anyone controls the squads -> make one"""
    p = os.path.join(DATA_DIR, ".zone_token")
    try:
        with open(p, "r", encoding="utf-8") as f:
            t = f.read().strip()
        if t:
            return t
    except OSError:
        pass
    t = uuid.uuid4().hex
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(p, "w", encoding="utf-8") as f:
            f.write(t)
    except OSError:
        pass
    return t


async def manager_main(args):
    global WEB_TOKEN
    loop = asyncio.get_running_loop()
    stop_evt = asyncio.Event()

    def _on_exc(lp, ctx):                    # a stray task error must never take the panel down
        print(f"{Fore.RED}[RUNNER] background error: {ctx.get('message')} "
              f"{ctx.get('exception') or ''}{Style.RESET_ALL}")
    loop.set_exception_handler(_on_exc)
    for sig_name in ("SIGTERM", "SIGINT"):   # Railway sends SIGTERM on every redeploy/restart
        try:
            import signal
            loop.add_signal_handler(getattr(signal, sig_name), stop_evt.set)
        except (NotImplementedError, ValueError, RuntimeError, AttributeError):
            pass
    if ON_RAILWAY and not WEB_TOKEN:
        WEB_TOKEN = _railway_token()
        print(f"{Fore.YELLOW}[WEB] panel password (X-Token prompt): {WEB_TOKEN}   "
              f"(set ZONE_TOKEN in Railway Variables to choose your own){Style.RESET_ALL}")
    _install_task_factory(loop)
    if not isinstance(sys.stdout, _Tee):
        sys.stdout = _Tee(sys.stdout)

    os.makedirs(SQUADS_DIR, exist_ok=True)
    load_settings()
    load_squads()

    runner = web.AppRunner(build_app())
    await runner.setup()
    ssl_ctx = None
    if args.cert and args.key:
        try:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.load_cert_chain(args.cert, args.key)
        except Exception as e:
            print(f"{Fore.RED}[WEB] cannot load TLS cert/key: {e}{Style.RESET_ALL}")
            sys.exit(1)
    try:
        await web.TCPSite(runner, args.host, args.port, ssl_context=ssl_ctx).start()
    except OSError as e:
        print(f"{Fore.RED}[WEB] cannot listen on {args.host}:{args.port} -> {e}{Style.RESET_ALL}")
        sys.exit(1)
    scheme = "https" if (ssl_ctx or ON_RAILWAY) else "http"
    pub = _guess_public_ip() if args.host in ("0.0.0.0", "::") else args.host
    if ON_RAILWAY:
        pub = os.environ.get("RAILWAY_PUBLIC_DOMAIN") or pub
    print(f"{Fore.GREEN}[WEB] listening on {args.host}:{args.port}{Style.RESET_ALL}")
    _url = f"{scheme}://{pub}" if ON_RAILWAY else f"{scheme}://{pub}:{args.port}"
    print(f"{Fore.GREEN}[WEB] control panel: {_url}{Style.RESET_ALL}"
          + (f"  (token required: ZONE_TOKEN)" if WEB_TOKEN else ""))
    if args.host not in ("127.0.0.1", "localhost", "::1"):
        if not WEB_TOKEN and not ON_RAILWAY:
            print(f"{Fore.YELLOW}[WEB] WARNING: panel is open to the internet WITHOUT a password. "
                  f"Set one:  ZONE_TOKEN=yourpass python zone_1.py{Style.RESET_ALL}")
        if not ssl_ctx and not ON_RAILWAY:
            print(f"{Fore.YELLOW}[WEB] note: PWA install / service worker need HTTPS (plain http://IP only "
                  f"works as a normal web page). Use --cert/--key or a Caddy/nginx proxy.{Style.RESET_ALL}")

    asyncio.create_task(_guild_loop())   # guild info every GUILD_REFRESH_SEC

    # squads that were running before (or before a crash) come back automatically
    for sq in list(SQUADS.values()):
        if sq.auto_start and sq.accounts:
            sq.start()
            await asyncio.sleep(2)

    # everything (guild id, squads, settings) is given from the web panel;
    # --guild/--squads flags are optional shortcuts only
    guild = args.guild
    n_squads = args.squads
    if guild is not None:
        for _ in range(max(1, min(20, n_squads))):
            sq = _new_squad(int(guild))
            asyncio.create_task(_generate_for(sq, args.per, True))
        print(f"[RUNNER] creating {n_squads} squad(s) for guild {guild} ...")

    await stop_evt.wait()                    # run until Ctrl+C / SIGTERM
    print(f"{Fore.YELLOW}[RUNNER] stop signal - shutting down web panel "
          f"(squads marked running resume on next start){Style.RESET_ALL}")
    try:
        await asyncio.wait_for(runner.cleanup(), timeout=5)
    except Exception:
        pass


def parse_args():
    ap = argparse.ArgumentParser(description="zone_1 squad manager")
    ap.add_argument("--guild", type=int, default=None, help="guild id: create + start squads on launch")
    ap.add_argument("--squads", type=int, default=1, help="how many squads for --guild (default 1)")
    ap.add_argument("--per", type=int, default=ACCOUNTS_PER_SQUAD, help="accounts per squad (default 4)")
    ap.add_argument("--host", default=WEB_HOST, help="bind address (default 0.0.0.0 = reachable on the VPS ip)")
    ap.add_argument("--port", type=int, default=WEB_PORT)
    ap.add_argument("--cert", default=WEB_CERT, help="TLS certificate (pem) -> serve https directly")
    ap.add_argument("--key", default=WEB_KEY, help="TLS private key (pem)")
    return ap.parse_args()


if __name__ == '__main__':
    _args = parse_args()
    try:
        print(f"{Fore.CYAN}[RUNNER] Starting...{Style.RESET_ALL}")
        asyncio.run(manager_main(_args))
    except KeyboardInterrupt:
        print(f"\n{Fore.RED}[RUNNER] Shutting down...{Style.RESET_ALL}")
        print(f"{Fore.GREEN}[RUNNER] Goodbye! Squads marked running will resume on next launch.{Style.RESET_ALL}")
        sys.exit(0)

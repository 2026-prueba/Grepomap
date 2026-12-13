#!/usr/bin/env python3
# GrepoMap - servidor local y sincronizador de datos públicos de Grepolis
import json, gzip, urllib.request, urllib.error, threading, time, os, re, webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs, unquote_plus

FALLBACK_COUNTRY = "es"

SUPPORTED_COUNTRIES = [
    "ar", "br", "cz", "de", "en", "es", "fr", "gr", "hu", "it",
    "nl", "pl", "pt", "ro", "ru", "sk", "tr", "ts", "us", "zz"
]

KNOWN_WORLD_NAMES = {
    "es": {
        "149": "Lemnos",
        "148": "Poros",
        "147": "Nero",
        "146": "Thassos",
        "145": "Kimolos",
        "144": "Icaria",
        "140": "Elasa",
        "139": "Dokos",
        "136": "Esmirna",
        "133": "Kepoi",
    },
    "en": {
        "185": "Frixandros",
        "184": "Echidnara",
        "183": "Delpharon",
        "182": "Calypsothalassa",
        "181": "Bellerophonis",
        "180": "Aeolusia",
        "179": "Zygomal",
        "178": "Xanthanon",
        "177": "Theodorian",
        "174": "Pytharas",
        "161": "Chryses",
        "151": "Omfori",
        "143": "Falkonera",
        "137": "Pylos",
        "132": "Doriscos",
        "112": "Naucratis",
    },
}

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "datos")
os.makedirs(DATA_DIR, exist_ok=True)
SERVERS_CACHE_FILE = os.path.join(DATA_DIR, "servidores_accesibles.json")

FILES = ["players", "alliances", "towns", "islands", "conquers",
         "player_kills_all", "player_kills_att", "player_kills_def",
         "alliance_kills_all", "alliance_kills_att", "alliance_kills_def"]

lock = threading.Lock()
scan_lock = threading.Lock()
last_sync_by_world = {}
status_by_world = {}
servers_cache = {"scanned_at": {}, "by_country": {}}

def sanitize_country(raw_country):
    c = re.sub(r"[^a-z]", "", (raw_country or "").strip().lower())
    return c if 2 <= len(c) <= 6 else FALLBACK_COUNTRY

def split_world(raw_world):
    val = (raw_world or "").strip().lower()
    m = re.fullmatch(r"([a-z]{2,6})([a-z0-9]{1,8})", val)
    if m:
        return m.group(1), m.group(2)
    return None, None

def is_placeholder_world_name(name, server):
    s = str(name or "").strip()
    if not s:
        return True
    srv = re.escape(str(server or "").strip())
    return bool(re.fullmatch(rf"(?i)mundo\s+{srv}", s))

def world_name_for(country, server, existing_name=""):
    c = sanitize_country(country)
    srv = str(server or "").strip()
    known = KNOWN_WORLD_NAMES.get(c, {}).get(srv)
    if known:
        return known
    if existing_name and not is_placeholder_world_name(existing_name, srv):
        return str(existing_name).strip()
    return f"Mundo {srv}"

def make_server_entry(country, server, existing_name=""):
    c = sanitize_country(country)
    srv = str(server).strip()
    w = f"{c}{srv}"
    return {
        "country": c,
        "server": srv,
        "world": w,
        "world_name": world_name_for(c, srv, existing_name),
    }

def server_sort_key_desc(item):
    srv = str(item.get("server") or "")
    if srv.isdigit():
        return (0, -int(srv), "")
    return (1, 0, srv)

def latest_world_for_country(country, force_scan=False):
    c = sanitize_country(country)
    servers = scan_accessible_servers(c, force=force_scan)
    if servers:
        return servers[0]["world"]
    return f"{c}1"

def resolve_world(raw_world):
    c_parsed, s_parsed = split_world(raw_world)
    if c_parsed and s_parsed:
        return f"{c_parsed}{s_parsed}"
    c = sanitize_country(raw_world)
    return latest_world_for_country(c, force_scan=False)

def cache_file_for(world):
    return os.path.join(DATA_DIR, f"mundo_{world}.json")

def decode(v):
    return unquote_plus(v.strip())

def rows_from_bytes(raw):
    try:
        raw = gzip.decompress(raw)
    except (OSError, EOFError):
        pass
    text = raw.decode("utf-8-sig", errors="replace")
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        out.append([decode(x) for x in line.rstrip("\r").split(",")])
    return out

def as_int(v, default=0):
    try:
        return int(float(v))
    except Exception:
        return default

def fetch_text_url(url, timeout=6):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) GrepoMap-local-stats/1.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        if response.status != 200:
            return ""
        raw = response.read(250000)
        try:
            raw = gzip.decompress(raw)
        except (OSError, EOFError):
            pass
        return raw.decode("utf-8-sig", errors="replace")

def discover_world_names_from_web(country):
    c = sanitize_country(country)
    discovered = dict(KNOWN_WORLD_NAMES.get(c, {}))
    forum_hosts = ["forum.en.grepolis.com", "en.forum.grepolis.com"] if c == "en" else [f"forum.{c}.grepolis.com", f"{c}.forum.grepolis.com"]
    candidate_urls = [
        f"https://{c}.grepolis.com/",
        f"https://www.{c}.grepolis.com/",
        f"https://grepofinder.drolez.com/",
    ] + [f"https://{h}/" for h in forum_hosts]

    patterns = [
        rf"(?is)\b(?:World|Mundo|Welt|Monde|Mondo|Mundo|Świat|Lume|Dünya)\s+([A-ZÀ-ÿ][A-Za-zÀ-ÿ0-9' -]{{1,30}})\s*\(\s*{re.escape(c)}([a-z0-9]+)\s*\)",
        rf"(?is)\b{re.escape(c)}([a-z0-9]+)\s*[-–·|:]\s*([A-ZÀ-ÿ][A-Za-zÀ-ÿ0-9' -]{{1,30}})\b",
        rf"(?is)world-([a-z0-9'-]{{2,30}})-{re.escape(c)}([a-z0-9]+)",
    ]

    for url in candidate_urls:
        try:
            html = fetch_text_url(url, timeout=4)
            if not html:
                continue
            clean = re.sub(r"<[^>]+>", " ", html)
            for idx, pat in enumerate(patterns):
                for m in re.finditer(pat, clean):
                    if idx == 0:
                        wname, srv = m.group(1).strip(), m.group(2).strip().lower()
                    elif idx == 1:
                        srv, wname = m.group(1).strip().lower(), m.group(2).strip()
                    else:
                        slug, srv = m.group(1).strip(), m.group(2).strip().lower()
                        wname = slug.replace("-", " ").title()
                    if srv and wname and len(wname) <= 30 and not wname.lower().startswith(("http", "www", "index", "forum")):
                        discovered.setdefault(srv, wname)
        except Exception:
            continue
    return discovered

def fetch_file(world, name):
    base_url = f"https://{world}.grepolis.com/data/"
    headers = {"User-Agent": "GrepoMap-local-stats/1.0 (public game data client)"}
    errors = []
    for suffix in (".txt.gz", ".txt"):
        url = base_url + name + suffix
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=35) as response:
                return rows_from_bytes(response.read())
        except Exception as e:
            errors.append(f"{suffix}: {e}")
    raise RuntimeError(f"No se pudo descargar {name} de {world}: {'; '.join(errors)}")

def is_world_accessible(world, timeout=5):
    headers = {"User-Agent": "GrepoMap-local-stats/1.0 (public game data client)"}
    for suffix in (".txt.gz", ".txt"):
        url = f"https://{world}.grepolis.com/data/towns{suffix}"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as response:
                if response.status != 200:
                    continue
                sample = response.read(512)
                if not sample:
                    continue
                try:
                    sample = gzip.decompress(sample)
                except Exception:
                    pass
                text = sample.decode("utf-8-sig", errors="ignore").strip()
                if text and not text.lstrip().startswith("<"):
                    return True
        except Exception:
            continue
    return False

def load_servers_cache():
    global servers_cache
    if os.path.exists(SERVERS_CACHE_FILE):
        try:
            with open(SERVERS_CACHE_FILE, encoding="utf-8") as f:
                loaded = json.load(f)
                if isinstance(loaded, dict):
                    servers_cache["scanned_at"] = loaded.get("scanned_at") if isinstance(loaded.get("scanned_at"), dict) else {}
                    servers_cache["by_country"] = loaded.get("by_country") if isinstance(loaded.get("by_country"), dict) else {}
        except Exception:
            pass

def save_servers_cache():
    tmp = SERVERS_CACHE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(servers_cache, f, ensure_ascii=False)
    os.replace(tmp, SERVERS_CACHE_FILE)

def cached_worlds_for_country(country):
    c = sanitize_country(country)
    names = dict(KNOWN_WORLD_NAMES.get(c, {}))
    for item in servers_cache.get("by_country", {}).get(c, []):
        if isinstance(item, dict) and item.get("server"):
            srv = str(item["server"])
            prev_name = str(item.get("world_name") or "")
            if not is_placeholder_world_name(prev_name, srv):
                names.setdefault(srv, prev_name)

    found = {}
    for fname in os.listdir(DATA_DIR):
        m = re.fullmatch(r"mundo_([a-z]{2,6})([a-z0-9]{1,8})\.json", fname)
        if m and m.group(1) == c:
            w = f"{m.group(1)}{m.group(2)}"
            d = load_data(w)
            if d["counts"]["towns"] > 0 or d["counts"]["players"] > 0:
                srv = m.group(2)
                found[srv] = make_server_entry(c, srv, names.get(srv, ""))
    for item in servers_cache.get("by_country", {}).get(c, []):
        if isinstance(item, dict) and item.get("server"):
            srv = str(item["server"])
            found[srv] = make_server_entry(c, srv, names.get(srv, item.get("world_name", "")))
    result = list(found.values())
    result.sort(key=server_sort_key_desc)
    return result

def scan_accessible_servers(country, force=False):
    c = sanitize_country(country)
    with scan_lock:
        last_t = servers_cache.get("scanned_at", {}).get(c, 0)
        existing = cached_worlds_for_country(c)
        if not force and existing and (time.time() - last_t < 900):
            return existing

        discovered_names = discover_world_names_from_web(c)

        candidates = [str(num) for num in range(1, 210)]
        if c == "en":
            candidates.extend(["hyper", "achilles", "bell", "zz1", "zz2"])

        ordered = sorted(
            candidates,
            key=lambda s: (0, -int(s)) if s.isdigit() and int(s) >= 120 else ((1, -int(s)) if s.isdigit() else (2, 0))
        )

        accessible_map = {} if force else {
            item["server"]: make_server_entry(c, item["server"], discovered_names.get(item["server"], item.get("world_name", "")))
            for item in existing
        }
        with ThreadPoolExecutor(max_workers=28) as pool:
            future_map = {pool.submit(is_world_accessible, f"{c}{srv}", 4): srv for srv in ordered}
            for fut in as_completed(future_map):
                srv = future_map[fut]
                try:
                    if fut.result():
                        prev_name = accessible_map.get(srv, {}).get("world_name", "")
                        accessible_map[srv] = make_server_entry(c, srv, discovered_names.get(srv, prev_name))
                except Exception:
                    pass

        result = list(accessible_map.values())
        result.sort(key=server_sort_key_desc)
        servers_cache.setdefault("by_country", {})[c] = result
        servers_cache.setdefault("scanned_at", {})[c] = int(time.time())
        save_servers_cache()
        return result

def normalize_data(d, world):
    players = d.get("players") if isinstance(d.get("players"), dict) else {}
    alliances = d.get("alliances") if isinstance(d.get("alliances"), dict) else {}
    islands = d.get("islands") if isinstance(d.get("islands"), list) else []
    towns = d.get("towns") if isinstance(d.get("towns"), list) else []
    conquers = d.get("conquers") if isinstance(d.get("conquers"), list) else []
    counts = d.get("counts") if isinstance(d.get("counts"), dict) else {}
    counts = {
        "players": as_int(counts.get("players", len(players)), len(players)),
        "alliances": as_int(counts.get("alliances", len(alliances)), len(alliances)),
        "islands": as_int(counts.get("islands", len(islands)), len(islands)),
        "towns": as_int(counts.get("towns", len(towns)), len(towns)),
    }
    return {
        "world": d.get("world", world),
        "players": players,
        "alliances": alliances,
        "islands": islands,
        "towns": towns,
        "conquers": conquers,
        "counts": counts,
        "updated": d.get("updated"),
        "files_ok": d.get("files_ok", []),
    }

def load_data(world):
    c_parsed, s_parsed = split_world(world)
    world = f"{c_parsed}{s_parsed}" if (c_parsed and s_parsed) else f"{sanitize_country(world)}1"
    path = cache_file_for(world)
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                return normalize_data(json.load(f), world)
        except Exception:
            pass
    legacy_path = os.path.join(DATA_DIR, "mundo.json")
    if os.path.exists(legacy_path):
        try:
            with open(legacy_path, encoding="utf-8") as f:
                d = normalize_data(json.load(f), world)
                if d.get("world") == world:
                    return d
        except Exception:
            pass
    return normalize_data({}, world)

def get_status(world):
    c_parsed, s_parsed = split_world(world)
    world = f"{c_parsed}{s_parsed}" if (c_parsed and s_parsed) else f"{sanitize_country(world)}1"
    if world in status_by_world:
        return status_by_world[world]
    existing = load_data(world)
    if existing["counts"]["towns"] or existing["counts"]["players"]:
        return {
            "state": "ready",
            "message": f"Datos locales cargados para {world.upper()}.",
            "updated": existing.get("updated"),
        }
    return {
        "state": "not_loaded",
        "message": f"Todavía no se han descargado datos para {world.upper()}.",
        "updated": None,
    }

def sync(world, force=False):
    c_parsed, s_parsed = split_world(world)
    world = f"{c_parsed}{s_parsed}" if (c_parsed and s_parsed) else latest_world_for_country(world, force=force)
    with lock:
        prev_sync = last_sync_by_world.get(world, 0)
        if not force and time.time() - prev_sync < 3600:
            existing = load_data(world)
            if existing["counts"]["towns"] or existing["counts"]["players"]:
                return existing
        status_by_world[world] = {
            "state": "loading",
            "message": f"Descargando datos públicos de {world.upper()}…",
            "updated": None,
        }
        try:
            raw = {}
            for name in FILES:
                try:
                    raw[name] = fetch_file(world, name)
                except Exception as e:
                    raw[name] = []
                    print(e)

            if not any(raw.values()):
                existing = load_data(world)
                status_by_world[world] = {
                    "state": "error",
                    "message": f"No hay datos públicos accesibles para {world.upper()} (puede no existir o estar inactivo).",
                    "updated": existing.get("updated"),
                }
                return existing

            players = {}
            for r in raw["players"]:
                if len(r) < 2:
                    continue
                pid = r[0]
                players[pid] = {
                    "id": pid,
                    "name": r[1],
                    "alliance_id": r[2] if len(r) > 2 else "0",
                    "points": as_int(r[3]) if len(r) > 3 else 0,
                    "rank": as_int(r[4]) if len(r) > 4 else 0,
                    "town_count": as_int(r[5]) if len(r) > 5 else 0,
                }
            alliances = {}
            for r in raw["alliances"]:
                if len(r) < 2:
                    continue
                aid = r[0]
                alliances[aid] = {
                    "id": aid,
                    "name": r[1],
                    "points": as_int(r[2]) if len(r) > 2 else 0,
                    "town_count": as_int(r[3]) if len(r) > 3 else 0,
                    "members": as_int(r[4]) if len(r) > 4 else 0,
                    "rank": as_int(r[5]) if len(r) > 5 else 0,
                }
            islands = {}
            for r in raw["islands"]:
                if len(r) < 3:
                    continue
                iid = r[0]
                islands[iid] = {
                    "id": iid,
                    "x": as_int(r[1]),
                    "y": as_int(r[2]),
                    "type": as_int(r[3]) if len(r) > 3 else 0,
                    "available": as_int(r[4]) if len(r) > 4 else 0,
                }
            towns = []
            for r in raw["towns"]:
                if len(r) < 6:
                    continue
                towns.append({
                    "id": r[0],
                    "player_id": r[1],
                    "name": r[2],
                    "x": as_int(r[3]),
                    "y": as_int(r[4]),
                    "slot": as_int(r[5]),
                    "points": as_int(r[6]) if len(r) > 6 else 0,
                })
            conquers = []
            for r in raw["conquers"][-2500:]:
                if len(r) < 6:
                    continue
                conquers.append({
                    "town_id": r[0],
                    "time": as_int(r[1]),
                    "new_player_id": r[2],
                    "old_player_id": r[3],
                    "new_alliance_id": r[4],
                    "old_alliance_id": r[5],
                    "points": as_int(r[6]) if len(r) > 6 else 0,
                })

            result = normalize_data({
                "world": world,
                "players": players,
                "alliances": alliances,
                "islands": list(islands.values()),
                "towns": towns,
                "conquers": conquers,
                "counts": {
                    "players": len(players),
                    "alliances": len(alliances),
                    "islands": len(islands),
                    "towns": len(towns),
                },
                "updated": int(time.time()),
                "files_ok": [k for k, v in raw.items() if v],
            }, world)

            cache_file = cache_file_for(world)
            tmp = cache_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(result, f, ensure_ascii=False)
            os.replace(tmp, cache_file)
            last_sync_by_world[world] = time.time()

            c_code, s_code = split_world(world)
            if c_code and s_code and (result["counts"]["towns"] > 0 or result["counts"]["players"] > 0):
                existing_list = cached_worlds_for_country(c_code)
                if not any(item["server"] == s_code for item in existing_list):
                    existing_list.append(make_server_entry(c_code, s_code))
                    existing_list.sort(key=server_sort_key_desc)
                    servers_cache.setdefault("by_country", {})[c_code] = existing_list
                    save_servers_cache()
                status_by_world[world] = {
                    "state": "ready",
                    "message": "Datos cargados correctamente.",
                    "updated": result["updated"],
                }
            else:
                status_by_world[world] = {
                    "state": "error",
                    "message": f"Los archivos públicos de {world.upper()} están vacíos o no tienen ciudades disponibles.",
                    "updated": result["updated"],
                }
            return result
        except Exception as e:
            status_by_world[world] = {"state": "error", "message": str(e), "updated": None}
            return load_data(world)

def ensure_world_data(world, force=False):
    c_parsed, s_parsed = split_world(world)
    world = f"{c_parsed}{s_parsed}" if (c_parsed and s_parsed) else latest_world_for_country(world, force=force)
    existing = load_data(world)
    if not force and (existing["counts"]["towns"] or existing["counts"]["players"]):
        status_by_world[world] = {
            "state": "ready",
            "message": f"Datos locales cargados para {world.upper()}.",
            "updated": existing.get("updated"),
        }
        return existing
    return sync(world, force=force)

def send_json(handler, payload, code=200):
    b = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(code)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(b)))
    handler.end_headers()
    handler.wfile.write(b)

class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=BASE_DIR, **kwargs)
    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()
    def do_GET(self):
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        if parsed.path == "/api/servers":
            country = sanitize_country(qs.get("country", [FALLBACK_COUNTRY])[0])
            force = qs.get("force", ["0"])[0] in ("1", "true", "yes")
            servers = scan_accessible_servers(country, force=force)
            msg = "" if servers else f"No hay mundos con datos públicos accesibles para .{country}."
            send_json(self, {"country": country, "servers": servers, "message": msg})
            return
        if parsed.path == "/api/data":
            raw_world = qs.get("world", [FALLBACK_COUNTRY])[0]
            world = resolve_world(raw_world)
            c_code, _ = split_world(world)
            accessible = cached_worlds_for_country(c_code or FALLBACK_COUNTRY)
            data = ensure_world_data(world, force=False)
            send_json(self, {
                "world": world,
                "data": data,
                "status": get_status(world),
                "accessible_servers": accessible,
            })
            return
        if parsed.path == "/api/refresh":
            raw_world = qs.get("world", [FALLBACK_COUNTRY])[0]
            world = resolve_world(raw_world)
            c_code, _ = split_world(world)
            data = sync(world, force=True)
            accessible = cached_worlds_for_country(c_code or FALLBACK_COUNTRY)
            send_json(self, {
                "world": world,
                "data": data,
                "status": get_status(world),
                "accessible_servers": accessible,
            })
            return
        return super().do_GET()

def main():
    load_servers_cache()
    port = int(os.environ.get("PORT", 8765))
    host = "0.0.0.0" if os.environ.get("RENDER") or os.environ.get("PORT") else "127.0.0.1"
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"\nGrepoMap está disponible en http://{host}:{port}")
    print("Deja esta ventana abierta mientras utilizas el mapa.\n")
    threading.Thread(target=lambda: scan_accessible_servers(FALLBACK_COUNTRY, False), daemon=True).start()
    if not os.environ.get("RENDER"):
        webbrowser.open(f"http://127.0.0.1:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nCerrando GrepoMap…")
    finally:
        server.server_close()

if __name__ == "__main__":
    main()

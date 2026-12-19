#!/usr/bin/env python3
"""Собирает сообщения из ТГ- и Max-каналов, находит регионы и статус, пишет events.json.
pip install requests beautifulsoup4
Запуск: python collector.py
"""
import calendar, hashlib, json, logging, os, re, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import requests
from bs4 import BeautifulSoup
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("radar")

# ===== НАСТРОЙКИ =====
TG_CHANNELS = ["t.me/bplarussiaru", "t.me/radarrussiia"]   # публичные каналы: t.me/<имя>
MAX_TOKEN = os.getenv("MAX_BOT_TOKEN", "")      # токен бота; бот должен быть админом канала
MAX_API = "https://platform-api2.max.ru"        # нужен сертификат Минцифры в доверенных
DATA = os.getenv("DATA_DIR", "data")
KEEP_DAYS, INTERVAL = 7, 60
OUT, STATUS, GEO = (os.path.join(DATA, n) for n in ("events.json", "status.json", "regions.geojson"))
# =====================

# Основы названий (префикс слова). Должны совпадать с началом русских названий в GeoJSON.
STEMS = """москв московск санкт-петербург ленинградск тверск смоленск брянск калуж тульск рязан орловск
курск белгород воронеж липецк тамбов пенз саратов волгоград астрахан ростов краснодар адыге ставрополь
крым севастопол нижегор владимир ярослав костром иванов вологод архангельск мурманск карел псков новгородск
калининград свердлов челябинск тюмен курган оренбург башкир башкортостан татарстан удмурт пермск киров
марий чуваш мордов ульяновск самар новосибирск омск томск кемеров алтайск красноярск иркутск бурят забайкал
хабаровск приморск амурск сахалин камчат магадан якут чукот коми ненец ханты ямало дагестан чечен ингуш
кабардин карачаев осети хакас тыва""".split()

DRONE = re.compile(r"бпла|беспилот|дрон|\bбла\b|воздушн\w+ тревог|ракетн\w+ опасн", re.I)
CLEAR = re.compile(r"отбой", re.I)
DET = re.compile(r"сбит|уничтож|перехвач|атак|зафикс|поражен|пролет", re.I)
DANGER = re.compile(r"угроз|опасност|тревог", re.I)

def classify(text):
    if not DRONE.search(text) and not CLEAR.search(text):
        return None, []
    status = "clear" if CLEAR.search(text) else "det" if DET.search(text) else "danger" if DANGER.search(text) else None
    low = text.lower()
    regions = sorted(s for s in STEMS if re.search(r"(?<!\w)" + s, low))
    return (status, regions) if status and regions else (None, [])

def tg_fetch(ch):
    html = requests.get(f"https://t.me/s/{ch}", timeout=20, headers={"User-Agent": "Mozilla/5.0"}).text
    msgs = BeautifulSoup(html, "html.parser").select(".tgme_widget_message")
    if not msgs:
        raise RuntimeError("канал пуст или не найден (проверьте имя, нужен публичный канал)")
    for m in msgs:
        t, tm = m.select_one(".tgme_widget_message_text"), m.select_one("time")
        if not t or not tm:
            continue
        ts = calendar.timegm(time.strptime(tm["datetime"][:19], "%Y-%m-%dT%H:%M:%S"))
        yield dict(src=f"tg:{ch}", ts=ts, text=t.get_text(" ", strip=True), link="https://t.me/" + m["data-post"])

MAX_MARKER = None
def max_fetch():
    """Long polling GET /updates. Схему проверьте по dev.max.ru/docs-api."""
    global MAX_MARKER
    if not MAX_TOKEN:
        return
    p = {"types": "message_created", "timeout": 5, "limit": 100}
    if MAX_MARKER:
        p["marker"] = MAX_MARKER
    r = requests.get(f"{MAX_API}/updates", params=p, headers={"Authorization": MAX_TOKEN}, timeout=30).json()
    MAX_MARKER = r.get("marker", MAX_MARKER)
    for u in r.get("updates", []):
        msg = u.get("message") or {}
        text = (msg.get("body") or {}).get("text") or ""
        if text:
            yield dict(src="max:" + str((msg.get("recipient") or {}).get("chat_id", "")),
                       ts=int((msg.get("timestamp") or u.get("timestamp")) / 1000), text=text, link=msg.get("url", ""))

def atomic_write(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)  # читатель никогда не увидит недописанный файл

def load():
    try:
        return json.load(open(OUT, encoding="utf-8"))
    except Exception:
        return []

def ensure_map():
    if not os.path.exists(GEO):
        try:
            import build_map; build_map.build(GEO)
        except Exception as ex:
            log.error("карта не собрана: %s (повтор при следующем запуске)", ex)

class Web(BaseHTTPRequestHandler):
    """Отдаёт index.html и data/*.json на $PORT (нужно для Render Web Service и аптайм-робота)."""
    FILES = {"/": "index.html", "/index.html": "index.html"}
    def _path(self):
        p = self.path.split("?")[0]
        if p in self.FILES: return self.FILES[p], "text/html; charset=utf-8"
        name = p.removeprefix("/data/")
        if p.startswith("/data/") and name in ("events.json", "status.json", "regions.geojson"):
            return os.path.join(DATA, name), "application/json; charset=utf-8"
        return None, None
    def _send(self, body_too):
        f, ct = self._path()
        try:
            data = open(f, "rb").read() if f else None
        except OSError:
            data = None
        if data is None:
            self.send_response(404); self.end_headers(); return
        self.send_response(200)
        self.send_header("Content-Type", ct)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if body_too: self.wfile.write(data)
    def do_GET(self): self._send(True)
    def do_HEAD(self): self._send(False)
    def log_message(self, *a): pass

def main():
    os.makedirs(DATA, exist_ok=True)
    port = int(os.getenv("PORT", "8080"))
    threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", port), Web).serve_forever, daemon=True).start()
    log.info("сайт на порту %d", port)
    ensure_map()
    events = {e["id"]: e for e in load()}
    fails = {}
    while True:
        try:
            batch = []
            for name, fn in [(f"tg:{c}", (lambda c=c: tg_fetch(c))) for c in TG_CHANNELS] + [("max", max_fetch)]:
                try:
                    batch += list(fn()); fails[name] = 0
                except Exception as ex:
                    fails[name] = fails.get(name, 0) + 1
                    log.warning("%s: %s (подряд ошибок: %d)", name, ex, fails[name])
                time.sleep(1)  # не долбим источники
            for m in batch:
                status, regions = classify(m["text"])
                for r in regions:
                    eid = hashlib.md5(f'{m["src"]}{m["ts"]}{m["text"][:80]}{r}'.encode()).hexdigest()[:12]
                    events[eid] = dict(id=eid, ts=m["ts"], region=r, status=status, src=m["src"], text=m["text"][:280], link=m["link"])
            cut = time.time() - KEEP_DAYS * 86400
            out = sorted((e for e in events.values() if e["ts"] > cut), key=lambda e: -e["ts"])
            atomic_write(OUT, out)
            events = {e["id"]: e for e in out}
            bad = [k for k, v in fails.items() if v >= 5]
            atomic_write(STATUS, {"ok": not bad, "ts": int(time.time()), "events": len(out), "failing": bad})
            log.info("событий: %d, проблемные источники: %s", len(out), bad or "нет")
            if not os.path.exists(GEO):
                ensure_map()
        except Exception as ex:  # цикл не должен падать никогда
            log.exception("сбой цикла: %s", ex)
        time.sleep(INTERVAL)

if __name__ == "__main__":
    main()

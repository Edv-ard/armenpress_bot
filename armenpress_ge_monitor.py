import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, unquote, urldefrag, urlencode, urljoin, urlsplit, urlunsplit

import requests
import urllib3
from bs4 import BeautifulSoup
from google import genai
from google.genai import types
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

TELEGRAM_TOKEN = os.environ["ARMENPRESS_TELEGRAM_TOKEN"].strip()
CHAT_ID = os.environ["ARMENPRESS_CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

SEEN_FILE = "armenpress_ge_seen.json"
MAX_SEEN_ITEMS = 10000
LOOKBACK_HOURS = 12.0       # Առաջին գործարկմանը վերցնում է միայն վերջին 12 ժամվա թարմ նյութերը
MAX_ARTICLES_PER_RUN = 15   # Մեկ գործարկման առավելագույն քանակը
MAX_SELECTED_NEWS = 8       # Մեկ գործարկմանը «Լրահոս»-ից ընտրվող առավելագույն լուրերը
MAX_ARTICLE_CHARS = 18000
REQUEST_TIMEOUT = (6, 12)
MAX_WORKERS = 6

YEREVAN_TZ = timezone(timedelta(hours=4))
BASE_URL = "https://armenpress.am"

FEEDS = [
    {
        "kind": "photo",
        "label_hy": "Լուսանկար",
        "label_ka": "ფოტო",
        "url": "https://armenpress.am/hy/articles/photos",
        "force_include": True,   # Լուսանկար բաժնի բոլոր թարմ նյութերը՝ անխտիր
        "max_items": 36,
    },
    {
        "kind": "video",
        "label_hy": "Տեսանյութ",
        "label_ka": "ვიდეო",
        "url": "https://armenpress.am/hy/articles/videos",
        "force_include": True,   # Տեսանյութ բաժնի բոլոր թարմ նյութերը՝ անխտիր
        "max_items": 36,
    },
    {
        "kind": "news",
        "label_hy": "Լուր",
        "label_ka": "სიახლე",
        "url": "https://armenpress.am/hy/articles",
        "force_include": False,  # Զտվում է AI խմբագրի կողմից
        "max_items": 36,
    },
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "hy-AM,hy;q=0.9,en-US;q=0.7,en;q=0.6",
    "Cache-Control": "no-cache",
}

# 1-ին փուլ՝ արագ խմբագրական ընտրություն (1 ընդհանուր հարցումով)
FILTER_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

# 2-րդ փուլ (Լուսանկար / Տեսանյութ)՝ խնայելով gemini-helium-ի լիմիտը
MEDIA_TRANSLATE_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

# Օտար տառ (հայերեն / կիրիլիցա) հայտնաբերելու դեպքում ֆոտո/վիդեոյի պահեստային մոդելներ (առանց gemini-helium-ի)
MEDIA_REPAIR_MODELS = [
    "gemini-3.8-flash",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
]

# 2-րդ փուլ (Հիմնական լուրեր)՝ բարձրորակ թարգմանություն վրացերեն
NEWS_TRANSLATE_MODELS = [
    "gemini-helium",
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
]

# Սպասման սահմանաչափերը ըստ մոդելի (միլիվայրկյանով)
MODEL_TIMEOUTS_MS = {
    # Ծանր / հիմնական թարգմանիչներ (երկար հոդվածների համար)
    "gemini-helium": 120000,
    "gemini-4-hydrogen": 100000,

    # Միջին դասի flash մոդելներ (լուրեր + ֆոտո/վիդեո ուղղում)
    "gemini-3.8-flash": 90000,
    "gemini-3.6-flash": 90000,
    "gemini-3.5-flash": 55000,

    # Արագ lite մոդելներ (զտում + ֆոտո/վիդեո + վերջին պահեստային)
    "gemini-3.5-flash-lite": 40000,
    "gemini-3.1-flash-lite": 30000,
}
DEFAULT_MODEL_TIMEOUT_MS = 45000

# ՊԱՐՏԱԴԻՐ ՏԵՐՄԻՆԱԲԱՆԱԿԱՆ ԲԱՌԱՐԱՆ (նոր տերմիններն ավելացրու այստեղ՝ մեկ տողում մեկ զույգով)
GLOSSARY_TEXT = """
- «Արմենպրես» → „არმენპრესი“
- ՀՀ, Հայաստանի Հանրապետություն → სომხეთის რესპუბლიკა (ՄԻՇՏ թարգմանիր լրիվ՝ სომხეთის რესპუბლიკა / სომხეთის რესპუბლიკის / სომხეთის რესპუბლიკაში և այլն՝ ըստ հոլովի․ երբ բնագրում գրված է «ՀՀ», ԵՐԲԵՔ մի՛ կրճատիր պարզապես „სომხეთი“ կամ „სომხეთის“)
- «Խաղաղության խաչմերուկ» → „მშვიდობის გზაჯვარედინი“
- «Թրամփի ուղի» → „ტრამპის მარშრუტი“
- «Թրամփի ուղի՝ հանուն միջազգային խաղաղության և բարգավաճման» → „ტრამპის მარშრუტი საერთაშორისო მშვიდობისა და კეთილდღეობისთვის“
- ԹՐԻՓՓ / TRIPP → TRIPP (ԵՐԲԵՔ մի՛ գրիր TRIP)
- ԱԺ, Ազգային ժողով → ეროვნული ასამბლეა (ԵՐԲԵՔ մի՛ գրիր ეროვნული კრება կամ პარლამენტი)
- ՀՀ ԱԳՄԱ նախարարություն, ՀՀ արտաքին գործերի և միջազգային առևտրի նախարարություն → სომხეთის რესპუბლიკის საგარეო საქმეთა და საერთაშორისო ვაჭრობის სამინისტრო
- ԱԳՄԱ նախարար / ԱԳՄԱ նախարարի տեղակալ → საგარეო საქმეთა და საერთაშორისო ვაჭრობის მინისტრი / მინისტრის მოადგილე
- Մարզ → ოლქი
- ՀՀ վարչապետի աշխատակազմ / վարչապետի աշխատակազմ / աշխատակազմ → სომხეთის რესპუბლიკის პრემიერ-მინისტრის აპარატი / პრემიერ-მინისტრის აპარატი / აპარატი
- Վրաստանի հայ համայնք → საქართველოს სომხური სათვისტომო
- Սգո մատյան → სამძიმრის წიგნი
- Դեպի ծով ելք չունեցող պետություններ → ზღვაზე გასასვლელის არმქონე სახელმწიფოები
- ՀԱՊԿ → კუხო
- ԵԱՏՄ → ეეკ (լրիվ՝ „ევრაზიის ეკონომიკური კავშირი“, անգլերեն հապավումով՝ EAEU․ ԵՐԲԵՔ մի՛ գրիր ეაკ կամ ეაეკ)
- Ծանրամարտ → ძალოსნობა
- Պոկում (ծանրամարտում՝ պոկում վարժությունում) → ატაცი (ატაცში)
- Հրում (ծանրամարտում՝ հրում վարժությունում) → აკვრა (აკვრაში)
- Եվրահանձնաժողովի նախագահ → ევროკომისიის პრეზიდენტი
- Եվրահանձնաժողովի փոխնախագահ, ԵՄ արտաքին գործերի և անվտանգության քաղաքականության հարցերով բարձր ներկայացուցիչ → ევროკომისიის ვიცე-პრეზიდენტი, საგარეო საქმეთა და უსაფრთხოების პოლიტიკის საკითხებში ევროკავშირის უმაღლესი წარმომადგენელი
- ԵՄ արտաքին քաղաքականության բարձր ներկայացուցչի մամուլի խոսնակ → ევროკავშირის საგარეო პოლიტიკის უმაღლესი წარმომადგენლის პრესსპიკერი
- Հարավային Կովկասում և Վրաստանի ճգնաժամի հարցերով ԵՄ հատուկ ներկայացուցիչ → სამხრეთ კავკასიასა და საქართველოში კრიზისის საკითხებში ევროკავშირის სპეციალური წარმომადგენელი
- Եվրահանձնաժողովի հարևանության և ընդլայնման բանակցությունների գլխավոր տնօրեն → ევროკომისიის სამეზობლოსა და გაფართოების მოლაპარაკებების გენერალური დირექტორი
- ՆԱՏՕ-ի գլխավոր քարտուղար → ნატო-ს გენერალური მდივანი
- Կովկասում և Կենտրոնական Ասիայում ՆԱՏՕ-ի գլխավոր քարտուղարի հատուկ ներկայացուցիչ → კავკასიასა და ცენტრალურ აზიაში ნატო-ს გენერალური მდივნის სპეციალური წარმომადგენელი
- Կովկասյան բանակցությունների հարցերով ԱՄՆ ավագ խորհրդական → კავკასიის მოლაპარაკებების საკითხებში აშშ-ის მთავარი მრჩეველი
- Եվրոպայի և Եվրասիայի հարցերով ԱՄՆ պետքարտուղարի օգնական → ევროპისა და ევრაზიის საკითხებში აშშ-ის სახელმწიფო მდივნის თანაშემწე
""".strip()

ARMENIAN_MONTHS = {
    "հունվարի": 1,
    "փետրվարի": 2,
    "մարտի": 3,
    "ապրիլի": 4,
    "մայիսի": 5,
    "հունիսի": 6,
    "հուլիսի": 7,
    "օգոստոսի": 8,
    "սեպտեմբերի": 9,
    "հոկտեմբերի": 10,
    "նոյեմբերի": 11,
    "դեկտեմբերի": 12,
}

ARTICLE_PATH_RE = re.compile(r"^/hy/(article|video|photo)/(\d+)(?:/|$)")
DATE_FULL_RE = re.compile(
    r"(\d{1,2}):(\d{2})\s*,\s*(\d{1,2})\s+("
    + "|".join(ARMENIAN_MONTHS.keys())
    + r")(?:\s+(\d{4}))?"
)
TIME_ONLY_RE = re.compile(r"(?<!\d)(\d{1,2}):(\d{2})(?!\d)")

# Վրացերեն թարգմանության մեջ օտար այբուբենի (հայերեն / կիրիլիցա) հայտնաբերում
FOREIGN_WORD_RE = re.compile(r"\S*[\u0531-\u0556\u0561-\u0587\uFB13-\uFB17\u0400-\u04FF]\S*")

# Հոդվածի տեքստի մեջ հանդիպող հեղինակի / լուսանկարչի տողերի հեռացում
AUTHOR_CREDIT_LINE_RE = re.compile(
    r"^\s*(?:լուսանկար(?:ը|ները)?|լուս\.|հեղինակ(?:ը|ներ)?|ֆոտո|տեսանյութը|նյութը պատրաստեց)\s*[:՝—–-]\s*.{2,80}$",
    re.IGNORECASE,
)

# Վրացերեն թարգմանության մեջ պատահաբար մնացած հեղինակի / լուսանկարչի տողերի հեռացում
KA_CREDIT_LINE_RE = re.compile(
    r"^\s*(?:ფოტო|ავტორი/ფოტო|ავტორი|ფოტოგრაფი|ვიდეო)\s*[:—–-]\s*.{2,80}$",
    re.IGNORECASE,
)

BOILERPLATE_PHRASES = (
    "բաժանորդագրվեք մեր ալիքին telegram-ում",
    "կարդացեք հոդվածը",
    "աբովյան 9",
    "contact@armenpress.am",
    "արմենպրես հայկական լրատվական գործակալություն",
    "հայաստանի վերջին նորությունները",
    "լուրեր հայաստանից",
    "նորագույն տեսանյութեր",
    "try watching this video on www.youtube.com",
    "tap to unmute",
)

ARTICLE_BODY_SELECTORS = (
    "[itemprop='articleBody']",
    "div.article-body",
    "div.article-content",
    "div.article-text",
    "div.news-body",
    "div.news-text",
    "div.news-content",
    "div.content-text",
    "div.entry-content",
    "div.post-content",
)

_thread_local = threading.local()


def get_session():
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        retry = Retry(
            total=1,
            backoff_factor=0.6,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET"]),
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        session.headers.update(HEADERS)
        _thread_local.session = session
    return session


def smart_get(url, timeout=REQUEST_TIMEOUT):
    session = get_session()
    try:
        return session.get(url, timeout=timeout, allow_redirects=True)
    except requests.exceptions.SSLError:
        return session.get(url, timeout=timeout, allow_redirects=True, verify=False)
    except requests.exceptions.ConnectionError:
        time.sleep(0.5)
        return session.get(url, timeout=timeout, allow_redirects=True)


def normalize_url(url):
    if not url:
        return ""
    url = url.strip()
    try:
        parts = urlsplit(url)
        host = parts.netloc.lower().removeprefix("www.")
        clean_query = urlencode(
            [(k, v) for k, v in parse_qsl(parts.query) if not k.lower().startswith("utm_")]
        )
        path = unquote(parts.path).rstrip("/")
        return urlunsplit(("https", host, path, clean_query, ""))
    except Exception:
        return url.rstrip("/")


def parse_armenian_datetime(text, now_yerevan):
    if not text:
        return None
    m = DATE_FULL_RE.search(text)
    if m:
        hh, mm, dd, month_name, yyyy = m.groups()
        month = ARMENIAN_MONTHS[month_name]
        year = int(yyyy) if yyyy else now_yerevan.year
        try:
            dt = datetime(year, month, int(dd), int(hh), int(mm), tzinfo=YEREVAN_TZ)
        except ValueError:
            return None
        if not yyyy and dt > now_yerevan + timedelta(days=2):
            dt = dt.replace(year=year - 1)
        return dt.astimezone(timezone.utc)

    m2 = TIME_ONLY_RE.search(text)
    if m2:
        hh, mm = int(m2.group(1)), int(m2.group(2))
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            dt = now_yerevan.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if dt > now_yerevan + timedelta(hours=2):
                dt -= timedelta(days=1)
            return dt.astimezone(timezone.utc)
    return None


def parse_iso_datetime(raw):
    if not raw or not isinstance(raw, str):
        return None
    try:
        s = raw.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=YEREVAN_TZ)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def format_pub_time(pub_dt):
    if not pub_dt:
        return ""
    return pub_dt.astimezone(YEREVAN_TZ).strftime("%H:%M, %d.%m.%Y")


def clean_card_title(raw_text):
    if not raw_text:
        return ""
    text = " ".join(raw_text.split())
    text = DATE_FULL_RE.sub("", text)
    text = re.sub(r"^\s*(?:Լուսանկար|Տեսանյութ|player)\s+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\s+(?:Լուսանկար|Տեսանյութ|player)\s*$", "", text, flags=re.IGNORECASE)
    text = re.sub(r"^\s*\d{1,2}:\d{2}\s*", "", text)
    text = re.sub(r"\s*\d{1,2}:\d{2}\s*$", "", text)
    return " ".join(text.split()).strip(" ·-|")


def is_author_credit_line(line):
    stripped = line.strip()
    if len(stripped) > 100 or stripped.count(".") >= 2:
        return False
    return bool(AUTHOR_CREDIT_LINE_RE.match(stripped))


def load_seen():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    ordered = list(dict.fromkeys(str(x) for x in data if x))
                    return ordered, set(ordered)
        except Exception as e:
            print(f"Warning: could not read {SEEN_FILE}: {type(e).__name__}")
    return [], set()


def add_seen(key, seen_list, seen_set):
    if key and key not in seen_set:
        seen_set.add(key)
        seen_list.append(key)


def save_seen(seen_list):
    trimmed = seen_list[-MAX_SEEN_ITEMS:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(trimmed, f, ensure_ascii=False, indent=2)


def scan_feed_page(feed_cfg, cutoff_utc, now_yerevan, seen_set):
    url = feed_cfg["url"]
    kind = feed_cfg["kind"]
    max_items = feed_cfg["max_items"]
    try:
        resp = smart_get(url)
        if resp.status_code != 200:
            return {"ok": False, "kind": kind, "items": [], "old_keys": [], "error": f"HTTP {resp.status_code}"}

        soup = BeautifulSoup(resp.content, "html.parser")
        for tag in soup(["script", "style", "noscript", "header", "footer", "nav"]):
            tag.decompose()

        candidates = {}
        order = []
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            full_url, _ = urldefrag(urljoin(BASE_URL, href))
            parts = urlsplit(full_url)
            if parts.netloc.lower().removeprefix("www.") != "armenpress.am":
                continue
            m = ARTICLE_PATH_RE.match(unquote(parts.path))
            if not m:
                continue

            item_id = int(m.group(2))
            seen_key = f"armenpress:{item_id}"
            a_text = " ".join(a.get_text(" ", strip=True).split())

            title = clean_card_title(a_text)
            if len(title) < 10:
                img = a.find("img", alt=True)
                if img and len(img["alt"].strip()) >= 10:
                    title = clean_card_title(img["alt"])
            if len(title) < 10:
                continue

            pub_dt = parse_armenian_datetime(a_text, now_yerevan)
            if pub_dt is None and a.parent:
                parent_txt = " ".join(a.parent.get_text(" ", strip=True).split())
                if len(parent_txt) <= len(a_text) + 60:
                    pub_dt = parse_armenian_datetime(parent_txt, now_yerevan)

            prev = candidates.get(seen_key)
            if prev is None:
                order.append(seen_key)
                candidates[seen_key] = {
                    "item_id": item_id,
                    "seen_key": seen_key,
                    "kind": kind,
                    "label_hy": feed_cfg["label_hy"],
                    "label_ka": feed_cfg["label_ka"],
                    "force_include": feed_cfg["force_include"],
                    "url": normalize_url(full_url),
                    "title": title,
                    "published_dt": pub_dt,
                }
            else:
                if len(title) > len(prev["title"]):
                    prev["title"] = title
                if prev["published_dt"] is None and pub_dt is not None:
                    prev["published_dt"] = pub_dt

        fresh_items = []
        old_keys = []
        for seen_key in order:
            if seen_key in seen_set:
                continue
            item = candidates[seen_key]
            pub_dt = item["published_dt"]
            if pub_dt is not None and pub_dt < cutoff_utc:
                old_keys.append(seen_key)
                continue
            fresh_items.append(item)

        fresh_items.sort(key=lambda x: x["item_id"], reverse=True)
        fresh_items = fresh_items[:max_items]

        return {
            "ok": True,
            "kind": kind,
            "total": len(order),
            "items": fresh_items,
            "old_keys": old_keys,
            "error": None,
        }
    except Exception as e:
        return {"ok": False, "kind": kind, "items": [], "old_keys": [], "error": f"{type(e).__name__}: {e}"}


def is_boilerplate(line):
    low = line.lower()
    return any(p in low for p in BOILERPLATE_PHRASES)


def extract_json_ld(soup):
    for script in soup.find_all("script", type="application/ld+json"):
        raw = (script.string or script.get_text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        nodes = data if isinstance(data, list) else [data]
        for node in nodes:
            if not isinstance(node, dict):
                continue
            if "@graph" in node and isinstance(node["@graph"], list):
                nodes.extend(node["@graph"])
                continue
            ntype = str(node.get("@type", "")).lower()
            if any(t in ntype for t in ("newsarticle", "article", "videoobject", "imageobject")):
                return node
    return None


def fetch_armenpress_article(item, now_yerevan):
    url = item["url"]
    try:
        resp = smart_get(url)
        if resp.status_code != 200:
            print(f"Article HTTP {resp.status_code}: {url}")
            return {
                "ok": False,
                "title": item["title"],
                "body": "",
                "published_dt": item.get("published_dt"),
            }

        soup = BeautifulSoup(resp.content, "html.parser")
        json_ld = extract_json_ld(soup)

        title = ""
        h1 = soup.find("h1")
        if h1:
            title = " ".join(h1.get_text(" ", strip=True).split())
        if not title and json_ld and json_ld.get("headline"):
            title = " ".join(str(json_ld["headline"]).split())
        if not title:
            og_title = soup.find("meta", attrs={"property": "og:title"})
            if og_title and og_title.get("content"):
                title = og_title["content"].split(" - ԱՐՄԵՆՊՐԵՍ")[0].strip()
        if not title:
            title = item["title"]

        pub_dt = None
        if json_ld:
            pub_dt = parse_iso_datetime(json_ld.get("datePublished") or json_ld.get("uploadDate"))
        if pub_dt is None:
            meta_pub = soup.find("meta", attrs={"property": "article:published_time"})
            if meta_pub and meta_pub.get("content"):
                pub_dt = parse_iso_datetime(meta_pub["content"])
        if pub_dt is None:
            for t_tag in soup.find_all("time"):
                pub_dt = parse_iso_datetime(t_tag.get("datetime")) or parse_armenian_datetime(
                    t_tag.get_text(" ", strip=True), now_yerevan
                )
                if pub_dt:
                    break
        if pub_dt is None:
            top_text = ""
            if h1 and h1.parent:
                top_text = " ".join(h1.parent.get_text(" ", strip=True).split())
            pub_dt = parse_armenian_datetime(top_text, now_yerevan)
        if pub_dt is None:
            for node in soup.select(".date, .time, .article-date, .post-date, .news-date"):
                cand_dt = parse_armenian_datetime(node.get_text(" ", strip=True), now_yerevan)
                if cand_dt:
                    pub_dt = cand_dt
                    break
        if pub_dt is None:
            pub_dt = item.get("published_dt")

        body = ""
        if json_ld and json_ld.get("articleBody"):
            raw_body = str(json_ld["articleBody"]).strip()
            if len(raw_body) >= 60:
                lines = [
                    ln.strip()
                    for ln in raw_body.splitlines()
                    if ln.strip() and not is_boilerplate(ln) and not is_author_credit_line(ln)
                ]
                body = "\n\n".join(lines)

        if not body:
            for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form", "iframe"]):
                tag.decompose()

            candidates = []

            def collect_paragraphs(node):
                if not node:
                    return
                paras = []
                for p in node.find_all("p"):
                    if p.find_parent("a"):
                        continue
                    txt = " ".join(p.get_text(" ", strip=True).split())
                    if len(txt) < 25 or is_boilerplate(txt) or is_author_credit_line(txt):
                        continue
                    link_chars = sum(len(a.get_text(" ", strip=True)) for a in p.find_all("a"))
                    if link_chars > len(txt) * 0.7:
                        continue
                    if txt == title:
                        continue
                    paras.append(txt)
                if paras:
                    candidates.append("\n\n".join(paras))

            for sel in ARTICLE_BODY_SELECTORS:
                for node in soup.select(sel):
                    collect_paragraphs(node)

            if not candidates:
                for node in soup.find_all(["article", "main"]):
                    collect_paragraphs(node)

            if not candidates:
                collect_paragraphs(soup)

            if candidates:
                body = max(candidates, key=len)

        if not body:
            og_desc = soup.find("meta", attrs={"property": "og:description"})
            if og_desc and og_desc.get("content"):
                desc = " ".join(og_desc["content"].split()).strip()
                if len(desc) >= 40 and desc != title and not is_boilerplate(desc) and not is_author_credit_line(desc):
                    body = desc

        if body:
            cleaned_paras = [
                p.strip() for p in body.split("\n\n")
                if p.strip() and not is_author_credit_line(p)
            ]
            body = "\n\n".join(cleaned_paras)

        return {
            "ok": True,
            "title": title,
            "body": body[:MAX_ARTICLE_CHARS],
            "published_dt": pub_dt,
        }
    except Exception as e:
        print(f"Error fetching {url}: {type(e).__name__}: {e}")
        return {
            "ok": False,
            "title": item["title"],
            "body": "",
            "published_dt": item.get("published_dt"),
        }


def find_foreign_script_leaks(text):
    if not text:
        return []
    return list(dict.fromkeys(FOREIGN_WORD_RE.findall(text)))


def normalize_georgian_text(text, src_text=""):
    if not text:
        return ""
    text = text.replace("\u058A", "-").replace("\u055D", ",").replace("\u0589", ".")
    text = re.sub(r"ეროვნული\s+ასაბლე", "ეროვნული ასამბლე", text)
    if re.search(r"թրիփփ|tripp", src_text, re.IGNORECASE):
        text = re.sub(r"(?<![A-Za-z])TRIP(?![A-Za-z])", "TRIPP", text)
    if re.search(r"եատմ|եվրասիական տնտեսական միությ", src_text, re.IGNORECASE):
        text = re.sub(r"(?:^|(?<=[\s„\"(]))(?:ეაეკ|ეაკ)(?=$|[\s\-–—,.:;)\"“])", "ეეკ", text)
    lines = [
        ln for ln in text.splitlines()
        if not (len(ln.strip()) <= 100 and KA_CREDIT_LINE_RE.match(ln.strip()))
    ]
    cleaned = "\n".join(lines).strip()
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned


def parse_translation_output(raw):
    first_line, _, rest = raw.partition("\n")
    first_clean = first_line.strip().strip("*#` ")
    if first_clean.upper().startswith("TITLE:"):
        ka_title = first_clean.split(":", 1)[1].strip()
        ka_body = rest.strip()
    else:
        ka_title = first_clean
        ka_body = rest.strip()
    return {"title": ka_title, "body": ka_body}


def call_gemini_single_model(client, model_name, prompt, exhausted_models, retries=1):
    if model_name in exhausted_models:
        return None
    timeout_ms = MODEL_TIMEOUTS_MS.get(model_name, DEFAULT_MODEL_TIMEOUT_MS)
    req_config = types.GenerateContentConfig(
        http_options=types.HttpOptions(
            timeout=timeout_ms,
            retry_options=types.HttpRetryOptions(attempts=1),
        )
    )
    for attempt in range(retries):
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=req_config,
            )
            if response and response.text:
                print(f"Success with model: {model_name}")
                return response.text.strip()
        except Exception as e:
            err_str = str(e)
            print(
                f"Model {model_name} (attempt {attempt + 1}/{retries}, timeout={timeout_ms // 1000}s) failed: "
                f"{err_str[:250]}"
            )
            if (
                "429" in err_str
                or "RESOURCE_EXHAUSTED" in err_str
                or "404" in err_str
                or "NOT_FOUND" in err_str
                or "400" in err_str
                or "INVALID_ARGUMENT" in err_str
                or "not supported" in err_str.lower()
            ):
                exhausted_models.add(model_name)
                print(f"Model marked unavailable for this run: {model_name}")
                break
            if attempt < retries - 1:
                time.sleep(3 * (attempt + 1))
    return None


def call_gemini_models(client, models, prompt, exhausted_models, retries_per_model=2):
    for model_name in models:
        res = call_gemini_single_model(client, model_name, prompt, exhausted_models, retries=retries_per_model)
        if res:
            return res
    print("Զգուշացում․ չհաջողվեց ստանալ պատասխան մոդելներից։")
    return None


def select_important_news(client, filter_models, news_items, exhausted_models):
    if not news_items:
        return []

    numbered = "\n".join(
        f"{idx}. {item['title']}" for idx, item in enumerate(news_items, 1)
    )

    prompt = f"""
Դու «Արմենպրես» լրատվական գործակալության վրացալեզու խմբագրության ավագ խմբագիրն ես։
Ստորև տրված են «Արմենպրես»-ի հայերեն լրահոսի թարմ վերնագրերը։ Ընտրիր ԽԻՍՏ ընտրողական՝ ՄԻԱՅՆ իսկապես կարևոր լուրերը (առավելագույնը {MAX_SELECTED_NEWS} հատ), որոնք արժե թարգմանել վրացերեն։ Եթե այս ցանկում կարևոր լուրը 1–2 հատ է կամ չկա, արհեստականորեն մի՛ ավելացրու լուրեր քանակ լրացնելու համար։

ՀԱՊԱՎՈՒՄՆԵՐԻ ՏԵՂԵԿԱՏՈՒ (վերնագրերը ճիշտ հասկանալու համար)․
- ԱԳՄԱ = ՀՀ արտաքին գործերի և միջազգային առևտրի նախարարություն
- ՊՆ = ՀՀ պաշտպանության նախարարություն
- ԱԽ = Անվտանգության խորհուրդ
- ԱԺ = Ազգային ժողով
- ՍԾՏՀԿ = Սևծովյան տնտեսական համագործակցության կազմակերպություն
- ՀԱՕԿ = Հայաստանի ազգային օլիմպիական կոմիտե

ԸՆՏՐԵԼՈՒ ԱՌԱՋՆԱՀԵՐԹՈՒԹՅՈՒՆՆԵՐԸ․
1. Հայաստան–Վրաստան և տարածաշրջանային օրակարգ (ամենաբարձր առաջնահերթություն)՝ Հայաստան–Վրաստան հարաբերություններ, պաշտոնական այցեր ու հանդիպումներ, առևտուր, տուրիզմ, տրանսպորտ ու լոգիստիկա (Վերին Լարսի կամ դեպի Վրաստան միջպետական ճանապարհների փակում/բացում, Բագրատաշեն–Սադախլո, Սև ծովի նավահանգիստներ, ավիաչվերթներ), էներգետիկա, մշակութային կամ սպորտային համատեղ իրադարձություններ, Հարավային Կովկասի խաղաղության գործընթաց, Հայաստան–Ադրբեջան, Հայաստան–Թուրքիա, Հայաստան–Իրան պաշտոնական/քաղաքական զարգացումներ, տարածաշրջանային կապուղիներ («Խաղաղության խաչմերուկ», TRIPP/«Թրամփի ուղի», Միջին միջանցք)։
2. Հայաստանի արտաքին հարաբերությունները ԲՈԼՈՐ երկրների ու միջազգային կառույցների հետ՝ Հայաստանի դիվանագիտական, քաղաքական, առևտրատնտեսական ու պաշտպանական պաշտոնական այցերը, հանդիպումները, համաձայնագրերն ու հայտարարությունները աշխարհի ՑԱՆԿԱՑԱԾ երկրի կամ միջազգային կառույցի հետ (ԵՄ, ԱՄՆ, ՌԴ, Չինաստան, Հնդկաստան, Մերձավոր Արևելք, Աֆրիկա, Ասիա, Եվրոպա և այլն՝ այդ թվում ԱԳՄԱ նախարարի, փոխնախարարների ու դեսպանների մակարդակով), ինչպես նաև պետությունների ղեկավարների՝ քաղաքական կամ ռազմավարական ուղերձ պարունակող շնորհավորագրերը։
3. Ռազմավարական անվտանգություն և բարձր մակարդակի պետական իրադարձություններ (ՄԻԱՅՆ խոշոր)՝ ռազմական կամ սահմանային անվտանգության լուրջ իրադարձություններ (ՊՆ կարևոր հաղորդագրություններ, ԱԽ նիստեր), ՀՀ վարչապետի կամ նախագահի առանցքային քաղաքական հայտարարություններ, համազգային ընտրություններ/հանրաքվե, խոշոր միջազգային ներդրումային, էներգետիկ կամ ռազմավարական ենթակառուցվածքային նախագծեր։
4. Խոշոր սպորտային և մշակութային իրադարձություններ՝ աշխարհի և Եվրոպայի առաջնություններ, Օլիմպիական խաղեր, միջազգային մրցաշարերում մեդալներ ու ռեկորդներ (ծանրամարտ, ըմբշամարտ, շախմատ, մարմնամարզություն, ազգային հավաքականներ), խոշոր մշակութային փառատոներ, միջազգային մրցանակներ, պրեմիերաներ, գրական ու թանգարանային նշանակալի իրադարձություններ։

ԽԻՍՏ ԲԱՑ ԹՈՂՆԵԼ (ՉԸՆՏՐԵԼ)․
- Կառավարության ու նախարարությունների ներքին վարչական, բյուրոկրատական ու տեխնիկական որոշումներ և կարգավորումներ (օր.՝ պետական գնումների կանոններ կամ ԱԲ ներդրում գնումներում, ներքին թվայնացում, հաշվառման/լիցենզավորման/հարկային ընթացակարգային մանր փոփոխություններ, դպրոցների կամ փողոցների վերանորոգում, համայնքային հարցեր)։
- ԱԱԾ-ի, Ոստիկանության, Քննչական կամ Հակակոռուպցիոն կոմիտեի առօրյա քրեական, կոռուպցիոն, գույքային կամ մաքսանենգության հաղորդագրություններ՝ ներառյալ սահմանն ապօրինի հատելու և ծխախոտ/ապրանք տեղափոխելու դեպքերն ու ձերբակալությունները (նույնիսկ եթե դեպքը հայ–թուրքական կամ հայ–վրացական սահմանին է)։
- Կենցաղային պատահարներ, ՃՏՊ-ներ, հրդեհներ, սովորական եղանակի տեսություն (բացառությամբ Վերին Լարսի կամ դեպի Վրաստան ճանապարհի փակման/բացման), փոխարժեքներ, միջոցառումների անոնսներ, հասարակ շնորհավորագրեր, կորպորատիվ/գովազդային հաղորդագրություններ։
- Առօրյա կամ երկրորդական սպորտային արդյունքներ (առանց խոշոր միջազգային մեդալի/ռեկորդի կամ Վրաստանի հետ կապի)։
- Զուտ արտասահմանյան մանր պատահարներ ու երկրորդական լուրեր, որոնք Հայաստանի և Հարավային Կովկասի հետ որևէ առնչություն չունեն։

ՊԱՏԱՍԽԱՆԻ ՁԵՎԱՉԱՓԸ․
Վերադարձրու ՄԻԱՅՆ JSON զանգված՝ ընտրված լուրերի համարներով (օրինակ՝ [1, 4])։ Եթե ոչ մի կարևոր լուր չկա, վերադարձրու []։ Ոչ մի այլ տեքստ կամ բացատրություն մի՛ գրիր։

Լուրերի ցանկ․
{numbered}
"""
    raw = call_gemini_models(client, filter_models, prompt, exhausted_models, retries_per_model=2)
    if raw is None:
        return None

    m = re.search(r"\[[\s\d,]*\]", raw)
    if not m:
        print(f"Selection parse fallback (raw={raw[:120]!r})")
        return None

    try:
        idxs = json.loads(m.group(0))
    except Exception:
        return None

    selected = []
    seen_idx = set()
    for i in idxs:
        if isinstance(i, int) and 1 <= i <= len(news_items) and i not in seen_idx:
            seen_idx.add(i)
            selected.append(news_items[i - 1])
            if len(selected) >= MAX_SELECTED_NEWS:
                break
    return selected


def build_translation_prompt(kind_label_hy, title, body):
    body_block = body if body else "(Միայն վերնագիր է՝ հիմնական տեքստ չկա)"
    return f"""
Թարգմանիր ստորև տրված «Արմենպրես» լրատվական գործակալության հայերեն նյութը վրացերեն։

ԽՄԲԱԳՐԱԿԱՆ ԵՎ ԼԵԶՎԱԿԱՆ ՊԱՀԱՆՋՆԵՐ․
- Առաջնորդվիր վրացական մամուլի և հրապարակախոսության բնական լեզվամտածողությամբ։
- Խուսափիր տառացի թարգմանությունից․ օգտագործիր վրացերենին բնորոշ բնական դարձվածքներ, բայական կառույցներ և շարահյուսություն՝ միաժամանակ ԱՆՓՈՓՈԽ պահելով բնագրի ձևը, պարբերությունների կառուցվածքը, փաստերը, թվերը, ամսաթվերը, մեջբերումներն ու բովանդակությունը։
- ԽԻՍՏ ՊԱՀԱՆՋ․ ողջ թարգմանությունը գրիր ԲԱՑԱՌԱՊԵՍ վրացերեն (մխեդրուլի) տառերով։ Ոչ մի հայերեն տառ և ոչ մի ռուսերեն/կիրիլիցա տառ չթողնես վրացերեն բառերի մեջ կամ առանձին։ Հատուկ ուշադրություն դարձրու անձնանունների, ազգանունների, փողոցների անվանումների և կազմակերպությունների ամբողջական վրացականացմանը (օր.՝ დურიანი, არეიანი, ვარდაპეტიანი, აგათანგეღოსი, თოვმასიანი, ბადალიანი)։
- Վրացի պաշտոնյաների, քաղաքական գործիչների և տեղանունների անունները վերականգնիր ճշգրիտ վրացերեն գրությամբ (օր.՝ Գիորգի Գվարաքիձե → გიორგი გვარაქიძე)։
- Թարգմանության մեջ ՄԻ՛ ավելացրու հեղինակի կամ լուսանկարչի անուն/տող (մի՛ գրիր „ფოტო:“, „ავტორი:“, „ავტორი/ფოტო:“)։
- Եթե տեքստը միայն վերնագիր է (լուսանկար կամ տեսանյութ առանց նկարագրության), թարգմանիր ՄԻԱՅՆ վերնագիրը՝ առանց որևէ բան հորինելու կամ ավելացնելու։
- Առանց էմոջիների, առանց markdown նշանների (** կամ ##), առանց մեկնաբանությունների։

ՊԱՐՏԱԴԻՐ ՏԵՐՄԻՆԱԲԱՆԱԿԱՆ ԲԱՌԱՐԱՆ (ճշգրիտ պահպանիր այս համարժեքները՝ վրացերենում հոլովելով ըստ նախադասության քերականության).
{GLOSSARY_TEXT}

ՊԱՏԱՍԽԱՆԻ ՁԵՎԱՉԱՓԸ․
Առաջին տողում գրիր վրացերեն վերնագիրը՝ սկսելով TITLE: բառով․
TITLE: <վրացերեն վերնագիրը>

Եթե հիմնական տեքստ կա, թող մեկ դատարկ տող և նոր գրիր թարգմանված վրացերեն տեքստը։

Բաժին՝ {kind_label_hy}
Վերնագիր՝ {title}
Տեքստ՝
{body_block}
"""


def build_repair_prompt(kind_label_hy, title, body, bad_output, leaked_words):
    bad_str = ", ".join(leaked_words[:20])
    body_block = body if body else "(Միայն վերնագիր է՝ հիմնական տեքստ չկա)"
    return f"""
Ստորև քո նախորդ վրացերեն թարգմանության մեջ սխալմամբ հայտնվել են հայերեն կամ կիրիլիցա տառեր այս բառերում՝ {bad_str}։

ՎԵՐԱԽՄԲԱԳՐԻՐ և տուր ամբողջական մաքուր վրացերեն թարգմանությունը։
ԽԻՍՏ ԿԱՆՈՆՆԵՐ․
1. Թարգմանության մեջ ՉՊԵՏՔ է մնա ՈՉ ՄԻ հայերեն կամ կիրիլիցա տառ․ ամեն բառ, ազգանուն, տեղանուն և տերմին գրիր ԲԱՑԱՌԱՊԵՍ վրացերեն (մխեդրուլի) տառերով (թույլատրելի են միայն լատիներեն միջազգային հապավումները, օր.՝ TRIPP, EAEU, ICAO PKD, e-Gate, G20)։
2. ՄԻ՛ գրիր հեղինակի կամ լուսանկարչի տող։
3. Պահպանիր պարտադիր բառարանի համարժեքները․
{GLOSSARY_TEXT}

Պատասխանիր ՄԻԱՅՆ հետևյալ ձևաչափով․
TITLE: <մաքուր վրացերեն վերնագիրը>

<մաքուր վրացերեն տեքստը, եթե հիմնական տեքստ կա>

Բաժին՝ {kind_label_hy}
Հայերեն վերնագիր՝ {title}
Հայերեն տեքստ՝
{body_block}

Նախորդ թարգմանությունը (ուղղելու համար)․
TITLE: {bad_output['title']}

{bad_output['body']}
"""


def translate_to_georgian(client, translate_models, kind_label_hy, title, body, exhausted_models, repair_models=None):
    src_text = f"{title}\n{body}"
    base_prompt = build_translation_prompt(kind_label_hy, title, body)
    candidate_models = list(dict.fromkeys(list(translate_models) + list(repair_models or [])))

    last_bad_output = None
    last_leaks = None

    for model_name in candidate_models:
        if model_name in exhausted_models:
            continue

        prompt_to_send = (
            build_repair_prompt(kind_label_hy, title, body, last_bad_output, last_leaks)
            if last_bad_output is not None and last_leaks
            else base_prompt
        )
        raw = call_gemini_single_model(client, model_name, prompt_to_send, exhausted_models, retries=1)
        if not raw:
            continue

        parsed = parse_translation_output(raw)
        parsed["title"] = normalize_georgian_text(parsed["title"], src_text)
        parsed["body"] = normalize_georgian_text(parsed["body"], src_text)

        leaks = find_foreign_script_leaks(f"{parsed['title']}\n{parsed['body']}")
        if not leaks:
            return parsed

        print(f"Script leak detected ({model_name}): {leaks[:12]}")

        repair_prompt = build_repair_prompt(kind_label_hy, title, body, parsed, leaks)
        repaired_raw = call_gemini_single_model(client, model_name, repair_prompt, exhausted_models, retries=1)
        if repaired_raw:
            repaired = parse_translation_output(repaired_raw)
            repaired["title"] = normalize_georgian_text(repaired["title"], src_text)
            repaired["body"] = normalize_georgian_text(repaired["body"], src_text)
            leaks2 = find_foreign_script_leaks(f"{repaired['title']}\n{repaired['body']}")
            if not leaks2:
                print(f"Script leak repaired cleanly with model: {model_name}")
                return repaired
            print(f"Script leak persisted after repair ({model_name}): {leaks2[:12]}")
            last_bad_output, last_leaks = repaired, leaks2
        else:
            last_bad_output, last_leaks = parsed, leaks

    if last_leaks:
        print(f"Զգուշացում․ բոլոր մոդելներից հետո օտար տառեր մնացին ({last_leaks[:10]})՝ նյութը չի ուղարկվում։")
    return None


def send_telegram_chunked(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    ok = True
    remaining = text.strip()
    while remaining:
        if len(remaining) <= 4000:
            chunk, remaining = remaining, ""
        else:
            split_at = remaining.rfind("\n\n", 0, 4000)
            if split_at == -1:
                split_at = remaining.rfind("\n", 0, 4000)
            if split_at == -1:
                split_at = 4000
            tail = remaining[split_at:].strip()
            if len(tail) < 120 and tail.startswith("http"):
                alt_split = remaining.rfind("\n\n", 0, max(1, split_at - 1))
                if alt_split > 1500:
                    split_at = alt_split
            chunk, remaining = remaining[:split_at].strip(), remaining[split_at:].strip()

        try:
            resp = requests.post(
                url,
                json={
                    "chat_id": CHAT_ID,
                    "text": chunk,
                    "disable_web_page_preview": True,
                },
                timeout=20,
            )
            if resp.status_code != 200:
                print(f"Telegram send error: {resp.status_code} {resp.text[:300]}")
                ok = False
        except Exception as e:
            print(f"Telegram request failed: {type(e).__name__}")
            ok = False
    return ok


def send_bilingual_post(item, article, translated):
    pub_str = format_pub_time(article.get("published_dt") or item.get("published_dt"))
    header = f"[{item['label_hy']} / {item['label_ka']}]"
    if pub_str:
        header = f"{header} • {pub_str}"

    hy_parts = [header, "", "ՀԱՅԵՐԵՆ", article["title"]]
    if article["body"]:
        hy_parts.extend(["", article["body"]])
    hy_block = "\n".join(hy_parts).strip()

    ka_parts = ["ქართული", translated["title"]]
    if translated["body"]:
        ka_parts.extend(["", translated["body"]])
    ka_parts.extend(["", item["url"]])
    ka_block = "\n".join(ka_parts).strip()

    combined = f"{hy_block}\n\n{'─' * 24}\n\n{ka_block}"
    if len(combined) <= 4000:
        return send_telegram_chunked(combined)

    ok1 = send_telegram_chunked(hy_block)
    time.sleep(0.7)
    ok2 = send_telegram_chunked(f"{header}\n\n{ka_block}")
    return ok1 and ok2


if __name__ == "__main__":
    started = time.time()
    now_utc = datetime.now(timezone.utc)
    now_yerevan = now_utc.astimezone(YEREVAN_TZ)
    cutoff_utc = now_utc - timedelta(hours=LOOKBACK_HOURS)

    seen_list, seen_set = load_seen()

    feed_results = []
    with ThreadPoolExecutor(max_workers=len(FEEDS)) as executor:
        futures = [
            executor.submit(scan_feed_page, cfg, cutoff_utc, now_yerevan, seen_set)
            for cfg in FEEDS
        ]
        for f in as_completed(futures):
            feed_results.append(f.result())

    for res in feed_results:
        if res["ok"]:
            print(f"FEED OK {res['kind']}: total={res['total']}, fresh={len(res['items'])}")
            for old_k in res["old_keys"]:
                add_seen(old_k, seen_list, seen_set)
        else:
            print(f"FEED FAIL {res['kind']}: {res['error']}")

    kind_priority = {"photo": 0, "video": 1, "news": 2}
    feed_results.sort(key=lambda r: kind_priority.get(r["kind"], 9))

    mandatory_items = []
    news_candidates = []
    batch_keys = set()

    for res in feed_results:
        for item in res["items"]:
            key = item["seen_key"]
            if key in batch_keys:
                continue
            batch_keys.add(key)
            if item["force_include"]:
                mandatory_items.append(item)
            else:
                news_candidates.append(item)

    if not mandatory_items and not news_candidates:
        save_seen(seen_list)
        print(f"Արմենպրեսում նոր հրապարակումներ չկան։ ({time.time() - started:.1f} վրկ)")
        raise SystemExit(0)

    client = genai.Client(
        api_key=GEMINI_API_KEY,
        http_options=types.HttpOptions(
            timeout=DEFAULT_MODEL_TIMEOUT_MS,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )
    exhausted_models = set()

    selected_news = []
    if news_candidates:
        selection = select_important_news(client, FILTER_MODELS, news_candidates, exhausted_models)
        if selection is None:
            print("Լրահոսի զտումը ժամանակավորապես ձախողվեց․ թեկնածուները կստուգվեն հաջորդ գործարկմանը։")
        else:
            selected_news = selection
            selected_keys = {x["seen_key"] for x in selected_news}
            for cand in news_candidates:
                if cand["seen_key"] not in selected_keys:
                    add_seen(cand["seen_key"], seen_list, seen_set)
            print(
                f"Լրահոսի զտում․ թեկնածու={len(news_candidates)}, "
                f"ընտրվեց={len(selected_news)}, բաց թողնվեց={len(news_candidates) - len(selected_news)}"
            )

    to_process = mandatory_items + selected_news
    if not to_process:
        save_seen(seen_list)
        print(f"Այս գործարկման ընթացքում ընտրված նոր նյութ չկա։ ({time.time() - started:.1f} վրկ)")
        raise SystemExit(0)

    print(
        f"Մշակման ենթակա՝ {len(to_process)} նյութ "
        f"(պարտադիր ֆոտո/վիդեո={len(mandatory_items)}, ընտրված լուր={len(selected_news)})։"
    )

    limited_batch = to_process[:MAX_ARTICLES_PER_RUN]
    fetched_map = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        fut_to_item = {
            executor.submit(fetch_armenpress_article, item, now_yerevan): item
            for item in limited_batch
        }
        for fut in as_completed(fut_to_item):
            it = fut_to_item[fut]
            fetched_map[it["seen_key"]] = fut.result()

    sent_count = 0
    skipped_old = 0
    for item in limited_batch:
        article = fetched_map[item["seen_key"]]
        pub_dt = article.get("published_dt")
        if pub_dt is not None and pub_dt < cutoff_utc:
            skipped_old += 1
            add_seen(item["seen_key"], seen_list, seen_set)
            continue

        if item["kind"] in ("photo", "video"):
            models_for_item = MEDIA_TRANSLATE_MODELS
            repair_for_item = MEDIA_REPAIR_MODELS
        else:
            models_for_item = NEWS_TRANSLATE_MODELS
            repair_for_item = None

        translated = translate_to_georgian(
            client,
            models_for_item,
            item["label_hy"],
            article["title"],
            article["body"],
            exhausted_models,
            repair_models=repair_for_item,
        )
        if not translated:
            continue

        if send_bilingual_post(item, article, translated):
            add_seen(item["seen_key"], seen_list, seen_set)
            save_seen(seen_list)
            sent_count += 1
            time.sleep(1)

    save_seen(seen_list)
    print(
        f"Ավարտվեց՝ ուղարկվեց {sent_count}, հին/բաց թողնված={skipped_old}, "
        f"սպառված մոդելներ={sorted(exhausted_models)}, ընդամենը {time.time() - started:.1f} վրկ։"
    )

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
MAX_ARTICLES_PER_RUN = 15   # Կես ժամը մեկ ռեժիմում մեկ գործարկման առավելագույն քանակը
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
    "gemini-3.1-flash-lite",
    "gemini-3.5-flash-lite",
]

# 2-րդ փուլ՝ բարձրորակ թարգմանություն վրացերեն
TRANSLATE_MODELS = [
    "gemini-helium",
    "gemini-3.8-flash",
    "gemini-4-hydrogen",
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.1-flash-lite",
    "gemini-3.5-flash-lite",
]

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


def extract_photo_author_from_card(card_raw_text, h1_title):
    if not card_raw_text or not h1_title:
        return ""
    idx = card_raw_text.find(h1_title[:25])
    if idx <= 0:
        return ""
    prefix = card_raw_text[:idx].strip()
    prefix = re.sub(r"^(?:Լուսանկար|Տեսանյութ)\s+", "", prefix).strip()
    if re.fullmatch(r"[Ա-Ֆա-ֆև]+\s+[Ա-Ֆա-ֆև]+", prefix) and 5 <= len(prefix) <= 45:
        return prefix
    return ""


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

            # Ամսաթիվը նախ ստուգում է հենց հղման տեքստում, ապա միայն անմիջական ծնողում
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
                    "card_raw_text": a_text[:300],
                    "published_dt": pub_dt,
                }
            else:
                if len(a_text) > len(prev["card_raw_text"]):
                    prev["card_raw_text"] = a_text[:300]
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

        # Ամենաթարմ ID-ներն առաջինը (որ սլայդերի հին նյութերը դուրս չմղեն նորերը)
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
    kind = item["kind"]
    try:
        resp = smart_get(url)
        if resp.status_code != 200:
            print(f"Article HTTP {resp.status_code}: {url}")
            return {
                "ok": False,
                "title": item["title"],
                "body": "",
                "author": "",
                "published_dt": item.get("published_dt"),
            }

        soup = BeautifulSoup(resp.content, "html.parser")
        json_ld = extract_json_ld(soup)

        # 1. Մաքուր վերնագիր (H1)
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

        # 2. Ամսաթիվ
        pub_dt = None
        if json_ld:
            pub_dt = parse_iso_datetime(json_ld.get("datePublished") or json_ld.get("uploadDate"))
        if pub_dt is None:
            meta_pub = soup.find("meta", attrs={"property": "article:published_time"})
            if meta_pub and meta_pub.get("content"):
                pub_dt = parse_iso_datetime(meta_pub["content"])
        if pub_dt is None:
            top_text = ""
            if h1 and h1.parent:
                top_text = " ".join(h1.parent.get_text(" ", strip=True).split())
            pub_dt = parse_armenian_datetime(top_text, now_yerevan) or item.get("published_dt")

        # 3. Հեղինակ / լուսանկարիչ
        author = ""
        if json_ld and json_ld.get("author"):
            auth_val = json_ld["author"]
            if isinstance(auth_val, dict):
                author = str(auth_val.get("name", "")).strip()
            elif isinstance(auth_val, list) and auth_val:
                first_a = auth_val[0]
                author = str(first_a.get("name", "") if isinstance(first_a, dict) else first_a).strip()
            elif isinstance(auth_val, str):
                author = auth_val.strip()
        if author.lower() in ("armenpress", "արմենպրես", "«արմենպրես»"):
            author = ""
        if not author and kind == "photo":
            author = extract_photo_author_from_card(item.get("card_raw_text", ""), title)

        # 4. Հոդվածի հիմնական տեքստ (առանց հարակից նյութերի ցանկի)
        body = ""
        if json_ld and json_ld.get("articleBody"):
            raw_body = str(json_ld["articleBody"]).strip()
            if len(raw_body) >= 60:
                lines = [ln.strip() for ln in raw_body.splitlines() if ln.strip() and not is_boilerplate(ln)]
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
                    if len(txt) < 25 or is_boilerplate(txt):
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

        # Լուսանկարի/տեսանյութի դեպքում՝ եթե body չկա, ստուգում է og:description-ը (առանց ընդհանուր կայքի տեքստի)
        if not body:
            og_desc = soup.find("meta", attrs={"property": "og:description"})
            if og_desc and og_desc.get("content"):
                desc = " ".join(og_desc["content"].split()).strip()
                if len(desc) >= 40 and desc != title and not is_boilerplate(desc):
                    body = desc

        return {
            "ok": True,
            "title": title,
            "body": body[:MAX_ARTICLE_CHARS],
            "author": author,
            "published_dt": pub_dt,
        }
    except Exception as e:
        print(f"Error fetching {url}: {type(e).__name__}: {e}")
        return {
            "ok": False,
            "title": item["title"],
            "body": "",
            "author": "",
            "published_dt": item.get("published_dt"),
        }


def call_gemini_models(client, models, prompt, exhausted_models, retries_per_model=2):
    last_err = None
    for model_name in models:
        if model_name in exhausted_models:
            continue
        for attempt in range(retries_per_model):
            try:
                response = client.models.generate_content(
                    model=model_name,
                    contents=prompt,
                )
                if response and response.text:
                    print(f"Success with model: {model_name}")
                    return response.text.strip()
            except Exception as e:
                err_str = str(e)
                print(
                    f"Model {model_name} (attempt {attempt + 1}/{retries_per_model}) failed: "
                    f"{err_str[:250]}"
                )
                last_err = e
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
                if attempt < retries_per_model - 1:
                    time.sleep(4 * (attempt + 1))
                else:
                    time.sleep(1)

    print(f"Զգուշացում․ չհաջողվեց ստանալ պատասխան մոդելներից։ Վերջին սխալը՝ {last_err}")
    return None


def select_important_news(client, filter_models, news_items, exhausted_models):
    if not news_items:
        return []

    numbered = "\n".join(
        f"{idx}. {item['title']}" for idx, item in enumerate(news_items, 1)
    )

    prompt = f"""
Դու «Արմենպրես» լրատվական գործակալության վրացալեզու խմբագրության ավագ խմբագիրն ես։
Ստորև տրված են «Արմենպրես»-ի հայերեն լրահոսի թարմ վերնագրերը։ Ընտրիր ՄԻԱՅՆ այն լուրերը (առավելագույնը {MAX_SELECTED_NEWS} հատ), որոնք արժե թարգմանել վրացերեն։

ԸՆՏՐԵԼՈՒ ԱՌԱՋՆԱՀԵՐԹՈՒԹՅՈՒՆՆԵՐԸ․
1. Վրացական լսարանին անմիջականորեն հետաքրքիր նյութեր՝ Հայաստան–Վրաստան հարաբերություններ, պաշտոնական այցեր ու հանդիպումներ, առևտուր, տուրիզմ, տրանսպորտ ու լոգիստիկա (Վերին Լարս, Բագրատաշեն–Սադախլո, Սև ծովի նավահանգիստներ, ավիաչվերթներ), էներգետիկա, մշակութային կամ սպորտային համատեղ իրադարձություններ։
2. Հայաստանի և տարածաշրջանի կարևոր պաշտոնական լուրեր՝ ՀՀ վարչապետի, նախագահի, ԱԺ-ի, ԱԳՆ-ի, կառավարության առանցքային հայտարարություններն ու որոշումները, Հարավային Կովկասի խաղաղության գործընթացը, Հայաստան–Ադրբեջան, Հայաստան–Թուրքիա, Հայաստան–Իրան, Հայաստան–ԱՄՆ/ԵՄ/ՌԴ կարևոր զարգացումները, տարածաշրջանային կապուղիները («Խաղաղության խաչմերուկ», TRIPP/«Թրամփի ուղի», Միջին միջանցք), խոշոր տնտեսական, ներդրումային և ենթակառուցվածքային նորությունները։

ԽԻՍՏ ԲԱՑ ԹՈՂՆԵԼ (ՉԸՆՏՐԵԼ)․
- Եղանակի տեսություն, փոխարժեքներ, միջոցառումների անոնսներ, շնորհավորագրեր, կորպորատիվ/գովազդային մանր հաղորդագրություններ։
- Մանր կենցաղային/քրեական պատահարներ, ճանապարհատրանսպորտային պատահարներ, հրդեհներ (եթե միջպետական կամ խոշոր ազգային նշանակություն չունեն)։
- Համայնքային մանր լուրեր, առօրյա սպորտային արդյունքներ (եթե խոշոր միջազգային հաղթանակ կամ Վրաստանի հետ կապված չէ)։
- Հայաստանին ու տարածաշրջանին չվերաբերող արտասահմանյան մանր պատահարներ ու երկրորդական լուրեր։

ՊԱՏԱՍԽԱՆԻ ՁԵՎԱՉԱՓԸ․
Վերադարձրու ՄԻԱՅՆ JSON զանգված՝ ընտրված լուրերի համարներով (օրինակ՝ [1, 4, 9])։ Եթե ոչ մի կարևոր լուր չկա, վերադարձրու []։ Ոչ մի այլ տեքստ կամ բացատրություն մի՛ գրիր։

Լուրերի ցանկ․
{numbered}
"""
    raw = call_gemini_models(client, filter_models, prompt, exhausted_models)
    if not raw:
        return []

    m = re.search(r"\[[\s\d,]*\]", raw)
    if not m:
        print(f"Selection parse fallback (raw={raw[:120]!r})")
        return []

    try:
        idxs = json.loads(m.group(0))
    except Exception:
        return []

    selected = []
    seen_idx = set()
    for i in idxs:
        if isinstance(i, int) and 1 <= i <= len(news_items) and i not in seen_idx:
            seen_idx.add(i)
            selected.append(news_items[i - 1])
            if len(selected) >= MAX_SELECTED_NEWS:
                break
    return selected


def translate_to_georgian(client, translate_models, kind_label_hy, title, body, author, exhausted_models):
    author_line = f"\nՀեղինակ/լուսանկարիչ՝ {author}" if author else ""
    body_block = body if body else "(Միայն վերնագիր է՝ հիմնական տեքստ չկա)"

    prompt = f"""
Թարգմանիր ստորև տրված «Արմենպրես» լրատվական գործակալության հայերեն նյութը վրացերեն։

ԽՄԲԱԳՐԱԿԱՆ ԵՎ ԼԵԶՎԱԿԱՆ ՊԱՀԱՆՋՆԵՐ․
- Առաջնորդվիր վրացական մամուլի և հրապարակախոսության բնական լեզվամտածողությամբ։
- Խուսափիր տառացի թարգմանությունից․ օգտագործիր վրացերենին բնորոշ բնական դարձվածքներ, բայական կառույցներ և շարահյուսություն՝ միաժամանակ ԱՆՓՈՓՈԽ պահելով բնագրի ձևը, պարբերությունների կառուցվածքը, փաստերը, թվերը, ամսաթվերը, մեջբերումներն ու բովանդակությունը։
- Ոչ մի հայերեն տառ չթողնես վրացերեն տեքստում։ Անձնանունները, պաշտոնները, տեղանուններն ու կառույցների անվանումները գրիր վրացերենում ընդունված ճշգրիտ ձևերով (օր.՝ «Արմենպրես» → „არმენპრესი“, «Խաղաղության խաչմերուկ» → „მშვიდობის გზაჯვარედინი“, «Թրամփի ուղի» → „ტრამპის მარშრუტი“ / „ტრამპის გზა“, միջազգային հապավումները՝ ըստ վրացական մամուլում ընդունված ձևի)։
- Եթե տեքստը միայն վերնագիր է (օրինակ՝ լուսանկար կամ տեսանյութ առանց նկարագրության), թարգմանիր ՄԻԱՅՆ վերնագիրը (և լուսանկարչի/հեղինակի անունը, եթե տրված է՝ «ფოტო: <անուն>»)՝ առանց որևէ բան հորինելու կամ ավելացնելու։
- Առանց էմոջիների, առանց markdown նշանների (** կամ ##), առանց մեկնաբանությունների։

ՊԱՏԱՍԽԱՆԻ ՁԵՎԱՉԱՓԸ․
Առաջին տողում գրիր վրացերեն վերնագիրը՝ սկսելով TITLE: բառով․
TITLE: <վրացերեն վերնագիրը>

Եթե հիմնական տեքստ կամ լուսանկարչի անուն կա, թող մեկ դատարկ տող և նոր գրիր թարգմանված վրացերեն տեքստը։

Բաժին՝ {kind_label_hy}
Վերնագիր՝ {title}{author_line}
Տեքստ՝
{body_block}
"""
    raw = call_gemini_models(client, translate_models, prompt, exhausted_models)
    if not raw:
        return None

    first_line, _, rest = raw.partition("\n")
    first_clean = first_line.strip().strip("*#` ")
    if first_clean.upper().startswith("TITLE:"):
        ka_title = first_clean.split(":", 1)[1].strip()
        ka_body = rest.strip()
        return {"title": ka_title, "body": ka_body}

    return {"title": first_clean, "body": rest.strip()}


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
    header = f"[{item['label_hy']} / {item['label_ka']}]"

    hy_parts = [header, "", "ՀԱՅԵՐԵՆ", article["title"]]
    if article["body"]:
        hy_parts.extend(["", article["body"]])
    if article["author"]:
        hy_parts.extend(["", f"Լուսանկարը՝ {article['author']}"])
    hy_block = "\n".join(hy_parts).strip()

    ka_parts = ["ქართული", translated["title"]]
    if translated["body"]:
        ka_parts.extend(["", translated["body"]])
    ka_parts.extend(["", item["url"]])
    ka_block = "\n".join(ka_parts).strip()

    combined = f"{hy_block}\n\n{'─' * 24}\n\n{ka_block}"
    if len(combined) <= 4000:
        return send_telegram_chunked(combined)

    # Երկար նյութի դեպքում նախ ուղարկում է հայերեն բնագիրը, ապա՝ վրացերեն թարգմանությունը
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

    # Լուսանկար և Տեսանյութ բաժիններն ունեն առաջնահերթություն Լրահոսի նկատմամբ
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
            timeout=60000,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )
    exhausted_models = set()

    # Փուլ 1․ «Լրահոս»-ից կարևորների ընտրություն 1 հարցումով
    selected_news = []
    if news_candidates:
        selected_news = select_important_news(client, FILTER_MODELS, news_candidates, exhausted_models)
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

    # Փուլ 2․ ամբողջական էջերի բեռնում զուգահեռ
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

    # Փուլ 3․ թարգմանություն վրացերեն և ուղարկում Telegram
    sent_count = 0
    skipped_old = 0
    for item in limited_batch:
        article = fetched_map[item["seen_key"]]
        pub_dt = article.get("published_dt")
        if pub_dt is not None and pub_dt < cutoff_utc:
            skipped_old += 1
            add_seen(item["seen_key"], seen_list, seen_set)
            continue

        translated = translate_to_georgian(
            client,
            TRANSLATE_MODELS,
            item["label_hy"],
            article["title"],
            article["body"],
            article["author"],
            exhausted_models,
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

#!/usr/bin/env python3
from __future__ import annotations

import os
import re
import sys
import json
import math
import time
import uuid
import html
import signal as os_signal
import logging
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    import requests
    import ccxt
    import numpy as np
    import pandas as pd
except ImportError as _exc:
    print(f"Missing dependency: {_exc.name}\nInstall with: pip install ccxt pandas numpy requests")
    sys.exit(1)

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
    except Exception:
        pass

VERSION = "2.0"
BOT_NAME = "CROS v2"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
os.makedirs(DATA_DIR, exist_ok=True)


def _load_env(path: str) -> None:
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.split(" #", 1)[0].strip().strip("'\"")
            if k and k not in os.environ:
                os.environ[k] = v


_load_env(os.path.join(BASE_DIR, ".env"))


def env_str(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def env_int(key: str, default: int) -> int:
    try:
        return int(float(os.environ.get(key, default)))
    except (TypeError, ValueError):
        return default


def env_float(key: str, default: float) -> float:
    try:
        return float(os.environ.get(key, default))
    except (TypeError, ValueError):
        return default


def env_bool(key: str, default: bool) -> bool:
    val = os.environ.get(key)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


def env_list(key: str, default: str = "") -> List[str]:
    return [x.strip() for x in os.environ.get(key, default).split(",") if x.strip()]


class Config:
    TELEGRAM_TOKEN = env_str("TELEGRAM_BOT_TOKEN")
    ADMIN_IDS = list(dict.fromkeys(env_list("ADMIN_IDS", env_str("ADMIN_USER_ID"))))

    AI_API_URL = env_str("AI_API_URL")
    AI_API_KEY = env_str("AI_API_KEY")
    AI_API_STYLE = env_str("AI_API_STYLE", "openai").lower()
    AI_MODEL = env_str("AI_MODEL", "moonshotai/kimi-k3")
    AI_TIMEOUT = env_int("AI_TIMEOUT", 120)
    AI_RETRIES = env_int("AI_RETRIES", 2)
    AI_WORKERS = env_int("AI_WORKERS", 3)

    DATA_EXCHANGES = [x.lower() for x in env_list("DATA_EXCHANGES", "toobit,binance,mexc")]
    MARKET_TYPE = env_str("MARKET_TYPE", "swap").lower()
    QUOTE = "USDT"
    PAPER_FEE_PCT = env_float("PAPER_FEE_PCT", 0.05)

    DEFAULTS: Dict[str, Any] = {
        "symbols": [s.upper() for s in env_list("SYMBOLS", "BTC,ETH,SOL,BNB,XRP,DOGE")],
        "auto_discover_symbols": env_bool("AUTO_DISCOVER_SYMBOLS", False),
        "auto_discover_count": env_int("AUTO_DISCOVER_COUNT", 15),
        "leverage": env_int("LEVERAGE", 5),
        "min_confidence": env_int("MIN_CONFIDENCE", 60),
        "min_rr": env_float("MIN_RR", 1.1),
        "max_entry_deviation_pct": env_float("MAX_ENTRY_DEVIATION_PCT", 3.0),
        "signal_cooldown_minutes": env_int("SIGNAL_COOLDOWN_MINUTES", 15),
        "ai_flexibility": env_str("AI_FLEXIBILITY", "adaptive").lower(),
        "entry_order_type": env_str("ENTRY_ORDER_TYPE", "auto").lower(),
        "broadcast_signals": env_bool("BROADCAST_SIGNALS", True),
        "symbol_hours": {},
    }


try:
    from zoneinfo import ZoneInfo
    TEHRAN_TZ = ZoneInfo("Asia/Tehran")
except Exception:
    TEHRAN_TZ = timezone(timedelta(hours=3, minutes=30))


def now() -> datetime:
    return datetime.now(TEHRAN_TZ)


def now_str() -> str:
    return now().strftime("%Y-%m-%d %H:%M:%S")


def iso_to_dt(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=TEHRAN_TZ)
    except Exception:
        return None


LOG_FILE = os.path.join(DATA_DIR, "cros.log")
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")
_root = logging.getLogger()
_root.setLevel(logging.INFO)
_sh = logging.StreamHandler(sys.stdout)
_sh.setFormatter(_fmt)
_root.addHandler(_sh)
try:
    _fh = RotatingFileHandler(LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
    _fh.setFormatter(_fmt)
    _root.addHandler(_fh)
except Exception as _e:
    print(f"File logging disabled: {_e}")
for _noisy in ("urllib3", "ccxt"):
    logging.getLogger(_noisy).setLevel(logging.WARNING)
log = logging.getLogger("cros")


_FA_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")


def norm_digits(text: str) -> str:
    return (text or "").translate(_FA_DIGITS)


def esc(text: Any) -> str:
    return html.escape(str(text if text is not None else ""), quote=False)


def to_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(val) else None
    m = re.search(r"[-+]?\d+(?:\.\d+)?", norm_digits(str(val)).replace(",", ""))
    if not m:
        return None
    try:
        f = float(m.group(0))
        return f if math.isfinite(f) else None
    except ValueError:
        return None


def fmt_price(p: Optional[float]) -> str:
    if p is None or not math.isfinite(p):
        return "N/A"
    a = abs(p)
    if a >= 100:
        return f"{p:.2f}"
    if a >= 1:
        return f"{p:.4f}".rstrip("0").rstrip(".")
    if a >= 0.01:
        return f"{p:.5f}".rstrip("0").rstrip(".")
    return f"{p:.8f}".rstrip("0").rstrip(".")


def fmt_usd(v: float) -> str:
    return f"{'+' if v > 0 else ''}{v:,.2f}$"


def short_id() -> str:
    return uuid.uuid4().hex[:8]


def base_of(symbol: str) -> str:
    s = symbol.upper().strip().split("/")[0].split(":")[0]
    if s.endswith("USDT") and len(s) > 4:
        s = s[:-4]
    return s or symbol.upper()


class JsonStore:
    def __init__(self, filename: str, default: Any):
        self.path = os.path.join(DATA_DIR, filename)
        self.default = default
        self.lock = threading.RLock()

    def load(self) -> Any:
        with self.lock:
            if os.path.exists(self.path):
                try:
                    with open(self.path, "r", encoding="utf-8") as f:
                        return json.load(f)
                except Exception as exc:
                    log.error(f"[Store] Corrupt {self.path}: {exc}")
            return json.loads(json.dumps(self.default))

    def save(self, data: Any) -> None:
        with self.lock:
            tmp = f"{self.path}.{uuid.uuid4().hex[:6]}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2, default=str)
            os.replace(tmp, self.path)

    def update(self, fn: Callable[[Any], Any]) -> Any:
        with self.lock:
            data = self.load()
            result = fn(data)
            self.save(data)
            return result


class Settings:
    def __init__(self):
        self.store = JsonStore("settings.json", {})
        data = self.store.load()
        changed = False
        for k, v in Config.DEFAULTS.items():
            if k not in data:
                data[k] = v
                changed = True
        if changed:
            self.store.save(data)

    def get(self, key: str) -> Any:
        return self.store.load().get(key, Config.DEFAULTS.get(key))

    def set(self, key: str, value: Any) -> None:
        self.store.update(lambda d: d.__setitem__(key, value))

    def all(self) -> Dict[str, Any]:
        d = dict(Config.DEFAULTS)
        d.update(self.store.load())
        return d


DEFAULT_STRATEGIES: Dict[str, Any] = {
    "S1": {
        "id": "S1",
        "name": "Clean Spike + Fibonacci (0.618/0.786) + COP Block",
        "text": (
            "ما از تایم فریم های ۵ دقیقه و ۱۵ دقیقه و ۳۰ دقیقه استفاده میکنیم. از فیبوناچی در اعداد ۰ و ۰.۵ و ۰.۶۱۸ و ۰.۷۸۶ و ۱ استفاده میکنیم. "
            "اسپایک های تمیز رو بصورت دقیق شناسایی میکنیم طوری که نویز نداشته باشه. از (پایینترین/بالاترین) قیمتی که اسپایک شروع میشه تا پایان اسپایک رو "
            "از پایین به بالا و یا از بالا به پایین فیبوناچی رسم میکنیم (درصورتی که اسپایک نویزی داخلش وجود داشته باشه دیگه اسپایک محسوب نمیشه). "
            "نویز اسپایک: برای مثال در یک دنباله اسپایکی کندل های صعودی یک کندل نزولی ساخته میشه و با شدو یا بدنهش وضعیت higher high شدن های پی در پی رو خراب میکنه "
            "(درصورتی که کندلی که خود کندل یک کندل صعودی باشه دیگه نویز نیستش ولی اگر کندل نزولی باشه نویز محسوب میشه). "
            "دقت میکنیم که اسپایک بخشی از یک اسپایک بزرگتر در تایم فریم بالاتر نباشه درصورتی که بود تایم فریم بالاتر رو مبنا قرار میدیم برای فیبوناچی کشیدن "
            "(بالاترین تایم فریم ۳۰ دقیقه هستش و از اون بالاتر نمیریم). بعد از رسم فیبوناچی از اول تا اخر اسپایک بدون نویز ناحیه های COP رو مشخص میکنیم. "
            "نواحی COP: بلاک های دقیق مقاومت/حمایت استاتیک در ۳۰ کندل گذشته ی بازار (که در یک لبه بلاک بدنه کندل ها واکنش دادند و در لبه دیگر شدوها واکنش نشان دادند). "
            "بعد از مشخص کردن نواحی COP، در قیمتی که یکی از خطوط ۰.۶۱۸ و ۰.۷۸۶ فیبوناچی و یکی از بلاک های COP همزمان باهم مشترک شده اند را بعنوان قیمت entry اردر سل لیمیت یا بای لیمیت مشخص میکنیم "
            "(اگر هردوتاشون مشترک شدن قسمتی رو انتخاب میکنیم که بیشترین پرافیت رو بده). ناحیه ۱ فیبوناچی رو بعنوان قیمت برای TP مشخص میکنیم. "
            "چند پیپت پایینتر/فراتر از ناحیه کوچیکتر فیبوناچی SL رو قرار میدهیم (ورود در ۰.۶۱۸ -> استاپ کمی فراتر از ۰.۵ ؛ ورود در ۰.۷۸۶ -> استاپ کمی فراتر از ۰.۶۱۸). "
            "انقضای اردر لیمیت: اگر قیمت بدون اینکه به entry برسه به tp رسید ستاپ باطل میشه و باید اردر حذف شه."
        ),
        "rules": [
            "۱. شناسایی اسپایک تمیز بدون نویز (Clean Spike): در تایم‌فریم‌های 5m، 15m و 30m به دنبال لگ‌های حرکتی اسپایکی باشید که در روند صعودی کندل‌های متوالی Higher High بسازند و هیچ کندل نزولی (قرمز) توالی اسپایک را خراب نکرده باشد (کندل هم‌جهت حتی با شدو نویز محسوب نمی‌شود). همین منطق برعکس برای اسپایک نزولی (Lower Low متوالی بدون کندل صعودی مزاحم) برقرار است.",
            "۲. اولویت تایم‌فریم بالاتر (حداکثر تا 30m): بررسی کنید که آیا اسپایک فعلی زیرمجموعه‌ای از یک اسپایک بزرگ‌تر و تمیز در تایم‌فریم بالاتر (15m یا 30m) است یا خیر؛ در صورت وجود اسپایک تمیز در تایم بالاتر، فیبوناچی را روی تایم‌فریم بالاتر (حداکثر 30m) رسم کنید.",
            "۳. رسم فیبوناچی اسپایک (0, 0.5, 0.618, 0.786, 1): از نقطه شروع دقیق اسپایک (پایین‌ترین شدو در صعودی / بالاترین شدو در نزولی) تا انتهای اسپایک، سطوح فیبوناچی را محاسبه کنید (می‌توانید از سطوح آماده‌ی DETECTED_CLEAN_SPIKES در دیتا نیز کمک بگیرید).",
            "۴. تشخیص بلاک‌های استاتیک COP در ۳۰ کندل اخیر: نواحی حمایت/مقاومت استاتیکی که در ۳۰ کندل گذشته بین مرز بدنه کندل‌ها (Body) و مرز شدوها (Wick) شکل گرفته‌اند و واکنش داشته‌اند را مشخص کنید (می‌توانید از STATIC_COP_BLOCKS_30_BARS در دیتا و چارت استفاده کنید).",
            "۵. نقطه ورود بهینه (Buy Limit / Sell Limit): جایی که سطح 0.618 یا 0.786 فیبوناچی با یک ناحیه COP هم‌پوشانی یا نزدیکی معنادار دارد را به عنوان قیمت Entry سفارش لیمیت (یا مارکت اگر قیمت هم‌اکنون داخل همان ناحیه است) انتخاب کنید. اگر هر دو سطح 0.618 و 0.786 با COP هم‌پوشانی داشتند، سطحی را انتخاب کنید که بیشترین پرافیت و R/R را تا تارگت بدهد.",
            "۶. تعیین تارگت (TP) و استاپ‌لاس (SL): تارگت (TP) را روی تراز 1 فیبوناچی (سقف/کف اسپایک) قرار دهید. برای حد ضرر (SL)، چند پیپت فراتر از پله‌ی قبلی فیبوناچی قرار دهید (اگر ورود روی 0.618 است استاپ چند پیپت آن‌طرف‌تر از 0.5 باشد، و اگر ورود روی 0.786 است استاپ چند پیپت آن‌طرف‌تر از 0.618 باشد).",
            "۷. دیدگاه تریدر واقعی و پویا: با انعطاف یک تریدر حرفه‌ای به چارت نگاه کنید؛ هم‌پوشانی تقریبی سطوح فیبوناچی با زون COP کافی است و اگر ستاپ اسپایک + اصلاح به زون فیبو/COP شکل گرفته، سیگنال Limit (یا Market در صورت حضور قیمت در زون) صادر کنید. در صورت لمس TP قبل از فعال‌سازی Entry، ربات به صورت خودکار سفارش لیمیت را باطل و حذف می‌کند."
        ],
        "timeframes": ["30m", "15m", "5m"],
        "indicators": [{"name": "ATR", "period": 14}],
        "cycle_minutes": 5,
        "symbols": [],
        "direction": "both",
        "candles": 150,
        "sl_rule": "چند پیپت فراتر از سطح فیبوناچی قبلی (ورود در 0.618 -> استاپ کمی فراتر از 0.50 | ورود در 0.786 -> استاپ کمی فراتر از 0.618)",
        "tp_rule": "سطح 1.0 فیبوناچی (انتهای اسپایک) - ابطال خودکار سفارش در صورت لمس TP قبل از Entry",
        "tp_fractions": [1.0],
        "move_sl_to_be": True,
        "order_expiry_minutes": 180,
        "active": False
    },
    "S2": {
        "id": "S2",
        "name": "Wyckoff-Flow: Wyckoff + SMC/ICT + Orderflow (CVD & FRVP)",
        "text": (
            "ترکیب متدولوژی کلاسیک ریچارد وایکوف با ساختارهای مدرن اسمارت مانی (SMC/ICT) و ابزارهای جریان سفارشات (Orderflow: CVD & FRVP) در بازار کریپتو:\n"
            "۱. مرحله ۱ (بایاس کلان و قدرت نسبی گام ۱ و ۲ وایکوف): بررسی ساختار BTC در تایم‌فریم 1h/15m و سنجش قدرت/ضعف نسبی رمزارز نسبت به بیت‌کوین. برای Long به دنبال کوین‌هایی باشید که هنگام اصلاح BTC ریزش کمتری دارند و کف‌های بالاتر (HL) می‌سازند (حضور کامپوزیت من و جذب عرضه). برای Short کوین‌هایی را شکار کنید که در رالی‌های BTC ناتوان‌اند و سقف‌های پایین‌تر (LH) می‌سازند.\n"
            "۲. مرحله ۲ (محصور کردن تریدینگ رنج TR در فاز A و B + کالیبراسیون FRVP): تشخیص توقف روند با حجم سنگین SC (اوج فروش) یا BC (اوج خرید)، ترسیم مرزهای رنج با AR و ST (کف حمایت ICE و سقف مقاومت Creek) و محاسبه FRVP (POC، VAH، VAL) روی فاز A و B. تفکیک انباشت مجدد از توزیع: در انباشت/انباشت مجدد با پیشروی به نیمه دوم رنج نوسان و حجم در ریزش‌ها کاهش می‌یابد، کف‌های داخلی بالاتر (HL) شکل می‌گیرد و POC در نیمه پایینی رنج است و قیمت بالای آن تثبیت می‌دهد؛ در توزیع/توزیع مجدد نوسانات شدیدتر و حجم کندل‌های نزولی (SOW) بیشتر است، سقف‌های داخلی پایین‌تر (LH) به سمت ICE فشرده می‌شوند و POC در نیمه بالایی رنج است و قیمت زیر آن سر می‌خورد.\n"
            "۳. مرحله ۳ (شکار تله نقدینگی در فاز C: Turtle Soup + CVD Absorption): در خرید (Spring / Shakeout) نفوذ به زیر کف رنج (SSL Sweep) یا ساخت کف بالاتر کم‌حجم در شماتیک نوع ۲؛ در فروش (UT / UTAD) نفوذ به بالای سقف رنج (BSL Sweep) یا ساخت سقف پایین‌تر کم‌حجم در شماتیک نوع ۲. فیلتر طلایی قانون تلاش در برابر نتیجه: حجم بالا و فشار در CVD اما عدم ادامه مسیر و بازگشت سریع کندل به داخل رنج (بالای VAL در خرید / زیر VAH در فروش) که نشانه جذب کامل توسط کامپوزیت من است.\n"
            "۴. مرحله ۴ (تایید تغییر ساختار در فاز D: SOS/SOW + CHoCH + FVG + OB): پس از بازگشت به رنج، حرکت پرقدرت Displacement با اسپرد و حجم بالا که اولین سقف داخلی (SOS در انباشت) یا اولین کف داخلی (SOW در توزیع) را می‌شکند (CHoCH)، قیمت را از POC عبور می‌دهد و یک FVG و Order Block (OB) معتبر می‌سازد.\n"
            "۵. مرحله ۵ (ماشه ورود در LPS / LPSY و مدیریت فاز E): ورود کم‌ریسک روی پولبک کم‌حجم و با اسپرد کندل کوچک (LPS در خرید / LPSY در فروش - خشک شدن عرضه یا فرسودگی تقاضا) به سمت ناحیه FVG/OB/POC یا مرز شکسته شده Creek/ICE. حد ضرر (SL): در خرید زیر کف Spring یا زیر کف LPS؛ در فروش بالای سقف UTAD یا بالای سقف LPSY. تارگت‌ها: TP1 سقف/کف محدوده رنج (AR/BC یا AR/SC) و TP2 استخر نقدینگی بعدی بر اساس قانون علت و معلول."
        ),
        "rules": [
            "۱. مرحله ۱ (بایاس کلان و قدرت نسبی گام ۱ و ۲ وایکوف): وضعیت روند BTC و قدرت/ضعف نسبی رمزارز (WYCKOFF_STAGE1_MACRO_RS) را بررسی کنید. در ستاپ Long رمزارزهایی که قدرت نسبی مثبت یا کف‌های بالاتر (HL) نسبت به BTC دارند اولویت بالایی دارند، و در ستاپ Short رمزارزهایی که ضعف نسبی یا سقف‌های پایین‌تر (LH) نسبت به BTC دارند ارجح هستند.",
            "۲. مرحله ۲ (تریدینگ رنج فاز A/B و FRVP): محدوده معاملاتی (TR_LOW_ICE تا TR_HIGH_CREEK) و سطوح Fixed Range Volume Profile شامل POC (بیشترین حجم انباشت/توزیع)، VAH و VAL را از داده‌های WYCKOFF_STAGE2_TR_FRVP استخراج کنید.",
            "۳. تفکیک دقیق انباشت مجدد از توزیع (قانون ۴ گانه وایکوف): با بررسی WYCKOFF_ACCUM_VS_DISTRIB_DIAGNOSIS دقت کنید که در انباشت/انباشت مجدد، در نیمه دوم رنج نوسان و حجم ریزش‌ها کاهش می‌یابد، شیب کف‌های داخلی صعودی (HL) است و POC در نیمه پایینی رنج است و قیمت بالای آن قرار دارد؛ اما در توزیع/توزیع مجدد، حجم کندل‌های نزولی بالا، شیب سقف‌ها نزولی (LH) به سمت ICE و قیمت در زیر POC قرار دارد.",
            "۴. مرحله ۳ (تله نقدینگی فاز C و قانون تلاش در برابر نتیجه CVD): وقوع Spring/Shakeout (استاپ‌هانت زیر کف رنج یا تست کم‌حجم در شماتیک نوع ۲ انباشت) برای Long، یا UT/UTAD (استاپ‌هانت بالای سقف رنج یا سقف پایین‌تر LH در شماتیک نوع ۲ توزیع) برای Short را همراه با جذب اردرفلو (CVD Absorption: تلاش حجمی بالا بدون نتیجه در ادامه ریزش/صعود و بازگشت قیمت به داخل رنج و عبور از VAL/VAH) بررسی کنید.",
            "۵. مرحله ۴ (تایید تغییر ساختار در فاز D - SOS/SOW + CHoCH + FVG/OB): پس از فاز C، شکل‌گیری کندل‌های پرقدرت Displacement (SOS صعودی یا SOW نزولی) که ساختار داخلی را شکسته (CHoCH)، قیمت را از تراز POC عبور داده و ناحیه FVG یا Order Block (OB) ایجاد کرده را تایید کنید.",
            "۶. مرحله ۵ (نقطه ورود در LPS / LPSY): ماشه ورود را روی پولبک کم‌حجم و با اسپرد کندل کوچک (LPS در خرید روی FVG/OB/POC/Creek با خشک شدن عرضه؛ یا LPSY در فروش روی FVG/OB/POC/ICE با فرسودگی تقاضا) به صورت سفارش Limit یا Market (اگر قیمت هم‌اکنون در ناحیه LPS/LPSY حضور دارد) صادر کنید.",
            "۷. حد ضرر (SL) و تارگت‌ها (TP1, TP2): در خرید SL را دقیقاً زیر کف Spring یا زیر کف LPS قرار دهید و در فروش بالای سقف UTAD یا بالای سقف LPSY بگذارید. TP1 را روی سقف/کف محدوده رنج (Creek/ICE) یا سقف نوسانی پیش‌رو و TP2 را روی استخر نقدینگی بعدی تایم‌فریم بالاتر (بر اساس قانون علت و معلول وایکوف) تنظیم کنید."
        ],
        "timeframes": ["1h", "15m", "5m"],
        "indicators": [
            {"name": "CVD"},
            {"name": "VOL_MA", "period": 20},
            {"name": "ATR", "period": 14},
            {"name": "EMA", "period": 50}
        ],
        "cycle_minutes": 5,
        "symbols": [],
        "direction": "both",
        "candles": 150,
        "sl_rule": "در Long دقیقاً زیر کف Spring یا زیر کف LPS (پشت OB/FVG) | در Short دقیقاً بالای سقف UTAD یا بالای سقف LPSY",
        "tp_rule": "TP1: سقف/کف محدوده رنج (AR/BC یا AR/SCLX) | TP2: استخر نقدینگی بعدی تایم‌فریم بالاتر بر اساس قانون علت و معلول فاز B",
        "tp_fractions": [0.65, 0.35],
        "move_sl_to_be": True,
        "order_expiry_minutes": 180,
        "active": True
    }
}

SETTINGS = Settings()
STRATEGIES_DB = JsonStore("strategies.json", DEFAULT_STRATEGIES)
USERS_DB = JsonStore("users.json", {"subscribers": {}, "pending": {}})
BACKTESTS_DB = JsonStore("backtests.json", {})
DEMO_DB = JsonStore("demo_accounts.json", {})


class KnownChatsManager:
    def __init__(self, filename: str = "known_chats.json"):
        self.path = os.path.join(DATA_DIR, filename)
        self.lock = threading.RLock()
        self._chats: Set[str] = set()
        self._load()

    def _load(self) -> None:
        with self.lock:
            if os.path.exists(self.path):
                try:
                    with open(self.path, "r", encoding="utf-8") as f:
                        data = json.load(f)
                        if isinstance(data, list):
                            self._chats.update(str(x).strip() for x in data if str(x).strip())
                except Exception as exc:
                    log.error(f"[KnownChats] Load error: {exc}")
            for a in Config.ADMIN_IDS:
                if a:
                    self._chats.add(str(a).strip())

    def save(self) -> None:
        with self.lock:
            try:
                with open(self.path, "w", encoding="utf-8") as f:
                    json.dump(sorted(list(self._chats)), f, ensure_ascii=False, indent=2)
            except Exception as exc:
                log.error(f"[KnownChats] Save error: {exc}")

    def add(self, chat_id: Any) -> None:
        cid = str(chat_id).strip()
        if not cid:
            return
        with self.lock:
            if cid not in self._chats:
                self._chats.add(cid)
                self.save()
                log.info(f"[KnownChats] Registered chat/group: {cid}")

    def all(self) -> List[str]:
        with self.lock:
            self._load()
            return sorted(list(self._chats))


KNOWN_CHATS = KnownChatsManager("known_chats.json")
SIGNALS_LOG = os.path.join(DATA_DIR, "signals.jsonl")
_signals_lock = threading.Lock()


def append_signal_log(record: Dict[str, Any]) -> None:
    with _signals_lock:
        with open(SIGNALS_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def read_recent_signals(limit: int = 10) -> List[Dict[str, Any]]:
    if not os.path.exists(SIGNALS_LOG):
        return []
    out: List[Dict[str, Any]] = []
    with _signals_lock:
        try:
            with open(SIGNALS_LOG, "r", encoding="utf-8") as f:
                lines = [ln.strip() for ln in f.readlines() if ln.strip()][-limit:]
            for ln in reversed(lines):
                try:
                    out.append(json.loads(ln))
                except Exception:
                    continue
        except Exception:
            return []
    return out


TF_MINUTES = {
    "1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30,
    "1h": 60, "2h": 120, "4h": 240, "6h": 360, "12h": 720,
    "1d": 1440, "1w": 10080
}


class MarketData:
    def __init__(self, exchanges: List[str]):
        self.names = [n for n in exchanges if hasattr(ccxt, n)] or ["binance"]
        self._local = threading.local()
        self._cache: Dict[Tuple[str, str, int], Tuple[float, pd.DataFrame]] = {}
        self._discovered_cache: Tuple[float, List[str]] = (0.0, [])
        self._lock = threading.RLock()

    def _get(self, name: str, mtype: str = "swap"):
        ex_map = getattr(self._local, "ex_map", None)
        if ex_map is None:
            ex_map = {}
            self._local.ex_map = ex_map
        key = (name, mtype)
        if key not in ex_map:
            ex = getattr(ccxt, name)({
                "enableRateLimit": True,
                "timeout": 20000,
                "options": {"defaultType": mtype}
            })
            ex_map[key] = ex
        return ex_map[key]

    @staticmethod
    def _candidate_symbols(base: str, mtype: str) -> List[str]:
        b = base_of(base)
        if mtype == "swap":
            return [f"{b}/{Config.QUOTE}:{Config.QUOTE}", f"{b}/{Config.QUOTE}"]
        return [f"{b}/{Config.QUOTE}", f"{b}/{Config.QUOTE}:{Config.QUOTE}"]

    def ohlcv(self, base: str, tf: str, limit: int = 200) -> pd.DataFrame:
        b = base_of(base)
        key = (b, tf, limit)
        ttl = min(45.0, TF_MINUTES.get(tf, 15) * 60 / 6.0)
        with self._lock:
            hit = self._cache.get(key)
            if hit and (time.time() - hit[0] < ttl):
                return hit[1].copy()

        last_err = None
        mtypes = ["swap", "spot"] if Config.MARKET_TYPE == "swap" else ["spot", "swap"]
        for name in self.names:
            for mtype in mtypes:
                ex = self._get(name, mtype)
                for sym in self._candidate_symbols(b, mtype):
                    try:
                        rows = ex.fetch_ohlcv(sym, timeframe=tf, limit=limit)
                        if not rows or len(rows) < 5:
                            continue
                        df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
                        df["time"] = pd.to_datetime(df["ts"], unit="ms", utc=True).dt.tz_convert(TEHRAN_TZ)
                        df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
                        with self._lock:
                            self._cache[key] = (time.time(), df)
                        return df.copy()
                    except Exception as exc:
                        last_err = exc
                        continue
        raise RuntimeError(f"No candles for {b}/{Config.QUOTE} ({tf}): {last_err}")

    def fetch_history(self, base: str, tf: str, days: int = 7) -> pd.DataFrame:
        b = base_of(base)
        tf_mins = TF_MINUTES.get(tf, 15)
        tf_ms = tf_mins * 60 * 1000
        needed = int((days * 24 * 60) / tf_mins) + 120
        if needed <= 300:
            try:
                df_short = self.ohlcv(b, tf, limit=needed)
                if len(df_short) >= needed * 0.85:
                    return df_short
            except Exception:
                pass

        since = int((time.time() - days * 86400) * 1000) - (60 * tf_ms)
        now_ts = int(time.time() * 1000)
        mtypes = ["swap", "spot"] if Config.MARKET_TYPE == "swap" else ["spot", "swap"]

        for name in self.names:
            for mtype in mtypes:
                ex = self._get(name, mtype)
                for sym in self._candidate_symbols(b, mtype):
                    all_rows: List[Any] = []
                    try:
                        curr_since = since
                        max_pages = max(25, (needed // 100) + 10)
                        for _ in range(max_pages):
                            if curr_since >= now_ts or len(all_rows) >= needed:
                                break
                            batch = ex.fetch_ohlcv(sym, timeframe=tf, since=curr_since, limit=1000)
                            if not batch:
                                break
                            all_rows.extend(batch)
                            last_ts = int(batch[-1][0])
                            next_since = last_ts + tf_ms
                            if next_since <= curr_since or last_ts >= now_ts - tf_ms:
                                break
                            curr_since = next_since
                        if len(all_rows) >= 50:
                            df = pd.DataFrame(all_rows, columns=["ts", "open", "high", "low", "close", "volume"])
                            df["time"] = pd.to_datetime(df["ts"], unit="ms", utc=True).dt.tz_convert(TEHRAN_TZ)
                            df = df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
                            return df
                    except Exception:
                        continue
        return self.ohlcv(b, tf, limit=1000)

    def price(self, base: str) -> float:
        b = base_of(base)
        mtypes = ["swap", "spot"] if Config.MARKET_TYPE == "swap" else ["spot", "swap"]
        for name in self.names:
            for mtype in mtypes:
                ex = self._get(name, mtype)
                for sym in self._candidate_symbols(b, mtype):
                    try:
                        t = ex.fetch_ticker(sym)
                        p = to_float(t.get("last") or t.get("close") or t.get("bid"))
                        if p and p > 0:
                            return p
                    except Exception:
                        continue
        return float(self.ohlcv(b, "1m", 5)["close"].iloc[-1])

    def recent_1m(self, base: str, limit: int = 20) -> pd.DataFrame:
        b = base_of(base)
        mtypes = ["swap", "spot"] if Config.MARKET_TYPE == "swap" else ["spot", "swap"]
        for name in self.names:
            for mtype in mtypes:
                ex = self._get(name, mtype)
                for sym in self._candidate_symbols(b, mtype):
                    try:
                        rows = ex.fetch_ohlcv(sym, timeframe="1m", limit=limit)
                        if rows and len(rows) >= 2:
                            df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
                            return df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)
                    except Exception:
                        continue
        return pd.DataFrame(columns=["ts", "open", "high", "low", "close", "volume"])

    def discover_top_symbols(self, count: int = 15) -> List[str]:
        with self._lock:
            if time.time() - self._discovered_cache[0] < 900 and len(self._discovered_cache[1]) >= count:
                return self._discovered_cache[1][:count]
        mtypes = ["swap", "spot"] if Config.MARKET_TYPE == "swap" else ["spot", "swap"]
        ignore = {"USDC", "USDE", "FDUSD", "TUSD", "DAI", "BUSD", "USDT", "EUR", "GBP", "PAXG", "XAUT"}
        for name in self.names:
            for mtype in mtypes:
                try:
                    ex = self._get(name, mtype)
                    tickers = ex.fetch_tickers()
                    scored: List[Tuple[float, str]] = []
                    for sym, t in (tickers or {}).items():
                        if f"/{Config.QUOTE}" not in sym:
                            continue
                        b = base_of(sym)
                        if not re.fullmatch(r"[A-Z0-9]{2,12}", b) or b in ignore:
                            continue
                        if any(b.endswith(suf) for suf in ("UP", "DOWN", "BULL", "BEAR", "3L", "3S", "5L", "5S")):
                            continue
                        vol = to_float(t.get("quoteVolume")) or 0.0
                        last_p = to_float(t.get("last") or t.get("close")) or 0.0
                        if last_p > 0 and vol >= 0:
                            scored.append((vol, b))
                    if scored:
                        scored.sort(key=lambda x: x[0], reverse=True)
                        uniq: List[str] = []
                        for _, b in scored:
                            if b not in uniq:
                                uniq.append(b)
                            if len(uniq) >= max(count, 30):
                                break
                        if uniq:
                            with self._lock:
                                self._discovered_cache = (time.time(), uniq)
                            return uniq[:count]
                except Exception:
                    continue
        return list(Config.DEFAULTS["symbols"])[:count]

    def active_symbol_universe(self, strategy_symbols: Optional[List[str]] = None) -> List[str]:
        if strategy_symbols:
            return [base_of(x) for x in strategy_symbols if x]
        if SETTINGS.get("auto_discover_symbols"):
            cnt = int(SETTINGS.get("auto_discover_count") or 15)
            discovered = self.discover_top_symbols(cnt)
            base_list = [base_of(x) for x in (SETTINGS.get("symbols") or []) if x]
            combined = list(dict.fromkeys(discovered + base_list))
            return combined[:max(cnt, len(base_list))]
        return [base_of(x) for x in (SETTINGS.get("symbols") or []) if x]


SUPPORTED_INDICATORS = [
    "RSI", "EMA", "SMA", "MACD", "BB", "ATR", "STOCH", "STOCHRSI",
    "SUPERTREND", "ADX", "CCI", "VWAP", "OBV", "VOL_MA", "DONCHIAN",
    "MFI", "WILLR", "KC", "ICHIMOKU", "CVD"
]


def _rsi(close: pd.Series, n: int) -> pd.Series:
    d = close.diff()
    up = d.clip(lower=0).ewm(alpha=1 / max(1, n), adjust=False, min_periods=n).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / max(1, n), adjust=False, min_periods=n).mean()
    rs = up / dn.replace(0, np.nan)
    return (100 - 100 / (1 + rs)).fillna(50)


def _atr(df: pd.DataFrame, n: int) -> pd.Series:
    pc = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - pc).abs(),
        (df["low"] - pc).abs()
    ], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / max(1, n), adjust=False, min_periods=1).mean()


def _supertrend(df: pd.DataFrame, n: int, mult: float) -> Tuple[pd.Series, pd.Series]:
    atr = _atr(df, n)
    hl2 = (df["high"] + df["low"]) / 2
    upper = (hl2 + mult * atr).values
    lower = (hl2 - mult * atr).values
    close = df["close"].values
    fu, fl = upper.copy(), lower.copy()
    st = np.zeros(len(df))
    direction = np.ones(len(df))
    for i in range(1, len(df)):
        fu[i] = upper[i] if (upper[i] < fu[i - 1] or close[i - 1] > fu[i - 1]) else fu[i - 1]
        fl[i] = lower[i] if (lower[i] > fl[i - 1] or close[i - 1] < fl[i - 1]) else fl[i - 1]
        if direction[i - 1] == 1:
            direction[i] = -1 if close[i] < fl[i] else 1
        else:
            direction[i] = 1 if close[i] > fu[i] else -1
        st[i] = fl[i] if direction[i] == 1 else fu[i]
    if len(df) > 0:
        st[0] = fl[0]
    return pd.Series(st, index=df.index), pd.Series(direction, index=df.index)


def _adx(df: pd.DataFrame, n: int) -> Tuple[pd.Series, pd.Series, pd.Series]:
    up = df["high"].diff()
    dn = -df["low"].diff()
    plus_dm = np.where((up > dn) & (up > 0), up, 0.0)
    minus_dm = np.where((dn > up) & (dn > 0), dn, 0.0)
    atr = _atr(df, n).replace(0, np.nan)
    pdi = 100 * pd.Series(plus_dm, index=df.index).ewm(alpha=1 / max(1, n), adjust=False).mean() / atr
    mdi = 100 * pd.Series(minus_dm, index=df.index).ewm(alpha=1 / max(1, n), adjust=False).mean() / atr
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    return dx.ewm(alpha=1 / max(1, n), adjust=False).mean().fillna(0), pdi.fillna(0), mdi.fillna(0)


def compute_indicators(df: pd.DataFrame, specs: List[Dict[str, Any]]) -> pd.DataFrame:
    df = df.copy()
    c = df["close"]
    for spec in specs:
        name = str(spec.get("name", "")).upper().replace(" ", "_")
        p = max(1, int(to_float(spec.get("period")) or 14))
        try:
            if name == "RSI":
                df[f"RSI_{p}"] = _rsi(c, p)
            elif name == "EMA":
                df[f"EMA_{p}"] = c.ewm(span=p, adjust=False).mean()
            elif name == "SMA":
                df[f"SMA_{p}"] = c.rolling(p, min_periods=1).mean()
            elif name == "MACD":
                f_ = max(1, int(to_float(spec.get("fast")) or 12))
                s_ = max(2, int(to_float(spec.get("slow")) or 26))
                g_ = max(1, int(to_float(spec.get("signal")) or 9))
                macd = c.ewm(span=f_, adjust=False).mean() - c.ewm(span=s_, adjust=False).mean()
                sig = macd.ewm(span=g_, adjust=False).mean()
                df["MACD"], df["MACD_SIGNAL"], df["MACD_HIST"] = macd, sig, macd - sig
            elif name in ("BB", "BOLLINGER"):
                p = max(2, int(to_float(spec.get("period")) or 20))
                k = float(to_float(spec.get("std")) or 2.0)
                mid = c.rolling(p, min_periods=1).mean()
                sd = c.rolling(p, min_periods=1).std().fillna(0)
                df[f"BB_UP_{p}"], df[f"BB_MID_{p}"], df[f"BB_LOW_{p}"] = mid + k * sd, mid, mid - k * sd
            elif name == "ATR":
                df[f"ATR_{p}"] = _atr(df, p)
            elif name == "STOCH":
                k_p = max(1, int(to_float(spec.get("k_period")) or 14))
                d_p = max(1, int(to_float(spec.get("d_period")) or 3))
                sm = max(1, int(to_float(spec.get("slowing")) or 3))
                lo = df["low"].rolling(k_p, min_periods=1).min()
                hi = df["high"].rolling(k_p, min_periods=1).max()
                fast_k = 100 * (c - lo) / (hi - lo).replace(0, np.nan)
                df["STOCH_K"] = fast_k.fillna(50).rolling(sm, min_periods=1).mean()
                df["STOCH_D"] = df["STOCH_K"].rolling(d_p, min_periods=1).mean()
            elif name == "STOCHRSI":
                r = _rsi(c, p)
                lo = r.rolling(p, min_periods=1).min()
                hi = r.rolling(p, min_periods=1).max()
                k = (100 * (r - lo) / (hi - lo).replace(0, np.nan)).fillna(50).rolling(3, min_periods=1).mean()
                df["STOCHRSI_K"], df["STOCHRSI_D"] = k, k.rolling(3, min_periods=1).mean()
            elif name in ("SUPERTREND", "SUPER_TREND"):
                p = max(1, int(to_float(spec.get("period")) or 10))
                mult = float(to_float(spec.get("multiplier")) or 3.0)
                st, d = _supertrend(df, p, mult)
                df[f"SUPERTREND_{p}"], df["ST_DIR"] = st, d
            elif name == "ADX":
                adx, pdi, mdi = _adx(df, p)
                df[f"ADX_{p}"], df["DI_PLUS"], df["DI_MINUS"] = adx, pdi, mdi
            elif name == "CCI":
                p = max(2, int(to_float(spec.get("period")) or 20))
                tp = (df["high"] + df["low"] + c) / 3
                md = tp.rolling(p, min_periods=1).apply(lambda x: np.mean(np.abs(x - x.mean())), raw=True)
                df[f"CCI_{p}"] = ((tp - tp.rolling(p, min_periods=1).mean()) / (0.015 * md.replace(0, np.nan))).fillna(0)
            elif name == "VWAP":
                tp = (df["high"] + df["low"] + c) / 3
                day = df["time"].dt.date
                vol_cum = df["volume"].groupby(day).cumsum().replace(0, np.nan)
                df["VWAP"] = ((tp * df["volume"]).groupby(day).cumsum() / vol_cum).fillna(c)
            elif name == "OBV":
                df["OBV"] = (np.sign(c.diff().fillna(0)) * df["volume"]).cumsum()
            elif name in ("VOL_MA", "VOLUME_MA"):
                p = max(1, int(to_float(spec.get("period")) or 20))
                df[f"VOL_MA_{p}"] = df["volume"].rolling(p, min_periods=1).mean()
            elif name == "DONCHIAN":
                p = max(1, int(to_float(spec.get("period")) or 20))
                df[f"DC_UP_{p}"] = df["high"].rolling(p, min_periods=1).max()
                df[f"DC_LOW_{p}"] = df["low"].rolling(p, min_periods=1).min()
            elif name == "MFI":
                tp = (df["high"] + df["low"] + c) / 3
                rmf = tp * df["volume"]
                pos_mf = np.where(tp > tp.shift(1), rmf, 0.0)
                neg_mf = np.where(tp < tp.shift(1), rmf, 0.0)
                pos_s = pd.Series(pos_mf, index=df.index).rolling(p, min_periods=1).sum()
                neg_s = pd.Series(neg_mf, index=df.index).rolling(p, min_periods=1).sum().replace(0, np.nan)
                df[f"MFI_{p}"] = (100 - (100 / (1 + pos_s / neg_s))).fillna(50)
            elif name == "WILLR":
                hi = df["high"].rolling(p, min_periods=1).max()
                lo = df["low"].rolling(p, min_periods=1).min()
                df[f"WILLR_{p}"] = (-100 * (hi - c) / (hi - lo).replace(0, np.nan)).fillna(-50)
            elif name in ("KC", "KELTNER"):
                p = max(2, int(to_float(spec.get("period")) or 20))
                mult = float(to_float(spec.get("multiplier")) or 2.0)
                mid = c.ewm(span=p, adjust=False).mean()
                atr_s = _atr(df, p)
                df[f"KC_UP_{p}"], df[f"KC_MID_{p}"], df[f"KC_LOW_{p}"] = mid + mult * atr_s, mid, mid - mult * atr_s
            elif name == "ICHIMOKU":
                conv = (df["high"].rolling(9, min_periods=1).max() + df["low"].rolling(9, min_periods=1).min()) / 2
                base_l = (df["high"].rolling(26, min_periods=1).max() + df["low"].rolling(26, min_periods=1).min()) / 2
                span_a = ((conv + base_l) / 2).shift(26).bfill()
                span_b = ((df["high"].rolling(52, min_periods=1).max() + df["low"].rolling(52, min_periods=1).min()) / 2).shift(26).bfill()
                df["ICHI_TENKAN"], df["ICHI_KIJUN"], df["ICHI_SENKOU_A"], df["ICHI_SENKOU_B"] = conv, base_l, span_a, span_b
            elif name == "CVD":
                rng_c = (df["high"] - df["low"]).replace(0, np.nan)
                clv = ((2.0 * c - df["high"] - df["low"]) / rng_c).fillna(0.0)
                bar_delta = df["volume"] * clv
                df["DELTA"] = bar_delta
                df["CVD"] = bar_delta.cumsum()
        except Exception as exc:
            log.warning(f"[Indicators] {name} failed: {exc}")
    return df


def required_candles(specs: List[Dict[str, Any]], base: int = 150) -> int:
    longest = 0
    for s in specs:
        for k in ("period", "slow", "k_period"):
            longest = max(longest, int(to_float(s.get(k)) or 0))
    return int(min(1000, max(base, longest * 3 + 60)))


def _num(v: Any) -> str:
    if v is None or (isinstance(v, (float, np.floating)) and not math.isfinite(float(v))):
        return "NA"
    if isinstance(v, (int, np.integer)):
        return str(int(v))
    f = float(v)
    a = abs(f)
    return f"{f:.2f}" if a >= 100 else (f"{f:.4f}" if a >= 1 else f"{f:.6g}")


def _extract_spike_cop_summary(closed: pd.DataFrame) -> str:
    if len(closed) < 20:
        return ""
    w = closed.tail(35).reset_index(drop=True)
    n = len(w)

    # 1. Detect Clean Spikes (Bullish & Bearish) without opposite-candle noise
    spikes: List[str] = []
    i = 2
    while i < n - 1:
        # Check Bullish Spike sequence
        if float(w["close"].iloc[i]) >= float(w["open"].iloc[i]):
            start_i = i
            j = i + 1
            while j < n:
                curr = w.iloc[j]
                prev = w.iloc[j - 1]
                is_bull = float(curr["close"]) >= float(curr["open"])
                makes_hh = float(curr["high"]) >= float(prev["high"]) * 0.9995
                if is_bull and makes_hh:
                    j += 1
                else:
                    break
            bars = j - start_i
            if bars >= 2:
                p0 = float(w["low"].iloc[start_i])
                p1 = float(w["high"].iloc[start_i:j].max())
                rng = p1 - p0
                pct = (rng / p0 * 100) if p0 > 0 else 0
                if pct >= 0.25:
                    # Retracement from peak (p1) back toward start (p0), or standard Fib levels
                    f50 = p0 + 0.5 * rng
                    # Both standard interpretations of 0.618 / 0.786 in spike retracement:
                    ret_618 = p1 - 0.618 * rng
                    ret_786 = p1 - 0.786 * rng
                    ext_618 = p0 + 0.618 * rng
                    ext_786 = p0 + 0.786 * rng
                    t_start = str(w["time"].iloc[start_i])[5:16]
                    t_end = str(w["time"].iloc[j - 1])[5:16]
                    spikes.append(
                        f"BULLISH_CLEAN_SPIKE({bars}bars {t_start}->{t_end}, +{pct:.2f}% | "
                        f"Start_0={_num(p0)}, Peak_1={_num(p1)} | "
                        f"Fib_0.5={_num(f50)}, Fib_0.618={_num(ret_618)}(or {_num(ext_618)}), "
                        f"Fib_0.786={_num(ret_786)}(or {_num(ext_786)}), TP_Fib_1.0={_num(p1)})"
                    )
                i = j
                continue

        # Check Bearish Spike sequence
        if float(w["close"].iloc[i]) <= float(w["open"].iloc[i]):
            start_i = i
            j = i + 1
            while j < n:
                curr = w.iloc[j]
                prev = w.iloc[j - 1]
                is_bear = float(curr["close"]) <= float(curr["open"])
                makes_ll = float(curr["low"]) <= float(prev["low"]) * 1.0005
                if is_bear and makes_ll:
                    j += 1
                else:
                    break
            bars = j - start_i
            if bars >= 2:
                p0 = float(w["high"].iloc[start_i])
                p1 = float(w["low"].iloc[start_i:j].min())
                rng = p0 - p1
                pct = (rng / p0 * 100) if p0 > 0 else 0
                if pct >= 0.25:
                    f50 = p1 + 0.5 * rng
                    ret_618 = p1 + 0.618 * rng
                    ret_786 = p1 + 0.786 * rng
                    ext_618 = p0 - 0.618 * rng
                    ext_786 = p0 - 0.786 * rng
                    t_start = str(w["time"].iloc[start_i])[5:16]
                    t_end = str(w["time"].iloc[j - 1])[5:16]
                    spikes.append(
                        f"BEARISH_CLEAN_SPIKE({bars}bars {t_start}->{t_end}, -{pct:.2f}% | "
                        f"Start_0={_num(p0)}, Trough_1={_num(p1)} | "
                        f"Fib_0.5={_num(f50)}, Fib_0.618={_num(ret_618)}(or {_num(ext_618)}), "
                        f"Fib_0.786={_num(ret_786)}(or {_num(ext_786)}), TP_Fib_1.0={_num(p1)})"
                    )
                i = j
                continue
        i += 1

    # 2. Detect Static COP Blocks in last 30 candles (Body-to-Wick reaction zones)
    w30 = closed.tail(30).reset_index(drop=True)
    cop_zones: List[str] = []
    for k in range(1, len(w30) - 1):
        c_k = w30.iloc[k]
        b_top = max(float(c_k["open"]), float(c_k["close"]))
        b_bot = min(float(c_k["open"]), float(c_k["close"]))
        hi_k = float(c_k["high"])
        lo_k = float(c_k["low"])
        # Upper wick reaction block [body_top, high]
        if hi_k > b_top:
            touches = 0
            for m in range(len(w30)):
                if m == k:
                    continue
                cm = w30.iloc[m]
                if float(cm["high"]) >= b_top and float(cm["low"]) <= hi_k:
                    touches += 1
            if touches >= 2:
                cop_zones.append(f"COP_RES_BLOCK[body={_num(b_top)}..wick={_num(hi_k)}]({touches+1}touches)")
        # Lower wick reaction block [low, body_bot]
        if b_bot > lo_k:
            touches = 0
            for m in range(len(w30)):
                if m == k:
                    continue
                cm = w30.iloc[m]
                if float(cm["low"]) <= b_bot and float(cm["high"]) >= lo_k:
                    touches += 1
            if touches >= 2:
                cop_zones.append(f"COP_SUP_BLOCK[wick={_num(lo_k)}..body={_num(b_bot)}]({touches+1}touches)")

    # Deduplicate COP blocks
    uniq_cops: List[str] = []
    for cz in reversed(cop_zones):
        if cz not in uniq_cops:
            uniq_cops.append(cz)
        if len(uniq_cops) >= 4:
            break

    out_parts: List[str] = []
    if spikes:
        out_parts.append("DETECTED_CLEAN_SPIKES: " + " ; ".join(spikes[-2:]))
    if uniq_cops:
        out_parts.append("STATIC_COP_BLOCKS_30_BARS: " + ", ".join(uniq_cops))
    return " | ".join(out_parts)


def _extract_structure_summary(closed: pd.DataFrame) -> str:
    if len(closed) < 15:
        return ""
    w = closed.tail(40).reset_index(drop=True)
    hi = float(w["high"].max())
    lo = float(w["low"].min())
    hi_pos = int(w["high"].idxmax())
    lo_pos = int(w["low"].idxmin())
    last_c = float(w["close"].iloc[-1])
    rng = hi - lo
    if rng <= 0:
        return ""

    eq = lo + 0.5 * rng
    zone_status = "PREMIUM_ZONE(>50%)" if last_c > eq else "DISCOUNT_ZONE(<50%)"
    if lo_pos < hi_pos:
        fib50 = hi - 0.5 * rng
        fib618 = hi - 0.618 * rng
        fib786 = hi - 0.786 * rng
        leg = f"BULLISH_DEALING_RANGE(low={_num(lo)}->high={_num(hi)}, EQ_50={_num(fib50)}, OTE_618={_num(fib618)}, OTE_786={_num(fib786)}, current={zone_status})"
    else:
        fib50 = lo + 0.5 * rng
        fib618 = lo + 0.618 * rng
        fib786 = lo + 0.786 * rng
        leg = f"BEARISH_DEALING_RANGE(high={_num(hi)}->low={_num(lo)}, EQ_50={_num(fib50)}, OTE_618={_num(fib618)}, OTE_786={_num(fib786)}, current={zone_status})"

    prev_20_hi = float(w["high"].iloc[-22:-2].max()) if len(w) >= 22 else hi
    prev_20_lo = float(w["low"].iloc[-22:-2].min()) if len(w) >= 22 else lo
    last_hi = float(w["high"].iloc[-1])
    last_lo = float(w["low"].iloc[-1])
    ms_events: List[str] = []
    if last_c > prev_20_hi:
        ms_events.append(f"BULLISH_BOS_ABOVE({_num(prev_20_hi)})")
    elif last_hi > prev_20_hi and last_c < prev_20_hi:
        ms_events.append(f"BEARISH_LIQUIDITY_SWEEP_HIGH({_num(prev_20_hi)})")
    if last_c < prev_20_lo:
        ms_events.append(f"BEARISH_BOS_BELOW({_num(prev_20_lo)})")
    elif last_lo < prev_20_lo and last_c > prev_20_lo:
        ms_events.append(f"BULLISH_LIQUIDITY_SWEEP_LOW({_num(prev_20_lo)})")

    fvgs: List[str] = []
    obs: List[str] = []
    tail20 = w.tail(20).reset_index(drop=True)
    for i in range(2, len(tail20)):
        c0 = tail20.iloc[i - 2]
        c1 = tail20.iloc[i - 1]
        c2 = tail20.iloc[i]
        future_lows = float(tail20["low"].iloc[i:].min())
        future_highs = float(tail20["high"].iloc[i:].max())
        if float(c2["low"]) > float(c0["high"]):
            top_z, bot_z = float(c2["low"]), float(c0["high"])
            if future_lows > bot_z:
                fvgs.append(f"UNMITIGATED_BULL_FVG[{_num(bot_z)}-{_num(top_z)}]")
            if float(c0["close"]) < float(c0["open"]) and future_lows > float(c0["low"]):
                obs.append(f"BULL_OB[{_num(c0['low'])}-{_num(c0['high'])}]")
        elif float(c2["high"]) < float(c0["low"]):
            top_z, bot_z = float(c0["low"]), float(c2["high"])
            if future_highs < top_z:
                fvgs.append(f"UNMITIGATED_BEAR_FVG[{_num(bot_z)}-{_num(top_z)}]")
            if float(c0["close"]) > float(c0["open"]) and future_highs < float(c0["high"]):
                obs.append(f"BEAR_OB[{_num(c0['low'])}-{_num(c0['high'])}]")
        _ = c1

    c_last = w.iloc[-1]
    c_prev = w.iloc[-2]
    body = abs(float(c_last["close"]) - float(c_last["open"]))
    full_r = max(1e-9, float(c_last["high"]) - float(c_last["low"]))
    upper_w = float(c_last["high"]) - max(float(c_last["open"]), float(c_last["close"]))
    lower_w = min(float(c_last["open"]), float(c_last["close"])) - float(c_last["low"])
    pa_tags: List[str] = []
    if float(c_last["close"]) > float(c_last["open"]) and float(c_prev["close"]) < float(c_prev["open"]):
        if float(c_last["close"]) >= float(c_prev["open"]) and float(c_last["open"]) <= float(c_prev["close"]):
            pa_tags.append("BULLISH_ENGULFING")
    elif float(c_last["close"]) < float(c_last["open"]) and float(c_prev["close"]) > float(c_prev["open"]):
        if float(c_last["close"]) <= float(c_prev["open"]) and float(c_last["open"]) >= float(c_prev["close"]):
            pa_tags.append("BEARISH_ENGULFING")
    if lower_w > body * 2.0 and lower_w / full_r > 0.55:
        pa_tags.append("BULLISH_PINBAR_REJECTION")
    elif upper_w > body * 2.0 and upper_w / full_r > 0.55:
        pa_tags.append("BEARISH_PINBAR_REJECTION")

    sections = [f"STRUCTURE_40_BARS: {leg}"]
    if ms_events:
        sections.append("MARKET_STRUCTURE_EVENTS: " + ", ".join(ms_events))
    if fvgs:
        sections.append("ACTIVE_FVGS: " + ", ".join(fvgs[-3:]))
    if obs:
        sections.append("ACTIVE_ORDER_BLOCKS: " + ", ".join(obs[-3:]))
    if pa_tags:
        sections.append("LAST_CANDLE_PA: " + ", ".join(pa_tags))
    return " | ".join(sections)


def _extract_wyckoff_flow_summary(
    closed: pd.DataFrame,
    btc_closed: Optional[pd.DataFrame] = None,
    base: str = ""
) -> str:
    if len(closed) < 25:
        return ""
    try:
        w = closed.tail(min(60, len(closed))).reset_index(drop=True)
        n = len(w)
        last_c = float(w["close"].iloc[-1])
        atr_s = _atr(w, 14)
        atr_v = float(atr_s.iloc[-1]) if len(atr_s) > 0 else (last_c * 0.01)
        if atr_v <= 0:
            atr_v = last_c * 0.01

        out_lines: List[str] = []

        # --- STAGE 1: Macro Bias & Relative Strength vs BTC ---
        if btc_closed is not None and len(btc_closed) >= 21 and len(closed) >= 21 and base.upper() != "BTC":
            btc_w = btc_closed.tail(21).reset_index(drop=True)
            coin_w = closed.tail(21).reset_index(drop=True)
            btc_chg = ((float(btc_w["close"].iloc[-1]) / max(1e-9, float(btc_w["close"].iloc[0]))) - 1.0) * 100.0
            coin_chg = ((float(coin_w["close"].iloc[-1]) / max(1e-9, float(coin_w["close"].iloc[0]))) - 1.0) * 100.0
            rs_diff = coin_chg - btc_chg

            btc_lo1 = float(btc_w["low"].iloc[:10].min())
            btc_lo2 = float(btc_w["low"].iloc[10:].min())
            coin_lo1 = float(coin_w["low"].iloc[:10].min())
            coin_lo2 = float(coin_w["low"].iloc[10:].min())

            btc_hi1 = float(btc_w["high"].iloc[:10].max())
            btc_hi2 = float(btc_w["high"].iloc[10:].max())
            coin_hi1 = float(coin_w["high"].iloc[:10].max())
            coin_hi2 = float(coin_w["high"].iloc[10:].max())

            btc_regime = "BULLISH_TREND" if btc_chg > 0.6 else ("BEARISH_TREND" if btc_chg < -0.6 else "RANGING_CONSOLIDATION")
            rs_tags: List[str] = []
            if coin_lo2 > coin_lo1 and btc_lo2 <= btc_lo1 * 1.001:
                rs_tags.append("SMT_BULLISH_HL_VS_BTC(CO_Absorbing_Supply)")
            if coin_hi2 < coin_hi1 and btc_hi2 >= btc_hi1 * 0.999:
                rs_tags.append("SMT_BEARISH_LH_VS_BTC(Supply_Dominant)")
            if rs_diff >= 0.45:
                rs_tags.append(f"OUTPERFORMING_BTC({rs_diff:+.2f}%->Favors_LONG)")
            elif rs_diff <= -0.45:
                rs_tags.append(f"UNDERPERFORMING_BTC({rs_diff:+.2f}%->Favors_SHORT)")
            else:
                rs_tags.append(f"IN_LINE_WITH_BTC({rs_diff:+.2f}%)")

            out_lines.append(
                f"WYCKOFF_STAGE1_MACRO_RS: BTC_20Bar={btc_chg:+.2f}%({btc_regime}) | "
                f"{base}_20Bar={coin_chg:+.2f}% | RS={', '.join(rs_tags)}"
            )
        else:
            chg20 = ((last_c / max(1e-9, float(w["close"].iloc[max(0, n - 21)]))) - 1.0) * 100.0
            regime = "BULLISH_TREND" if chg20 > 0.6 else ("BEARISH_TREND" if chg20 < -0.6 else "RANGING_CONSOLIDATION")
            out_lines.append(f"WYCKOFF_STAGE1_MACRO_RS: {base}_20Bar={chg20:+.2f}%({regime})")

        # --- STAGE 2: Trading Range (Phase A & B) + Fixed Range Volume Profile (FRVP) ---
        ab_end = max(15, n - 6)
        ab_win = w.iloc[:ab_end].reset_index(drop=True)
        body_tops = np.maximum(ab_win["open"].values, ab_win["close"].values)
        body_bots = np.minimum(ab_win["open"].values, ab_win["close"].values)

        tr_high = float(np.percentile(ab_win["high"].values, 92))
        tr_low = float(np.percentile(ab_win["low"].values, 8))
        if tr_high <= tr_low:
            tr_high = float(ab_win["high"].max())
            tr_low = float(ab_win["low"].min())
        tr_span = max(1e-9, tr_high - tr_low)
        tr_eq = tr_low + 0.5 * tr_span

        # Stopping Climax (SC / BC) in Phase A
        climax_scores = (ab_win["high"] - ab_win["low"]) * ab_win["volume"]
        climax_idx = int(climax_scores.idxmax())
        climax_row = ab_win.iloc[climax_idx]
        climax_type = (
            f"SC_SELLING_CLIMAX@{_num(climax_row['low'])}"
            if float(climax_row["close"]) <= float(climax_row["open"])
            else f"BC_BUYING_CLIMAX@{_num(climax_row['high'])}"
        )

        # Calculate 24-bin Fixed Range Volume Profile (FRVP) over Phase A & B
        num_bins = 24
        prof_lo = float(ab_win["low"].min())
        prof_hi = float(ab_win["high"].max())
        prof_span = max(1e-9, prof_hi - prof_lo)
        bin_size = prof_span / num_bins
        bin_vols = np.zeros(num_bins, dtype=float)
        bin_centers = np.array([prof_lo + (b + 0.5) * bin_size for b in range(num_bins)])

        for _, r_ab in ab_win.iterrows():
            c_lo = float(r_ab["low"])
            c_hi = float(r_ab["high"])
            c_vol = float(r_ab["volume"])
            b_start = max(0, min(num_bins - 1, int((c_lo - prof_lo) / bin_size)))
            b_end = max(0, min(num_bins - 1, int((c_hi - prof_lo) / bin_size)))
            count_b = (b_end - b_start) + 1
            bin_vols[b_start:b_end + 1] += c_vol / count_b

        poc_bin = int(np.argmax(bin_vols))
        poc_price = float(bin_centers[poc_bin])
        total_prof_vol = float(bin_vols.sum()) or 1.0
        target_va_vol = 0.70 * total_prof_vol
        va_vol = float(bin_vols[poc_bin])
        va_lo_idx, va_hi_idx = poc_bin, poc_bin
        while va_vol < target_va_vol and (va_lo_idx > 0 or va_hi_idx < num_bins - 1):
            up_v = float(bin_vols[va_hi_idx + 1]) if va_hi_idx < num_bins - 1 else -1.0
            dn_v = float(bin_vols[va_lo_idx - 1]) if va_lo_idx > 0 else -1.0
            if up_v >= dn_v and va_hi_idx < num_bins - 1:
                va_hi_idx += 1
                va_vol += up_v
            elif va_lo_idx > 0:
                va_lo_idx -= 1
                va_vol += dn_v
            else:
                break
        val_price = float(prof_lo + va_lo_idx * bin_size)
        vah_price = float(prof_lo + (va_hi_idx + 1) * bin_size)
        poc_pos_pct = ((poc_price - tr_low) / tr_span) * 100.0

        out_lines.append(
            f"WYCKOFF_STAGE2_TR_FRVP: PhaseA={climax_type} | TR_LOW_ICE={_num(tr_low)} | "
            f"TR_HIGH_CREEK={_num(tr_high)} | TR_EQ_50={_num(tr_eq)} | "
            f"FRVP[POC={_num(poc_price)}({poc_pos_pct:.0f}%_of_TR), VAL={_num(val_price)}, VAH={_num(vah_price)}]"
        )

        # --- SECTION 4 TRICK: Re-Accumulation vs Distribution Diagnostics ---
        mid_ab = max(5, len(ab_win) // 2)
        h1 = ab_win.iloc[:mid_ab]
        h2 = w.iloc[mid_ab:]
        spread_h1 = float((h1["high"] - h1["low"]).mean()) or 1e-9
        spread_h2 = float((h2["high"] - h2["low"]).mean()) or 1e-9
        spread_ratio = spread_h2 / spread_h1

        h2_bear = h2[h2["close"] < h2["open"]]
        h2_bull = h2[h2["close"] >= h2["open"]]
        bear_vol_h2 = float(h2_bear["volume"].mean()) if len(h2_bear) > 0 else 0.0
        bull_vol_h2 = float(h2_bull["volume"].mean()) if len(h2_bull) > 0 else 1.0
        vol_asym = bear_vol_h2 / max(1e-9, bull_vol_h2)

        q_len = max(4, len(h2) // 2)
        h2_first = h2.iloc[:q_len]
        h2_second = h2.iloc[q_len:]
        internal_hl = float(h2_second["low"].min()) > float(h2_first["low"].min())
        internal_lh = float(h2_second["high"].max()) < float(h2_first["high"].max())

        accum_score = 0
        distrib_score = 0
        diag_notes: List[str] = []
        if spread_ratio < 0.92:
            accum_score += 1
            diag_notes.append(f"Volatility_Contracting({spread_ratio:.2f}x)")
        elif spread_ratio > 1.08:
            distrib_score += 1
            diag_notes.append(f"Volatility_Expanding({spread_ratio:.2f}x)")

        if vol_asym < 0.92:
            accum_score += 1
            diag_notes.append(f"Pullback_Vol_Drying({vol_asym:.2f}x)")
        elif vol_asym > 1.08:
            distrib_score += 1
            diag_notes.append(f"Bearish_SOW_Vol_Rising({vol_asym:.2f}x)")

        if internal_hl:
            accum_score += 1
            diag_notes.append("Internal_Higher_Lows(HL)")
        if internal_lh:
            distrib_score += 1
            diag_notes.append("Internal_Lower_Highs(LH_Pressing_ICE)")

        if poc_pos_pct <= 52.0 and last_c >= poc_price:
            accum_score += 2
            diag_notes.append("POC_Lower_Half_Price_Above(Bullish_Accum)")
        elif poc_pos_pct >= 48.0 and last_c <= poc_price:
            distrib_score += 2
            diag_notes.append("POC_Upper_Half_Price_Below(Bearish_Distrib)")

        schema_bias = (
            "ACCUMULATION / RE-ACCUMULATION (Bullish CO Bias)"
            if accum_score >= distrib_score
            else "DISTRIBUTION / RE-DISTRIBUTION (Bearish CO Bias)"
        )
        out_lines.append(
            f"WYCKOFF_ACCUM_VS_DISTRIB_DIAGNOSIS: {schema_bias} "
            f"[AccumScore={accum_score} vs DistribScore={distrib_score} | {', '.join(diag_notes)}]"
        )

        # --- STAGE 3: Phase C Liquidity Trap (Spring / UTAD) + Orderflow CVD Absorption ---
        rng_bars = (w["high"] - w["low"]).replace(0, np.nan)
        clv_s = ((2.0 * w["close"] - w["high"] - w["low"]) / rng_bars).fillna(0.0)
        deltas = w["volume"] * clv_s
        cvd_s = deltas.cumsum()
        vol_ma20 = w["volume"].rolling(20, min_periods=5).mean().bfill()

        recent_n = min(12, n - 5)
        rec = w.iloc[n - recent_n:]
        phase_c_events: List[str] = []
        spring_low = float(rec["low"].min())
        utad_high = float(rec["high"].max())

        # Check Spring / Shakeout (SSL sweep below tr_low or val_price)
        for idx_r in range(n - recent_n, n):
            r_bar = w.iloc[idx_r]
            lo_b = float(r_bar["low"])
            cl_b = float(r_bar["close"])
            op_b = float(r_bar["open"])
            hi_b = float(r_bar["high"])
            vol_b = float(r_bar["volume"])
            vma_b = float(vol_ma20.iloc[idx_r]) or 1.0
            rel_v = vol_b / vma_b
            lower_wick = min(op_b, cl_b) - lo_b
            bar_rng = max(1e-9, hi_b - lo_b)

            if lo_b <= tr_low * 1.0015 and (cl_b > tr_low or last_c > tr_low):
                cvd_abs = (rel_v >= 1.05 or (lower_wick / bar_rng) >= 0.35 or cl_b >= op_b)
                phase_c_events.append(
                    f"SPRING_SSL_SWEEP(low={_num(lo_b)}<TR_LOW={_num(tr_low)}, Reclaimed=True, "
                    f"Vol={rel_v:.2f}x, CVD_Absorption={'CONFIRMED' if cvd_abs else 'MODERATE'})"
                )
            elif hi_b >= tr_high * 0.9985 and (cl_b < tr_high or last_c < tr_high):
                upper_wick = hi_b - max(op_b, cl_b)
                cvd_abs = (rel_v >= 1.05 or (upper_wick / bar_rng) >= 0.35 or cl_b <= op_b)
                phase_c_events.append(
                    f"UTAD_BSL_SWEEP(high={_num(hi_b)}>TR_HIGH={_num(tr_high)}, Rejected=True, "
                    f"Vol={rel_v:.2f}x, CVD_Exhaustion={'CONFIRMED' if cvd_abs else 'MODERATE'})"
                )

        # Check Schematic Type 2 (HL on low volume in Accum / LH on weak volume in Distrib)
        if not any("SPRING" in e for e in phase_c_events) and internal_hl and last_c >= val_price:
            phase_c_events.append(f"ACCUM_TYPE2_HIGHER_LOW_TEST(low={_num(spring_low)}, Above_VAL={_num(val_price)})")
        if not any("UTAD" in e for e in phase_c_events) and internal_lh and last_c <= vah_price:
            phase_c_events.append(f"DISTRIB_TYPE2_LOWER_HIGH_TEST(high={_num(utad_high)}, Below_VAH={_num(vah_price)})")

        cvd_slope_5 = float(cvd_s.iloc[-1] - cvd_s.iloc[-6]) if n >= 6 else 0.0
        price_slope_5 = float(w["close"].iloc[-1] - w["close"].iloc[-6]) if n >= 6 else 0.0
        cvd_div = "NONE"
        if price_slope_5 <= 0 and cvd_slope_5 > 0:
            cvd_div = "BULLISH_CVD_ABSORPTION(Buyers_Absorbing_Dip)"
        elif price_slope_5 > 0 and cvd_slope_5 > 0:
            cvd_div = "BULLISH_ORDERFLOW_CONFIRMATION"
        elif price_slope_5 >= 0 and cvd_slope_5 < 0:
            cvd_div = "BEARISH_CVD_ABSORPTION(Sellers_Absorbing_Rally)"
        elif price_slope_5 < 0 and cvd_slope_5 < 0:
            cvd_div = "BEARISH_ORDERFLOW_CONFIRMATION"

        out_lines.append(
            f"WYCKOFF_STAGE3_PHASE_C_CVD: Events=[{'; '.join(phase_c_events[-2:]) if phase_c_events else 'In_Range_Consolidation'}] | "
            f"Orderflow={cvd_div} | LastBarDelta={_num(deltas.iloc[-1])}"
        )

        # --- STAGE 4 & 5: Phase D (SOS/SOW + CHoCH + FVG/OB) & Phase E (LPS / LPSY Trigger) ---
        int_high = float(w["high"].iloc[-12:-3].max()) if n >= 12 else tr_high
        int_low = float(w["low"].iloc[-12:-3].min()) if n >= 12 else tr_low
        last3_hi = float(w["high"].iloc[-3:].max())
        last3_lo = float(w["low"].iloc[-3:].min())

        stage45_tags: List[str] = []
        if last_c > poc_price and (last3_hi >= int_high or last_c > val_price):
            stage45_tags.append(f"BULLISH_SOS_ABOVE_POC({_num(poc_price)})")
        if last_c < poc_price and (last3_lo <= int_low or last_c < vah_price):
            stage45_tags.append(f"BEARISH_SOW_BELOW_POC({_num(poc_price)})")

        # Check low-volume narrow-spread pullback (LPS / LPSY condition) in last 1-3 bars
        avg_sp10 = float((w["high"].iloc[-12:-2] - w["low"].iloc[-12:-2]).mean()) or 1e-9
        avg_vl10 = float(w["volume"].iloc[-12:-2].mean()) or 1e-9
        last2_sp = float((w["high"].iloc[-2:] - w["low"].iloc[-2:]).mean())
        last2_vl = float(w["volume"].iloc[-2:].mean())
        sp_rel = last2_sp / avg_sp10
        vl_rel = last2_vl / avg_vl10

        if vl_rel < 0.95 or sp_rel < 0.95:
            stage45_tags.append(f"LOW_VOL_NARROW_SPREAD_PULLBACK_LPS_LPSY(Vol={vl_rel:.2f}x, Spread={sp_rel:.2f}x->Supply/Demand_DryUp)")

        # Reference Wyckoff SL & TP levels
        sl_long = min(spring_low, tr_low) - 0.25 * atr_v
        tp1_long = tr_high if last_c < tr_high * 0.995 else (last_c + tr_span * 0.8)
        tp2_long = max(tr_high + tr_span, tp1_long + 0.6 * tr_span)

        sl_short = max(utad_high, tr_high) + 0.25 * atr_v
        tp1_short = tr_low if last_c > tr_low * 1.005 else (last_c - tr_span * 0.8)
        tp2_short = min(tr_low - tr_span, tp1_short - 0.6 * tr_span)

        out_lines.append(
            f"WYCKOFF_STAGE4_5_SOS_SOW_LPS: {', '.join(stage45_tags) or 'Monitoring_POI'} | "
            f"LONG_WYCKOFF_REF[SL_Below_Spring={_num(sl_long)}, TP1_TR_High={_num(tp1_long)}, TP2_CauseEffect={_num(tp2_long)}] | "
            f"SHORT_WYCKOFF_REF[SL_Above_UTAD={_num(sl_short)}, TP1_TR_Low={_num(tp1_short)}, TP2_CauseEffect={_num(tp2_short)}]"
        )

        return "\n".join(out_lines)
    except Exception as exc:
        log.warning(f"[WyckoffFlow] summary error: {exc}")
        return ""


def build_snapshot_from_dfs(
    dfs_by_tf: Dict[str, pd.DataFrame],
    base: str,
    strategy: "Strategy",
    price: float,
    time_label: Optional[str] = None,
    all_closed: bool = False,
    btc_dfs_by_tf: Optional[Dict[str, pd.DataFrame]] = None
) -> Tuple[str, float, float]:
    parts = [
        f"SYMBOL: {base}/USDT",
        f"CURRENT_PRICE: {_num(price)}",
        f"TIME_TEHRAN: {time_label or now_str()}"
    ]
    lowest_atr = 0.0
    tfs = sorted(strategy.timeframes, key=lambda t: TF_MINUTES.get(t, 15), reverse=True)
    for tf in tfs:
        df = dfs_by_tf.get(tf)
        if df is None or df.empty:
            continue
        specs = [
            s for s in strategy.indicators
            if not s.get("timeframe") or str(s.get("timeframe")).lower() == tf.lower()
        ]
        if not specs:
            specs = [
                {"name": "EMA", "period": 20},
                {"name": "EMA", "period": 50},
                {"name": "RSI", "period": 14}
            ]
        df = compute_indicators(df.copy(), specs)
        df["ATR14_"] = _atr(df, 14)
        closed = df if (all_closed or len(df) <= 1) else df.iloc[:-1]
        if closed.empty:
            continue
        last = closed.iloc[-1]
        atr_val = to_float(last.get("ATR14_")) or 0.0
        if atr_val > 0:
            lowest_atr = atr_val
        tail = closed.tail(25)
        ind_cols = [
            c for c in closed.columns
            if c not in ("ts", "time", "open", "high", "low", "close", "volume", "ATR14_")
        ]
        cols = ["open", "high", "low", "close", "volume"] + ind_cols
        parts.append(f"\n=== TIMEFRAME {tf} ===")
        chg_val = ((float(last["close"]) / float(closed["close"].iloc[-21])) - 1) * 100 if len(closed) > 21 else 0.0
        vol_avg = float(closed["volume"].tail(20).mean()) if len(closed) >= 5 else 1.0
        vol_rel = (float(last["volume"]) / vol_avg) if vol_avg > 0 else 1.0
        parts.append(
            f"ATR14={_num(atr_val)} | SWING_HIGH20={_num(closed['high'].tail(20).max())} | "
            f"SWING_LOW20={_num(closed['low'].tail(20).min())} | "
            f"CHANGE_20_BARS={_num(chg_val)}% | REL_VOLUME={_num(vol_rel)}x"
        )
        struct_line = _extract_structure_summary(closed)
        if struct_line:
            parts.append(struct_line)
        spike_cop_line = _extract_spike_cop_summary(closed)
        if spike_cop_line:
            parts.append(spike_cop_line)
        btc_raw = (btc_dfs_by_tf or {}).get(tf)
        btc_closed = (btc_raw if (all_closed or len(btc_raw) <= 1) else btc_raw.iloc[:-1]) if (btc_raw is not None and not btc_raw.empty) else None
        wyckoff_line = _extract_wyckoff_flow_summary(closed, btc_closed, base)
        if wyckoff_line:
            parts.append(wyckoff_line)
        parts.append("LAST 25 CLOSED CANDLES (oldest -> newest), columns: time," + ",".join(cols))
        for _, row in tail.iterrows():
            t_str = row["time"].strftime("%m-%d %H:%M") if hasattr(row["time"], "strftime") else str(row["time"])[:16]
            parts.append(t_str + "," + ",".join(_num(row[c]) for c in cols))
        if not all_closed and len(df) > 1:
            forming = df.iloc[-1]
            parts.append(
                f"FORMING_CANDLE (unclosed): open={_num(forming['open'])} high={_num(forming['high'])} "
                f"low={_num(forming['low'])} close={_num(forming['close'])}"
            )
    return "\n".join(parts), price, lowest_atr


def build_snapshot(md: MarketData, base: str, strategy: "Strategy") -> Tuple[str, float, float]:
    limit = required_candles(strategy.indicators, strategy.candles)
    price = md.price(base)
    dfs = {tf: md.ohlcv(base, tf, limit) for tf in strategy.timeframes}
    btc_dfs: Dict[str, pd.DataFrame] = {}
    if base.upper() != "BTC":
        for tf in strategy.timeframes:
            try:
                btc_dfs[tf] = md.ohlcv("BTC", tf, min(limit, 120))
            except Exception:
                pass
    return build_snapshot_from_dfs(dfs, base, strategy, price, all_closed=False, btc_dfs_by_tf=btc_dfs)


def extract_json(text: str) -> Optional[Dict[str, Any]]:
    if not text:
        return None
    cleaned = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL | re.IGNORECASE)
    cleaned = (
        cleaned.replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("«", '"')
        .replace("»", '"')
    )
    candidates: List[str] = []
    for m in re.finditer(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, re.DOTALL):
        candidates.append(m.group(1))

    start = cleaned.find("{")
    while start != -1:
        depth, in_str, escp = 0, False, False
        for i in range(start, len(cleaned)):
            ch = cleaned[i]
            if in_str:
                if escp:
                    escp = False
                elif ch == "\\":
                    escp = True
                elif ch == '"':
                    in_str = False
                continue
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    candidates.append(cleaned[start:i + 1])
                    break
        start = cleaned.find("{", start + 1)

    parsed_objs: List[Dict[str, Any]] = []
    for cand in candidates:
        for attempt in (cand, re.sub(r",\s*([}\]])", r"\1", cand)):
            try:
                obj = json.loads(attempt)
                if isinstance(obj, dict):
                    parsed_objs.append(obj)
                    break
            except Exception:
                continue

    if not parsed_objs:
        dec_m = re.search(r'["\']?decision["\']?\s*:\s*["\']?(LONG|SHORT|NONE)["\']?', cleaned, re.IGNORECASE)
        if dec_m:
            fallback: Dict[str, Any] = {"decision": dec_m.group(1).upper()}
            for k in ("entry", "stop_loss", "confidence"):
                km = re.search(rf'["\']?{k}["\']?\s*:\s*([-+]?\d+(?:\.\d+)?)', cleaned, re.IGNORECASE)
                if km:
                    fallback[k] = float(km.group(1))
            et_m = re.search(r'["\']?entry_type["\']?\s*:\s*["\']?(market|limit)["\']?', cleaned, re.IGNORECASE)
            if et_m:
                fallback["entry_type"] = et_m.group(1).lower()
            tp_m = re.search(r'["\']?take_profits["\']?\s*:\s*\[([^\]]+)\]', cleaned, re.IGNORECASE)
            if tp_m:
                fallback["take_profits"] = [float(x) for x in re.findall(r'[-+]?\d+(?:\.\d+)?', tp_m.group(1))]
            rs_m = re.search(r'["\']?reason["\']?\s*:\s*["\']([^"\']+)["\']', cleaned, re.IGNORECASE)
            if rs_m:
                fallback["reason"] = rs_m.group(1)
            return fallback
        return None
    for obj in parsed_objs:
        if any(k in obj for k in ("decision", "rules", "timeframes", "take_profits")):
            return obj
    return parsed_objs[-1]


class AIClient:
    def __init__(self):
        raw_url = Config.AI_API_URL.rstrip("/")
        if Config.AI_API_STYLE == "openai" and raw_url and not raw_url.endswith("/chat/completions"):
            if raw_url.endswith("/v1"):
                raw_url = f"{raw_url}/chat/completions"
            elif "/api/" not in raw_url and not raw_url.endswith("/ask"):
                raw_url = f"{raw_url}/v1/chat/completions"
        self.url = raw_url
        self._local = threading.local()
        self._dead_models: set = set()

    def _session(self) -> requests.Session:
        s = getattr(self._local, "session", None)
        if s is None:
            s = requests.Session()
            self._local.session = s
        return s

    def ask(self, system: str, user: str) -> Optional[str]:
        if not self.url:
            log.error("[AI] AI_API_URL is not configured.")
            return None
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if Config.AI_API_KEY:
            headers["Authorization"] = f"Bearer {Config.AI_API_KEY}"
            headers["x-api-key"] = Config.AI_API_KEY

        sess = self._session()
        is_openai = Config.AI_API_STYLE == "openai" or "nvidia.com" in self.url or self.url.endswith("/chat/completions")

        candidates = [Config.AI_MODEL]
        if is_openai and "nvidia.com" in self.url:
            for fb_m in (
                "nvidia/nemotron-3.5-lightning-30b-a3b",
                "mistralai/mistral-large-4-1t-a52b",
                "deepseek-ai/deepseek-v4.1-flash",
                "z-ai/glm-5.3-flash",
            ):
                if fb_m not in candidates:
                    candidates.append(fb_m)
        models_to_try = [m for m in candidates if m not in self._dead_models] or candidates

        for model_name in models_to_try:
            if is_openai:
                payload: Dict[str, Any] = {
                    "model": model_name,
                    "temperature": 0.1,
                    "max_tokens": 4096,
                    "messages": [
                        {"role": "system", "content": system},
                        {"role": "user", "content": user}
                    ]
                }
                if "nvidia.com" in self.url:
                    payload["chat_template_kwargs"] = {"enable_thinking": False}
            else:
                payload = {"prompt1": system, "prompt2": user, "key": Config.AI_API_KEY}

            for attempt in range(1, Config.AI_RETRIES + 2):
                try:
                    r = sess.post(self.url, json=payload, headers=headers, timeout=Config.AI_TIMEOUT)
                    if r.status_code in (404, 410) and is_openai and len(candidates) > 1:
                        self._dead_models.add(model_name)
                        log.warning(f"[AI] model '{model_name}' returned HTTP {r.status_code}, switching to active fallback model...")
                        break
                    if r.status_code != 200:
                        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
                    try:
                        body = r.json()
                    except Exception:
                        body = r.text
                    text = self._extract_text(body)
                    if text:
                        return text
                    raise RuntimeError("Empty AI response payload")
                except Exception as exc:
                    log.warning(f"[AI] ({model_name}) attempt {attempt} failed: {exc}")
                    time.sleep(min(6, 2 * attempt))
        return None

    @classmethod
    def _extract_text(cls, data: Any) -> Optional[str]:
        if isinstance(data, str):
            s = data.strip()
            if s.startswith("{") and s.endswith("}"):
                try:
                    inner = json.loads(s)
                    if isinstance(inner, dict) and not any(k in inner for k in ("decision", "rules")):
                        extracted = cls._extract_text(inner)
                        if extracted:
                            return extracted
                except Exception:
                    pass
            return s
        if not isinstance(data, dict):
            return None
        for k in ("response", "text", "result", "content", "output", "answer", "message", "reasoning_content"):
            val = data.get(k)
            if isinstance(val, str) and val.strip():
                return val.strip()
            if isinstance(val, dict):
                sub = cls._extract_text(val)
                if sub:
                    return sub
        root = data.get("data") if isinstance(data.get("data"), dict) else data
        try:
            msg_obj = root["choices"][0]["message"]
            content = msg_obj.get("content") or msg_obj.get("reasoning_content")
            if isinstance(content, str) and content.strip():
                return content.strip()
        except Exception:
            pass
        if isinstance(data.get("data"), (dict, str)):
            return cls._extract_text(data["data"])
        return None

    def ask_json(self, system: str, user: str) -> Optional[Dict[str, Any]]:
        raw = self.ask(system, user)
        return extract_json(raw or "")


@dataclass
class Strategy:
    id: str
    name: str
    text: str
    rules: List[str] = field(default_factory=list)
    timeframes: List[str] = field(default_factory=lambda: ["15m"])
    indicators: List[Dict[str, Any]] = field(default_factory=list)
    cycle_minutes: int = 15
    symbols: List[str] = field(default_factory=list)
    direction: str = "both"
    candles: int = 150
    sl_rule: str = "Below/above the recent swing or 1.5x ATR"
    tp_rule: str = "TP1=1.5R, TP2=2.5R, TP3=4R"
    tp_fractions: List[float] = field(default_factory=lambda: [0.5, 0.3, 0.2])
    move_sl_to_be: bool = True
    order_expiry_minutes: int = 60
    active: bool = True
    created_at: str = field(default_factory=now_str)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Strategy":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


class StrategyRepo:
    @staticmethod
    def _sort_key(kv: Tuple[str, Any]) -> Tuple[int, str]:
        k = str(kv[0])
        m = re.search(r"(\d+)", k)
        return (int(m.group(1)) if m else 999999, k)

    @classmethod
    def all(cls) -> List[Strategy]:
        data = STRATEGIES_DB.load()
        out: List[Strategy] = []
        for _, v in sorted(data.items(), key=cls._sort_key):
            if isinstance(v, dict) and "id" in v and "name" in v:
                try:
                    out.append(Strategy.from_dict(v))
                except Exception as exc:
                    log.warning(f"[StrategyRepo] skipping invalid entry: {exc}")
        return out

    @staticmethod
    def get(sid: str) -> Optional[Strategy]:
        d = STRATEGIES_DB.load().get(sid)
        return Strategy.from_dict(d) if isinstance(d, dict) else None

    @staticmethod
    def save(s: Strategy) -> None:
        STRATEGIES_DB.update(lambda d: d.__setitem__(s.id, s.to_dict()))

    @staticmethod
    def delete(sid: str) -> bool:
        return bool(STRATEGIES_DB.update(lambda d: d.pop(sid, None)))

    @staticmethod
    def next_id() -> str:
        ids = [int(k[1:]) for k in STRATEGIES_DB.load() if re.fullmatch(r"S\d+", str(k))]
        return f"S{max(ids, default=0) + 1}"


PARSE_PROMPT = (
    "You are an experienced discretionary crypto trader and quantitative strategy architect.\n"
    "Convert the user's trading strategy (Persian or English, whether Indicator-based, Price Action, SMC, RTM, FVG, OrderBlock, or Multi-Timeframe) into a JSON object. Output JSON only.\n"
    "IMPORTANT: Frame 'rules' as practical trading guidelines and confluences rather than brittle, impossible-to-satisfy simultaneous constraints. Allow the live AI trader room to interpret market dynamics, recent candles (last 3-5 bars), and momentum.\n"
    "Schema:\n"
    "{\n"
    ' "name": "short descriptive name in Persian or English",\n'
    ' "rules": ["clear, practical trading guidelines & confluences for LONG/SHORT that a real human trader uses"],\n'
    ' "timeframes": ["15m","1h"],\n'
    ' "indicators": [{"name":"RSI","timeframe":"15m","period":14}, {"name":"EMA","timeframe":"1h","period":200},\n'
    '                {"name":"MACD","timeframe":"15m","fast":12,"slow":26,"signal":9},\n'
    '                {"name":"BB","timeframe":"15m","period":20,"std":2}, {"name":"SUPERTREND","timeframe":"1h","period":10,"multiplier":3}],\n'
    ' "cycle_minutes": 15,\n'
    ' "direction": "both|long|short",\n'
    ' "sl_rule": "practical stop loss placement guideline",\n'
    ' "tp_rule": "practical take profits placement guideline",\n'
    ' "tp_fractions": [0.5,0.3,0.2],\n'
    ' "move_sl_to_be": true,\n'
    ' "order_expiry_minutes": 60\n'
    "}\n"
    "Supported indicator names: " + ", ".join(SUPPORTED_INDICATORS) + ".\n"
    "Allowed timeframes: 1m,3m,5m,15m,30m,1h,2h,4h,6h,12h,1d,1w.\n"
    "Keep custom parameters mentioned by the user. If cycle_minutes is not given, use the lowest timeframe in minutes (min 5, max 240)."
)


class StrategyParser:
    def __init__(self, ai: AIClient):
        self.ai = ai

    def parse(self, text: str, sid: str) -> Strategy:
        data = self.ai.ask_json(PARSE_PROMPT, f"STRATEGY:\n{text.strip()}")
        if data:
            try:
                return self._normalize(data, text, sid)
            except Exception as exc:
                log.warning(f"[Parser] normalize failed: {exc}")
        log.info("[Parser] Using heuristic fallback parser.")
        return self._heuristic(text, sid)

    def _normalize(self, d: Dict[str, Any], text: str, sid: str) -> Strategy:
        raw_tfs = d.get("timeframes") or []
        if isinstance(raw_tfs, str):
            raw_tfs = [x.strip() for x in raw_tfs.split(",") if x.strip()]
        tfs: List[str] = []
        for x in raw_tfs:
            tf_s = str(x).strip().lower()
            if tf_s in TF_MINUTES and tf_s not in tfs:
                tfs.append(tf_s)
        if not tfs:
            tfs = ["15m"]

        inds: List[Dict[str, Any]] = []
        valid_ind_names = set(SUPPORTED_INDICATORS + ["BOLLINGER", "SUPER_TREND", "VOLUME_MA", "KELTNER"])
        for ind in d.get("indicators") or []:
            if not isinstance(ind, dict):
                continue
            ind_name = str(ind.get("name", "")).strip().upper()
            if ind_name not in valid_ind_names:
                continue
            clean_ind = dict(ind)
            clean_ind["name"] = ind_name
            tf_ind = str(clean_ind.get("timeframe") or "").strip().lower()
            if tf_ind:
                if tf_ind in TF_MINUTES:
                    clean_ind["timeframe"] = tf_ind
                    if tf_ind not in tfs:
                        tfs.append(tf_ind)
                else:
                    clean_ind.pop("timeframe", None)
            inds.append(clean_ind)

        raw_fr = d.get("tp_fractions") or [0.5, 0.3, 0.2]
        if not isinstance(raw_fr, list):
            raw_fr = [0.5, 0.3, 0.2]
        fr = [v for v in (to_float(x) for x in raw_fr) if v is not None and v > 0]
        if not fr:
            fr = [0.5, 0.3, 0.2]
        total = sum(fr) or 1.0
        lowest = min(TF_MINUTES[t] for t in tfs)
        direction = str(d.get("direction", "both")).strip().lower()
        if direction not in ("both", "long", "short"):
            direction = "both"

        raw_rules = d.get("rules") or []
        if isinstance(raw_rules, str):
            raw_rules = [ln.strip() for ln in raw_rules.splitlines() if ln.strip()]

        return Strategy(
            id=sid,
            name=str(d.get("name") or f"Strategy {sid}").strip()[:60],
            text=text.strip(),
            rules=[str(r).strip() for r in raw_rules if str(r).strip()][:20] or [text.strip()],
            timeframes=tfs,
            indicators=inds,
            cycle_minutes=int(max(1, min(1440, to_float(d.get("cycle_minutes")) or max(5, min(240, lowest))))),
            direction=direction,
            sl_rule=str(d.get("sl_rule") or Strategy.__dataclass_fields__["sl_rule"].default),
            tp_rule=str(d.get("tp_rule") or Strategy.__dataclass_fields__["tp_rule"].default),
            tp_fractions=[round(x / total, 4) for x in fr][:3],
            move_sl_to_be=bool(d.get("move_sl_to_be", True)),
            order_expiry_minutes=int(max(5, to_float(d.get("order_expiry_minutes")) or 60)),
        )

    def _heuristic(self, text: str, sid: str) -> Strategy:
        low = norm_digits(text).lower()
        tfs = list(dict.fromkeys(t for t in re.findall(r"\b(\d{1,2}[mhdw])\b", low) if t in TF_MINUTES))
        for fa_pat, tf_code in (
            (r"(\d+)\s*دقیقه", "m"),
            (r"(\d+)\s*ساعت", "h"),
            (r"روزانه|دیلی", "1d"),
        ):
            for m in re.finditer(fa_pat, low):
                cand = tf_code if tf_code == "1d" else f"{m.group(1)}{tf_code}"
                if cand in TF_MINUTES and cand not in tfs:
                    tfs.append(cand)
        if not tfs:
            tfs = ["15m"]

        inds: List[Dict[str, Any]] = []
        for name in ("rsi", "atr", "adx", "cci", "mfi", "willr"):
            matches = re.findall(rf"{name}\s*\(?\s*(\d+)", low)
            if matches:
                for p in matches:
                    inds.append({"name": name.upper(), "period": int(p)})
            elif name in low:
                inds.append({"name": name.upper(), "period": 14})
        for name in ("ema", "sma"):
            for p in re.findall(rf"{name}\s*\(?\s*(\d+)", low):
                inds.append({"name": name.upper(), "period": int(p)})
        if "macd" in low or "مکدی" in low.replace(" ", ""):
            inds.append({"name": "MACD"})
        if "bollinger" in low or "بولینگر" in low:
            inds.append({"name": "BB", "period": 20, "std": 2})
        if "supertrend" in low or "سوپرترند" in low:
            inds.append({"name": "SUPERTREND", "period": 10, "multiplier": 3})
        if "stoch" in low or "استوکاستیک" in low:
            inds.append({"name": "STOCH"})
        if "ichimoku" in low or "ایچیموکو" in low:
            inds.append({"name": "ICHIMOKU"})

        cyc = re.search(r"(?:هر|every)\s*(\d+)\s*(?:دقیقه|min)", low)
        direction = "long" if re.search(r"فقط\s*(?:خرید|لانگ)|long only", low) else (
            "short" if re.search(r"فقط\s*(?:فروش|شورت)|short only", low) else "both"
        )
        return Strategy(
            id=sid,
            name=text.strip().splitlines()[0][:45] or f"Strategy {sid}",
            text=text.strip(),
            rules=[text.strip()],
            timeframes=tfs,
            indicators=inds,
            cycle_minutes=int(cyc.group(1)) if cyc else max(5, min(240, min(TF_MINUTES[t] for t in tfs))),
            direction=direction
        )


def indicator_label(ind: Dict[str, Any]) -> str:
    params = ", ".join(f"{k}={v}" for k, v in ind.items() if k not in ("name", "timeframe"))
    tf = f"@{ind['timeframe']}" if ind.get("timeframe") else ""
    return f"{str(ind.get('name', '')).upper()}{tf}" + (f"({params})" if params else "")


@dataclass
class Signal:
    id: str
    strategy_id: str
    strategy_name: str
    symbol: str
    side: str
    entry: float
    entry_type: str
    sl: float
    tps: List[float]
    confidence: int
    rr: float
    reason: str
    price_at_signal: float
    grade: str = "A"
    checks: List[Dict[str, Any]] = field(default_factory=list)
    invalidation: str = "لمس TP قبل از رسیدن قیمت به نقطه ورود"
    unconfirmed: str = "ندارد (تایید کامل)"
    created_at: str = field(default_factory=lambda: now().isoformat())


AUDIT_PROMPT = (
    "You are CROS v2, an experienced, adaptive human-like discretionary crypto trader.\n"
    "Your goal is to evaluate the user's STRATEGY as a flexible framework while reading real-time market dynamics, momentum, and price action.\n"
    "CRITICAL TRADING PHILOSOPHY:\n"
    "1. DO NOT act like a rigid, brittle robot or strict rule-auditor that rejects every setup over minor details.\n"
    "2. Real markets are dynamic and noisy: indicator crossovers, pullbacks, sweeps, or pattern completions that happened 1 to 5 candles ago are STILL VALID if the momentum and structure remain intact.\n"
    "3. Near-misses count as confluence: for example, if a rule says RSI < 30 and RSI reached 32 with a strong bullish rejection, a real trader takes the trade!\n"
    "4. You may use both closed candles and the forming candle to judge live momentum and trigger entries.\n"
    "5. MARKET-DRIVEN WIN RATE EVALUATION (CRITICAL RULE FOR 'confidence'):\n"
    "   - In the output, 'confidence' represents the estimated realistic WIN RATE (0-100%) of this setup reaching Take Profit (TP) under the CURRENT LIVE MARKET CONDITIONS.\n"
    "   - DO NOT determine 'confidence' merely by how closely the trade matches the textual strategy rules or checklist!\n"
    "   - Base 'confidence' strictly on the trade's intrinsic value, market momentum, and realistic probability of hitting TP:\n"
    "     * Runway to Target: Is there a clear, open path to TP, or are there heavy obstacles/support/resistance in the way?\n"
    "     * Market Momentum & Trend: Is the broader trend and order flow actively supporting this move?\n"
    "     * Volatility & Liquidity: Does the current volatility and volume support a clean reach of TP before SL?\n"
    "     * A realistic estimated win rate: 55-65% for acceptable setups in standard market conditions; 70-80% for strong momentum with high probability of reaching TP; 85-95% for top-tier prime conditions with frictionless pathway to target.\n"
    "6. If market dynamics and price action favor the trade, issue the LONG or SHORT signal with the realistic WIN RATE percentage and appropriate grade (A+, A, B, or C).\n"
    "7. You can choose 'market' entry if price is ready to move now, or 'limit' entry on a nearby logical pullback level.\n"
    "Return ONLY this exact JSON schema:\n"
    "{\n"
    ' "decision": "LONG" | "SHORT" | "NONE",\n'
    ' "grade": "A+" | "A" | "B" | "C" | "NONE",\n'
    ' "checks": [{"rule": "short guideline/factor in Persian", "passed": true|false, "evidence": "practical trader observation from data"}],\n'
    ' "entry_type": "market" | "limit",\n'
    ' "entry": number,\n'
    ' "stop_loss": number,\n'
    ' "take_profits": [tp1, tp2, tp3],\n'
    ' "confidence": 0-100,\n'
    ' "invalidation": "very short Persian phrase when setup becomes invalid (e.g. لمس TP قبل از رسیدن قیمت به نقطه ورود)",\n'
    ' "unconfirmed": "Persian note of which check or condition is not fully confirmed, or \'ندارد (تایید کامل)\'",\n'
    ' "reason": "human-trader style technical analysis in Persian explaining why the setup is actionable and its probability of reaching TP based on current market dynamics"\n'
    "}\n"
    "Trade geometry rules when decision is LONG or SHORT:\n"
    "- LONG geometry: stop_loss < entry < tp1 < tp2 < tp3.\n"
    "- SHORT geometry: tp3 < tp2 < tp1 < entry < stop_loss.\n"
    "- Even if one minor check in 'checks' has passed=false, you CAN STILL output LONG or SHORT if the overall setup and market dynamics are favorable."
)


class SignalEngine:
    def __init__(self, ai: AIClient):
        self.ai = ai

    def _build_user_prompt(self, strategy: Strategy, snapshot: str) -> str:
        direction_txt = {
            "both": "LONG and SHORT allowed",
            "long": "LONG only",
            "short": "SHORT only"
        }.get(strategy.direction, "LONG and SHORT allowed")

        flex = str(SETTINGS.get("ai_flexibility") or "adaptive").lower()
        if flex == "aggressive":
            flex_note = (
                "TRADER MODE: AGGRESSIVE / OPPORTUNITY-SEEKING. Actively look for actionable LONG/SHORT setups. "
                "If at least 50-60% of the strategy's concept or price action aligns, take the trade with proper SL/TP."
            )
        elif flex == "conservative":
            flex_note = (
                "TRADER MODE: BALANCED / SELECTIVE. Look for high-quality confluences with clear structure."
            )
        else:
            flex_note = (
                "TRADER MODE: ADAPTIVE HUMAN TRADER. Interpret the strategy dynamically based on market context. "
                "Do not reject good setups over minor numerical discrepancies or 1-4 candle timing offsets."
            )

        win_rate_note = (
            "WIN RATE & TRADE VALUE DIRECTIVE:\n"
            "Estimate 'confidence' strictly as the trade's realistic WIN RATE (probability of reaching TP) under CURRENT live market dynamics, "
            "momentum, and liquidity runway. Do NOT grade it based on theoretical strategy text compliance; assess how likely the market is to actually deliver TP."
        )

        return (
            f"STRATEGY [{strategy.id}] {strategy.name}\nDIRECTION: {direction_txt}\n"
            f"{flex_note}\n\n"
            f"{win_rate_note}\n\n"
            f"STRATEGY CONCEPT & DESCRIPTION:\n{strategy.text}\n\nGUIDELINES & CONFLUENCES:\n" +
            "\n".join(f"{i + 1}. {r}" for i, r in enumerate(strategy.rules)) +
            f"\n\nSTOP LOSS GUIDELINE: {strategy.sl_rule}\nTAKE PROFIT GUIDELINE: {strategy.tp_rule}\n"
            f"INDICATORS: {', '.join(indicator_label(i) for i in strategy.indicators) or 'Pure Price Action / SMC'}\n\n"
            f"MARKET DATA:\n{snapshot}"
        )

    def inspect_raw(self, strategy: Strategy, snapshot: str) -> Optional[Dict[str, Any]]:
        user = self._build_user_prompt(strategy, snapshot)
        return self.ai.ask_json(AUDIT_PROMPT, user)

    def evaluate(
        self,
        strategy: Strategy,
        base: str,
        snapshot: str,
        price: float,
        atr: float
    ) -> Tuple[Optional[Signal], str]:
        data = self.inspect_raw(strategy, snapshot)
        if not data:
            return None, "AI returned no valid JSON"

        decision = str(data.get("decision", "NONE")).strip().upper()
        if decision not in ("LONG", "SHORT"):
            return None, f"HOLD: {str(data.get('reason', 'No setup'))[:160]}"

        side = decision.lower()
        if strategy.direction != "both" and strategy.direction != side:
            return None, f"{decision} not allowed by strategy direction ({strategy.direction})"

        checks = [c for c in (data.get("checks") or []) if isinstance(c, dict)]

        st = SETTINGS.all()
        entry_type = str(data.get("entry_type", "market")).strip().lower()
        if entry_type not in ("market", "limit"):
            entry_type = "market"
        if st.get("entry_order_type") in ("market", "limit"):
            entry_type = st["entry_order_type"]

        entry = to_float(data.get("entry")) or price
        if entry_type == "market":
            entry = price
        elif (side == "long" and entry >= price) or (side == "short" and entry <= price):
            entry_type, entry = "market", price

        default_sl_dist = (1.5 * atr) if atr > 0 else (entry * 0.015)
        sl = to_float(data.get("stop_loss"))
        if not sl:
            sl = entry - default_sl_dist if side == "long" else entry + default_sl_dist

        if side == "long" and sl >= entry:
            sl = entry - default_sl_dist
        elif side == "short" and sl <= entry:
            sl = entry + default_sl_dist

        risk = abs(entry - sl)
        min_risk = max(entry * 0.0008, (0.15 * atr) if atr > 0 else 0.0)
        max_risk = entry * 0.20
        if risk < min_risk:
            risk = max(min_risk, default_sl_dist * 0.5)
            sl = entry - risk if side == "long" else entry + risk
        elif risk > max_risk:
            risk = max_risk
            sl = entry - risk if side == "long" else entry + risk

        raw_tps = data.get("take_profits")
        if isinstance(raw_tps, (int, float, str)):
            raw_tps = [raw_tps]
        tps = [t for t in (to_float(x) for x in (raw_tps or [])) if t and t > 0]
        if side == "long":
            tps = sorted(t for t in tps if t > entry)
            if not tps:
                tps = [entry + 1.5 * risk, entry + 2.5 * risk, entry + 4.0 * risk]
        else:
            tps = sorted((t for t in tps if t < entry), reverse=True)
            if not tps:
                tps = [entry - 1.5 * risk, entry - 2.5 * risk, entry - 4.0 * risk]
        tps = tps[:3]

        dev = abs(entry - price) / price * 100.0
        max_dev = float(st.get("max_entry_deviation_pct", 3.0))
        if entry_type == "limit":
            max_dev = max(max_dev, 12.0)
        if dev > max_dev:
            entry_type, entry = "market", price
            sl = entry - risk if side == "long" else entry + risk
            tps = (
                [entry + 1.5 * risk, entry + 2.5 * risk, entry + 4.0 * risk]
                if side == "long"
                else [entry - 1.5 * risk, entry - 2.5 * risk, entry - 4.0 * risk]
            )

        fr = (strategy.tp_fractions + [0.5, 0.3, 0.2])[:len(tps)]
        fr_sum = sum(fr) or 1.0
        fr = [x / fr_sum for x in fr]
        weighted_rr = sum(f * (abs(tp - entry) / risk) for f, tp in zip(fr, tps))
        first_rr = abs(tps[0] - entry) / risk
        max_rr = abs(tps[-1] - entry) / risk
        effective_rr = max(first_rr, weighted_rr, max_rr * 0.7)

        min_rr = float(st.get("min_rr", 1.1))
        if effective_rr < min_rr:
            return None, f"RR {effective_rr:.2f} < min {min_rr}"

        conf = int(to_float(data.get("confidence")) or 75)
        min_conf = int(st.get("min_confidence", 60))
        if conf < min_conf:
            return None, f"Confidence {conf}% < min {min_conf}%"

        grade = str(data.get("grade") or ("A+" if conf >= 85 else ("A" if conf >= 70 else "B"))).strip().upper()
        if grade not in ("A+", "A", "B", "C"):
            grade = "A+" if conf >= 85 else ("A" if conf >= 70 else "B")

        inval = str(data.get("invalidation") or "").strip()
        if not inval or inval.lower() in ("none", "null", ""):
            if entry_type == "limit":
                inval = "لمس TP قبل از رسیدن قیمت به نقطه ورود"
            else:
                inval = "کلوز کندل خلاف جهت فراتر از حد ضرر"

        failed_checks = [str(c.get("rule", "")) for c in checks if not str(c.get("passed", "true")).lower() in ("true", "1", "yes")]
        unconf = str(data.get("unconfirmed") or "").strip()
        if not unconf or unconf.lower() in ("none", "null", "ندارد"):
            if failed_checks:
                unconf = "، ".join(f for f in failed_checks[:2] if f)
            else:
                unconf = "ندارد (تایید کامل)"

        return Signal(
            id=short_id(),
            strategy_id=strategy.id,
            strategy_name=strategy.name,
            symbol=base,
            side=side,
            entry=entry,
            entry_type=entry_type,
            sl=sl,
            tps=tps,
            confidence=conf,
            rr=round(effective_rr, 2),
            reason=str(data.get("reason", ""))[:350],
            price_at_signal=price,
            grade=grade,
            checks=checks[:8],
            invalidation=inval[:140],
            unconfirmed=unconf[:140],
        ), "OK"


class BacktestEngine:
    def __init__(self, md: MarketData, se: SignalEngine):
        self.md = md
        self.se = se
        self.active_runs: set = set()
        self.lock = threading.Lock()

    def is_running(self, key: str) -> bool:
        with self.lock:
            return key in self.active_runs

    def find_setups(self, strategy: Strategy, dfs_by_tf: Dict[str, pd.DataFrame], max_setups: int = 10) -> List[Dict[str, Any]]:
        strat_text = f"{strategy.text} {strategy.name} {strategy.id}".lower()
        is_wyckoff = any(k in strat_text for k in ("wyckoff", "وایکوف", "spring", "utad", "frvp", "lps", "lpsy"))
        is_spike_fib = (not is_wyckoff) and any(k in strat_text for k in ("spike", "اسپایک", "fib", "فیبوناچی", "cop"))

        tfs_sorted = sorted(dfs_by_tf.keys(), key=lambda t: TF_MINUTES.get(t, 15))
        base_tf = tfs_sorted[0] if tfs_sorted else "15m"
        base_df = dfs_by_tf.get(base_tf)
        if base_df is None or len(base_df) < 40:
            return []

        setups: List[Dict[str, Any]] = []
        n = len(base_df)

        if is_wyckoff:
            vol_ma = base_df["volume"].rolling(20, min_periods=5).mean().bfill()
            for idx in range(35, n - 5):
                win_ab = base_df.iloc[idx - 30:idx - 3]
                tr_hi = float(np.percentile(win_ab["high"].values, 90))
                tr_lo = float(np.percentile(win_ab["low"].values, 10))
                rec3 = base_df.iloc[idx - 3:idx + 1]
                cur = base_df.iloc[idx]
                v_rel = float(cur["volume"]) / max(1e-9, float(vol_ma.iloc[idx]))

                if float(rec3["low"].min()) <= tr_lo and float(cur["close"]) > tr_lo and strategy.direction in ("both", "long"):
                    setups.append({
                        "idx": idx,
                        "ts": int(cur["ts"]),
                        "time": str(cur["time"])[:19],
                        "price": float(cur["close"]),
                        "tf": base_tf,
                        "type": "WYCKOFF_SPRING_SOS",
                        "desc": f"وایکوف Spring + بازگشت به رنج و تایید SOS/LPS (حجم نسبی {v_rel:.1f}x)"
                    })
                elif float(rec3["high"].max()) >= tr_hi and float(cur["close"]) < tr_hi and strategy.direction in ("both", "short"):
                    setups.append({
                        "idx": idx,
                        "ts": int(cur["ts"]),
                        "time": str(cur["time"])[:19],
                        "price": float(cur["close"]),
                        "tf": base_tf,
                        "type": "WYCKOFF_UTAD_SOW",
                        "desc": f"وایکوف UTAD + بازگشت به رنج و تایید SOW/LPSY (حجم نسبی {v_rel:.1f}x)"
                    })
        elif is_spike_fib:
            i = 30
            while i < n - 6:
                if base_df["close"].iloc[i] >= base_df["open"].iloc[i]:
                    start_i = i
                    start_p = float(base_df["low"].iloc[i])
                    j = i + 1
                    while j < n - 3:
                        prev = base_df.iloc[j - 1]
                        curr = base_df.iloc[j]
                        if curr["close"] >= curr["open"] and curr["high"] >= prev["high"] * 0.9995:
                            j += 1
                        else:
                            break
                    bars = j - start_i
                    if bars >= 2:
                        peak_p = float(base_df["high"].iloc[start_i:j].max())
                        pct = (peak_p - start_p) / start_p * 100
                        if pct >= 0.35 and strategy.direction in ("both", "long"):
                            setup_idx = min(n - 3, j + 1)
                            setups.append({
                                "idx": setup_idx,
                                "ts": int(base_df["ts"].iloc[setup_idx]),
                                "time": str(base_df["time"].iloc[setup_idx])[:19],
                                "price": float(base_df["close"].iloc[setup_idx]),
                                "tf": base_tf,
                                "type": "BULLISH_SPIKE",
                                "desc": f"اسپایک صعودی ({bars} کندل، {pct:.1f}% رشد)"
                            })
                    i = max(i + 1, j)
                    continue
                elif base_df["close"].iloc[i] <= base_df["open"].iloc[i]:
                    start_i = i
                    start_p = float(base_df["high"].iloc[i])
                    j = i + 1
                    while j < n - 3:
                        prev = base_df.iloc[j - 1]
                        curr = base_df.iloc[j]
                        if curr["close"] <= curr["open"] and curr["low"] <= prev["low"] * 1.0005:
                            j += 1
                        else:
                            break
                    bars = j - start_i
                    if bars >= 2:
                        trough_p = float(base_df["low"].iloc[start_i:j].min())
                        pct = (start_p - trough_p) / start_p * 100
                        if pct >= 0.35 and strategy.direction in ("both", "short"):
                            setup_idx = min(n - 3, j + 1)
                            setups.append({
                                "idx": setup_idx,
                                "ts": int(base_df["ts"].iloc[setup_idx]),
                                "time": str(base_df["time"].iloc[setup_idx])[:19],
                                "price": float(base_df["close"].iloc[setup_idx]),
                                "tf": base_tf,
                                "type": "BEARISH_SPIKE",
                                "desc": f"اسپایک نزولی ({bars} کندل، {pct:.1f}% ریزش)"
                            })
                    i = max(i + 1, j)
                    continue
                i += 1
        else:
            default_specs = list(strategy.indicators) or [
                {"name": "RSI", "period": 14},
                {"name": "EMA", "period": 20},
                {"name": "EMA", "period": 50},
                {"name": "BB", "period": 20, "std": 2.0}
            ]
            ind_df = compute_indicators(base_df, default_specs)
            rsi_cols = [c for c in ind_df.columns if c.startswith("RSI_")]
            ema_cols = sorted([c for c in ind_df.columns if c.startswith("EMA_")], key=lambda x: int(x.split("_")[1]))
            bb_low_cols = [c for c in ind_df.columns if c.startswith("BB_LOW_")]
            bb_up_cols = [c for c in ind_df.columns if c.startswith("BB_UP_")]
            has_macd = "MACD" in ind_df.columns and "MACD_SIGNAL" in ind_df.columns
            st_cols = [c for c in ind_df.columns if c.startswith("SUPERTREND_")]

            for idx in range(35, n - 5):
                row = ind_df.iloc[idx]
                prev = ind_df.iloc[idx - 1]
                flagged = False
                desc = ""

                if rsi_cols:
                    rc = rsi_cols[0]
                    rsi_val = float(row.get(rc, 50))
                    past_rsi = ind_df[rc].iloc[max(0, idx - 4):idx]
                    min_past = float(past_rsi.min()) if not past_rsi.empty else 50.0
                    max_past = float(past_rsi.max()) if not past_rsi.empty else 50.0
                    if min_past <= 36.0 and rsi_val >= 38.5 and strategy.direction in ("both", "long"):
                        flagged, desc = True, f"برگشت RSI از اشباع فروش ({min_past:.1f} ➜ {rsi_val:.1f})"
                    elif max_past >= 64.0 and rsi_val <= 61.5 and strategy.direction in ("both", "short"):
                        flagged, desc = True, f"برگشت RSI از اشباع خرید ({max_past:.1f} ➜ {rsi_val:.1f})"

                if not flagged and len(ema_cols) >= 2:
                    ef, es = ema_cols[0], ema_cols[1]
                    if prev[ef] <= prev[es] and row[ef] > row[es] and strategy.direction in ("both", "long"):
                        flagged, desc = True, f"تقاطع صعودی {ef}/{es}"
                    elif prev[ef] >= prev[es] and row[ef] < row[es] and strategy.direction in ("both", "short"):
                        flagged, desc = True, f"تقاطع نزولی {ef}/{es}"

                if not flagged and bb_low_cols and bb_up_cols:
                    bbl, bbu = row[bb_low_cols[0]], row[bb_up_cols[0]]
                    if row["low"] <= bbl and row["close"] > row["open"] and strategy.direction in ("both", "long"):
                        flagged, desc = True, "واکنش صعودی به باند پایین بولینگر"
                    elif row["high"] >= bbu and row["close"] < row["open"] and strategy.direction in ("both", "short"):
                        flagged, desc = True, "واکنش نزولی به باند بالای بولینگر"

                if not flagged and has_macd:
                    if prev["MACD"] <= prev["MACD_SIGNAL"] and row["MACD"] > row["MACD_SIGNAL"] and strategy.direction in ("both", "long"):
                        flagged, desc = True, "تقاطع صعودی MACD"
                    elif prev["MACD"] >= prev["MACD_SIGNAL"] and row["MACD"] < row["MACD_SIGNAL"] and strategy.direction in ("both", "short"):
                        flagged, desc = True, "تقاطع نزولی MACD"

                if not flagged and st_cols and "ST_DIR" in ind_df.columns:
                    if prev["ST_DIR"] != row["ST_DIR"]:
                        flagged, desc = True, f"تغییر روند Supertrend ({'صعودی' if row['ST_DIR'] > 0 else 'نزولی'})"

                if not flagged:
                    sw_h = float(ind_df["high"].iloc[idx - 20:idx].max())
                    sw_l = float(ind_df["low"].iloc[idx - 20:idx].min())
                    if row["close"] > sw_h and prev["close"] <= sw_h and strategy.direction in ("both", "long"):
                        flagged, desc = True, "شکست سقف ۲۰ کندلی (BOS)"
                    elif row["close"] < sw_l and prev["close"] >= sw_l and strategy.direction in ("both", "short"):
                        flagged, desc = True, "شکست کف ۲۰ کندلی (BOS)"
                    elif row["low"] < sw_l and row["close"] > sw_l and strategy.direction in ("both", "long"):
                        flagged, desc = True, "جمع‌آوری نقدینگی کف ۲۰ کندلی (Sweep)"
                    elif row["high"] > sw_h and row["close"] < sw_h and strategy.direction in ("both", "short"):
                        flagged, desc = True, "جمع‌آوری نقدینگی سقف ۲۰ کندلی (Sweep)"

                if flagged:
                    setups.append({
                        "idx": idx,
                        "ts": int(row["ts"]),
                        "time": str(row["time"])[:19],
                        "price": float(row["close"]),
                        "tf": base_tf,
                        "type": "TECHNICAL_SETUP",
                        "desc": desc
                    })

        filtered: List[Dict[str, Any]] = []
        last_idx = -999
        for s in setups:
            if s["idx"] - last_idx >= 6:
                filtered.append(s)
                last_idx = s["idx"]

        if len(filtered) > max_setups:
            step = len(filtered) / max_setups
            filtered = [filtered[int(i * step)] for i in range(max_setups)]
        return filtered

    def simulate_trade(
        self,
        signal: Signal,
        strategy: Strategy,
        future_df: pd.DataFrame,
        leverage: int = 5,
        tf_minutes: int = 15
    ) -> Dict[str, Any]:
        if future_df is None or len(future_df) == 0:
            return {"status": "no_data", "activated": False, "pnl_pct": 0.0, "reason": "داده آینده موجود نیست"}

        entry_type = (signal.entry_type or "market").lower()
        side = (signal.side or "long").lower()
        entry_p = float(signal.entry)
        initial_sl = float(signal.sl)
        tps = [float(tp) for tp in signal.tps] if signal.tps else [entry_p * (1.02 if side == "long" else 0.98)]
        tp1 = tps[0]
        tp2 = tps[1] if len(tps) > 1 else None
        tp3 = tps[2] if len(tps) > 2 else None

        active = False
        activated_at = None
        activated_idx = -1
        fill_price = entry_p

        if entry_type == "market":
            active = True
            activated_idx = 0
            fill_price = float(future_df["open"].iloc[0])
            activated_at = str(future_df["time"].iloc[0])[:19]
        else:
            max_expiry_bars = max(12, int(strategy.order_expiry_minutes / max(1, tf_minutes)))
            for i in range(min(len(future_df), max_expiry_bars)):
                bar = future_df.iloc[i]
                b_high = float(bar["high"])
                b_low = float(bar["low"])
                if side == "long":
                    if b_high >= tp1 and b_low > entry_p:
                        return {
                            "status": "cancelled",
                            "activated": False,
                            "pnl_pct": 0.0,
                            "reason": "ابطال سفارش: لمس تارگت پیش از فعال شدن نقطه ورود",
                            "invalidation_time": str(bar["time"])[:19],
                            "invalidation_price": b_high
                        }
                    if b_low <= entry_p:
                        active = True
                        fill_price = entry_p
                        activated_idx = i
                        activated_at = str(bar["time"])[:19]
                        break
                else:
                    if b_low <= tp1 and b_high < entry_p:
                        return {
                            "status": "cancelled",
                            "activated": False,
                            "pnl_pct": 0.0,
                            "reason": "ابطال سفارش: لمس تارگت پیش از فعال شدن نقطه ورود",
                            "invalidation_time": str(bar["time"])[:19],
                            "invalidation_price": b_low
                        }
                    if b_high >= entry_p:
                        active = True
                        fill_price = entry_p
                        activated_idx = i
                        activated_at = str(bar["time"])[:19]
                        break

            if not active:
                return {
                    "status": "expired",
                    "activated": False,
                    "pnl_pct": 0.0,
                    "reason": "منقضی شدن زمان سفارش لیمیت"
                }

        current_sl = initial_sl
        risk_dist = abs(fill_price - initial_sl)
        if risk_dist <= 0:
            risk_dist = fill_price * 0.01

        one_r_level = (fill_price + risk_dist) if side == "long" else (fill_price - risk_dist)
        r1 = abs(tp1 - fill_price) / risk_dist

        one_r_hit = False
        tp1_hit = False
        exit_price = None
        exit_time = None
        exit_reason = None
        net_r = 0.0
        bars_held = 0

        for j in range(activated_idx, len(future_df)):
            bar = future_df.iloc[j]
            b_high = float(bar["high"])
            b_low = float(bar["low"])
            bars_held += 1
            same_bar_limit = (j == activated_idx and entry_type == "limit")

            # Check SL
            hit_sl = False
            if side == "long" and b_low <= current_sl:
                hit_sl = True
            elif side == "short" and b_high >= current_sl:
                hit_sl = True

            if hit_sl:
                if same_bar_limit:
                    continue
                exit_price = current_sl
                exit_time = str(bar["time"])[:19]
                if one_r_hit:
                    # Breakeven after 1R: 65% secured at +1R, 35% closed at entry (0R)
                    net_r = 0.65 * 1.0
                    exit_reason = "سر به سر: ۶۵٪ در ریوارد ۱ برداشت شد و بقیه در ورود بسته شد"
                else:
                    net_r = -1.0
                    exit_reason = "حد ضرر اولیه (SL)"
                break

            # Check 1R
            if not one_r_hit:
                if (side == "long" and b_high >= one_r_level) or (side == "short" and b_low <= one_r_level):
                    one_r_hit = True
                    current_sl = fill_price  # Move SL to Entry (Breakeven)

            # Check TP1
            hit_tp1 = False
            if side == "long" and b_high >= tp1:
                hit_tp1 = True
            elif side == "short" and b_low <= tp1:
                hit_tp1 = True

            if hit_tp1:
                tp1_hit = True
                exit_price = tp1
                exit_time = str(bar["time"])[:19]
                if one_r_hit:
                    net_r = 0.65 * 1.0 + 0.35 * r1
                    exit_reason = "لمس ریوارد ۱ (۶۵٪) و تارگت TP1 (۳۵٪)"
                else:
                    net_r = r1
                    exit_reason = "حد سود اول (TP1)"
                break

        if exit_reason is None:
            exit_price = float(future_df["close"].iloc[-1])
            exit_time = str(future_df["time"].iloc[-1])[:19]
            if one_r_hit:
                net_r = 0.65 * 1.0
                exit_reason = "باز ماندن معامله پس از برداشت ۶۵٪ در ریوارد ۱ (سر به سر)"
            else:
                net_r = 0.0
                exit_reason = "باز ماندن معامله تا انتهای دیتای بک‌تست (سر به سر)"

        risk_pct = (risk_dist / fill_price) * 100 * leverage
        pnl_pct = round(risk_pct * net_r, 2)
        is_be = (exit_reason and "سر به سر" in exit_reason) or abs(net_r) <= 0.05
        is_win = net_r > 0.05
        is_loss = net_r < -0.05

        return {
            "status": "closed",
            "activated": True,
            "activated_at": activated_at,
            "fill_price": round(fill_price, 6),
            "exit_price": round(exit_price, 6) if exit_price else None,
            "exit_time": exit_time,
            "exit_reason": exit_reason,
            "pnl_pct": pnl_pct,
            "r_multiple": round(net_r, 2),
            "is_win": is_win,
            "is_loss": is_loss,
            "is_be": is_be,
            "tp1_hit": tp1_hit,
            "one_r_hit": one_r_hit,
            "tp2_hit": False,
            "tp3_hit": False,
            "bars_held": bars_held,
        }

    def run(
        self,
        strategy: Strategy,
        symbol: str,
        days: int = 7,
        max_setups: int = 8,
        progress_cb: Optional[Callable[[str], None]] = None
    ) -> Dict[str, Any]:
        run_key = f"{strategy.id}:{symbol}"
        with self.lock:
            self.active_runs.add(run_key)

        try:
            if progress_cb:
                progress_cb(
                    f"📥 در حال دریافت دیتای تاریخی <b>{symbol}/USDT</b> برای <b>{days} روز اخیر</b> "
                    f"در تایم‌فریم‌های <code>{', '.join(strategy.timeframes)}</code>..."
                )

            dfs_by_tf: Dict[str, pd.DataFrame] = {}
            for tf in strategy.timeframes:
                dfs_by_tf[tf] = self.md.fetch_history(symbol, tf, days=days)

            if progress_cb:
                progress_cb(f"🔎 در حال اسکن کندل‌ها و استخراج موقعیت‌های کاندید برای استراتژی <b>[{strategy.id}] {esc(strategy.name)}</b>...")

            setups = self.find_setups(strategy, dfs_by_tf, max_setups=max_setups)
            total_setups = len(setups)

            if progress_cb:
                progress_cb(
                    f"🎯 تعداد <b>{total_setups} موقعیت تاریخی</b> کشف شد.\n"
                    f"🤖 در حال تحویل موقعیت‌ها به هوش مصنوعی CROS v2 به‌صورت ایزوله..."
                )

            trades: List[Dict[str, Any]] = []
            rejected_samples: List[Dict[str, Any]] = []
            leverage = int(SETTINGS.get("leverage") or 5)

            base_tf = setups[0]["tf"] if setups else (strategy.timeframes[0] if strategy.timeframes else "15m")
            base_df = dfs_by_tf[base_tf]
            tf_mins = TF_MINUTES.get(base_tf, 15)

            for idx_num, setup in enumerate(setups, 1):
                if progress_cb:
                    progress_cb(
                        f"🤖 <b>ارزیابی مستقل هوش مصنوعی ({idx_num}/{total_setups})</b>\n"
                        f"💎 نماد: <code>{symbol}/USDT</code> | 🕒 زمان: <code>{setup['time']}</code>\n"
                        f"📌 ستاپ: <i>{esc(setup['desc'])}</i>"
                    )

                cutoff_ts = setup["ts"]
                base_tf_ms = tf_mins * 60 * 1000
                cutoff_close_ts = cutoff_ts + base_tf_ms

                sliced_dfs: Dict[str, pd.DataFrame] = {}
                for tf, df_full in dfs_by_tf.items():
                    tf_ms = TF_MINUTES.get(tf, 15) * 60 * 1000
                    sub = df_full[df_full["ts"] + tf_ms <= cutoff_close_ts].copy()
                    if not sub.empty:
                        sliced_dfs[tf] = sub

                snapshot_text, snap_price, snap_atr = build_snapshot_from_dfs(
                    sliced_dfs,
                    symbol,
                    strategy,
                    setup["price"],
                    time_label=f"{setup['time']} (BACKTEST SNAPSHOT)",
                    all_closed=True
                )

                sig, reason = self.se.evaluate(
                    strategy=strategy,
                    base=symbol,
                    snapshot=snapshot_text,
                    price=snap_price,
                    atr=snap_atr
                )

                if sig:
                    future_df = base_df[base_df["ts"] > cutoff_ts].copy().reset_index(drop=True)
                    sim = self.simulate_trade(sig, strategy, future_df, leverage=leverage, tf_minutes=tf_mins)
                    trades.append({"setup": setup, "signal": asdict(sig), "sim": sim})
                else:
                    rejected_samples.append({"setup": setup, "reason": reason})

            closed_sims = [t["sim"] for t in trades if t["sim"]["status"] == "closed"]
            cancelled_sims = [t["sim"] for t in trades if t["sim"]["status"] == "cancelled"]
            expired_sims = [t["sim"] for t in trades if t["sim"]["status"] == "expired"]

            wins = [s["pnl_pct"] for s in closed_sims if s["pnl_pct"] > 0]
            losses = [s["pnl_pct"] for s in closed_sims if s["pnl_pct"] < 0]
            total_return = round(sum(s["pnl_pct"] for s in closed_sims), 2)
            winrate = round((len(wins) / len(closed_sims) * 100), 1) if closed_sims else 0.0
            gross_win = sum(wins)
            gross_loss = abs(sum(losses))
            pf = round(gross_win / gross_loss, 2) if gross_loss > 0 else (999.0 if gross_win > 0 else 0.0)

            bt_id = f"BT-{short_id()[:6].upper()}"
            result = {
                "id": bt_id,
                "strategy": {"id": strategy.id, "name": strategy.name, "timeframes": strategy.timeframes},
                "symbol": symbol,
                "days": days,
                "leverage": leverage,
                "created_at": now_str(),
                "stats": {
                    "setups_found": total_setups,
                    "ai_signals": len(trades),
                    "ai_rejected": len(rejected_samples),
                    "trades_activated": len(closed_sims),
                    "orders_cancelled": len(cancelled_sims),
                    "orders_expired": len(expired_sims),
                    "wins": len(wins),
                    "losses": len(losses),
                    "winrate": winrate,
                    "total_return": total_return,
                    "profit_factor": pf,
                    "avg_win": round(gross_win / len(wins), 2) if wins else 0.0,
                    "avg_loss": round(sum(losses) / len(losses), 2) if losses else 0.0,
                },
                "trades": trades,
                "rejected_samples": rejected_samples
            }

            def _save_bt(db: Dict[str, Any]):
                db[bt_id] = result
                keys = list(db.keys())
                if len(keys) > 30:
                    for k in keys[:-30]:
                        db.pop(k, None)

            BACKTESTS_DB.update(_save_bt)
            return result
        finally:
            with self.lock:
                self.active_runs.discard(run_key)

    @staticmethod
    def format_report(res: Dict[str, Any]) -> str:
        s = res["stats"]
        strat = res["strategy"]
        lines = [
            f"📊 <b>گزارش بک‌تست هوشمند استراتژی [{esc(strat['id'])}]</b>  <code>({res['id']})</code>",
            f"━━━━━━━━━━━━━━━━━━━━",
            f"🏷 استراتژی: <b>{esc(strat['name'])}</b>",
            f"💎 نماد: <b>{esc(res['symbol'])}/USDT</b> | بازه: <b>{res['days']} روز اخیر</b> (اهرم {res.get('leverage', 5)}x)",
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(strat['timeframes'])}</code>",
            f"🕒 زمان اجرای تست: <code>{res['created_at']}</code>",
            f"",
            f"📈 <b>خلاصه عملکرد مستقل ربات:</b>",
            f"━━━━━━━━━━━━━━━━━━━━",
            f"🎯 موقعیت‌های پیداشده در چارت: <code>{s['setups_found']} موقعیت</code>",
            f"🤖 تایید شده توسط AI ربات: <code>{s['ai_signals']} سیگنال</code> (رد شده: <code>{s['ai_rejected']}</code>)",
            f"⚡️ معاملات فعال‌شده: <code>{s['trades_activated']} معامله</code>",
            f"🚫 سفارش‌های باطل‌شده: <code>{s['orders_cancelled']}</code> | ⏳ منقضی‌شده: <code>{s['orders_expired']}</code>",
            f"🏆 وین‌ریت (Win Rate): <b>{s['winrate']:.1f}%</b> (برد: <code>{s['wins']}</code> | باخت: <code>{s['losses']}</code>)",
            f"💰 برآیند کل (Net Return): <b>{'+' if s['total_return'] > 0 else ''}{s['total_return']:.2f}%</b>",
            f"⚖️ ضریب سود (Profit Factor): <b>{s['profit_factor'] if s['profit_factor'] < 900 else '∞'}</b>",
            f"📊 میانگین برد: <code>+{s['avg_win']:.2f}%</code> | میانگین باخت: <code>{s['avg_loss']:.2f}%</code>",
            f"",
            f"📝 <b>ریز تصمیمات و معاملات شبیه‌سازی‌شده:</b>",
            f"━━━━━━━━━━━━━━━━━━━━"
        ]

        if not res["trades"]:
            lines.append("<i>ربات در هیچ‌یک از موقعیت‌های بررسی‌شده سیگنال ورود صادر نکرد.</i>")
        else:
            for idx, t in enumerate(res["trades"][:12], 1):
                sig = t["signal"]
                sim = t["sim"]
                status = sim.get("status", "no_sim")
                side_str = "🟢 LONG" if sig["side"] == "long" else "🔴 SHORT"
                if status == "cancelled":
                    lines.append(
                        f"<b>{idx}. 🚫 باطل شد</b> | {side_str} ({sig['entry_type'].upper()} @ <code>{fmt_price(sig['entry'])}</code>)\n"
                        f"   🕒 زمان: <code>{t['setup']['time']}</code> | <i>{esc(sim.get('reason'))}</i>"
                    )
                elif status == "closed":
                    res_em = "✅ سود" if sim["is_win"] else ("❌ ضرر" if sim["is_loss"] else "⚪️ سر‌به‌سر")
                    pnl_str = f"{'+' if sim['pnl_pct'] > 0 else ''}{sim['pnl_pct']}%"
                    lines.append(
                        f"<b>{idx}. {res_em} ({pnl_str})</b> | {side_str} | RR: <code>{sig['rr']}</code>\n"
                        f"   🔹 ورود: <code>{fmt_price(sim['fill_price'])}</code> ➜ خروج: <code>{fmt_price(sim['exit_price'])}</code>\n"
                        f"   🕒 فعال‌سازی: <code>{sim['activated_at']}</code> ➜ خروج: <code>{sim['exit_time']}</code>\n"
                        f"   🎯 علت خروج: <i>{esc(sim['exit_reason'])}</i> | تحلیل AI: <i>{esc(sig['reason'][:90])}</i>"
                    )
                else:
                    lines.append(
                        f"<b>{idx}. ⏳ منقضی شد</b> | {side_str} (@ <code>{fmt_price(sig['entry'])}</code>)\n"
                        f"   🕒 زمان: <code>{t['setup']['time']}</code> | <i>{esc(sim.get('reason', status))}</i>"
                    )

        if res.get("rejected_samples"):
            lines.append("\n🔍 <b>نمونه موقعیت‌های فیلترشده توسط AI:</b>")
            for r in res["rejected_samples"][:5]:
                lines.append(
                    f"• <code>{r['setup']['time']}</code> ({esc(r['setup'].get('desc', 'ستاپ'))}): "
                    f"<i>{esc(r['reason'][:120])}</i>"
                )
        return "\n".join(lines)


class Scanner:
    def __init__(
        self,
        md: MarketData,
        se: SignalEngine,
        on_signal: Callable[[Signal, Strategy], None]
    ):
        self.md = md
        self.se = se
        self.on_signal = on_signal
        self.pool = ThreadPoolExecutor(max_workers=max(1, Config.AI_WORKERS), thread_name_prefix="scan")
        self.last_run: Dict[str, float] = {}
        self.running: set = set()
        self.status: Dict[str, Dict[str, Any]] = {}
        self.recent_emitted: Dict[Tuple[str, str, str], float] = {}
        self.lock = threading.Lock()
        self.stop_evt = threading.Event()

    def symbols_for(self, s: Strategy) -> List[str]:
        return self.md.active_symbol_universe(s.symbols)

    @staticmethod
    def symbol_allowed_now(base: str) -> bool:
        hours = (SETTINGS.get("symbol_hours") or {}).get(base)
        if not hours or len(hours) < 2:
            return True
        start, end = int(hours[0]), int(hours[1])
        h = now().hour
        return start <= h < end if start < end else (h >= start or h < end)

    def _is_signal_on_cooldown(self, sid: str, base: str, side: str) -> bool:
        cd_mins = int(SETTINGS.get("signal_cooldown_minutes") or 30)
        with self.lock:
            last_em = self.recent_emitted.get((sid, base, side), 0.0)
            return (time.time() - last_em) < (cd_mins * 60)

    def _mark_signal_emitted(self, sid: str, base: str, side: str) -> None:
        with self.lock:
            self.recent_emitted[(sid, base, side)] = time.time()

    def loop(self) -> None:
        log.info("[Scanner] started")
        while not self.stop_evt.is_set():
            try:
                for s in StrategyRepo.all():
                    if not s.active:
                        continue
                    with self.lock:
                        is_run = s.id in self.running
                        last_t = self.last_run.get(s.id, 0.0)
                    if not is_run and (time.time() - last_t >= s.cycle_minutes * 60):
                        self.trigger(s)
            except Exception as exc:
                log.error(f"[Scanner] loop error: {exc}")
            self.stop_evt.wait(5)

    def trigger(self, s: Strategy) -> bool:
        with self.lock:
            if s.id in self.running:
                return False
            self.last_run[s.id] = time.time()
            self.running.add(s.id)
        threading.Thread(target=self.run_strategy, args=(s,), daemon=True, name=f"strat-{s.id}").start()
        return True

    def run_strategy(self, s: Strategy) -> None:
        t0 = time.time()
        results: Dict[str, str] = {}
        try:
            symbols = self.symbols_for(s)
            log.info(f"[Scanner] [{s.id}] {s.name}: scanning {len(symbols)} symbols")
            futures = {b: self.pool.submit(self.scan_symbol, s, b) for b in symbols}
            for b, fut in futures.items():
                try:
                    results[b] = fut.result(timeout=Config.AI_TIMEOUT * (Config.AI_RETRIES + 1) + 90)
                except Exception as exc:
                    results[b] = f"error: {str(exc)[:100]}"
        finally:
            with self.lock:
                self.running.discard(s.id)
                self.status[s.id] = {
                    "time": now_str(),
                    "duration": round(time.time() - t0, 1),
                    "results": results,
                    "signals": sum(1 for r in results.values() if r.startswith("SIGNAL"))
                }
            log.info(f"[Scanner] [{s.id}] finished in {time.time() - t0:.1f}s: {self.status[s.id]['signals']} signal(s)")

    def scan_symbol(self, s: Strategy, base: str) -> str:
        if not self.symbol_allowed_now(base):
            return "off-hours"
        if self._is_signal_on_cooldown(s.id, base, "long") and self._is_signal_on_cooldown(s.id, base, "short"):
            return "signal cooldown active"
        try:
            snapshot, price, atr = build_snapshot(self.md, base, s)
        except Exception as exc:
            return f"data error: {str(exc)[:80]}"
        sig, why = self.se.evaluate(s, base, snapshot, price, atr)
        log.info(f"[Scanner] [{s.id}] {base}: {why if not sig else f'SIGNAL {sig.side.upper()} @ {fmt_price(sig.entry)}'}")
        if not sig:
            return why
        if self._is_signal_on_cooldown(s.id, base, sig.side):
            return "signal cooldown active"
        self._mark_signal_emitted(s.id, base, sig.side)
        append_signal_log(asdict(sig))
        self.on_signal(sig, s)
        return f"SIGNAL {sig.side.upper()}"


def kb(rows: List[List[Tuple[str, str]]]) -> Dict[str, Any]:
    return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in rows if row]}


class TelegramAPI:
    def __init__(self, token: str):
        self.base = f"https://api.telegram.org/bot{token}"
        self._local = threading.local()

    @property
    def last_error(self) -> str:
        return getattr(self._local, "last_error", "")

    @last_error.setter
    def last_error(self, val: str) -> None:
        self._local.last_error = val

    def _session(self) -> requests.Session:
        s = getattr(self._local, "session", None)
        if s is None:
            s = requests.Session()
            self._local.session = s
        return s

    def call(self, method: str, data: Optional[Dict[str, Any]] = None, files=None, timeout: int = 30):
        sess = self._session()
        self.last_error = ""
        try:
            if files:
                r = sess.post(f"{self.base}/{method}", data=data, files=files, timeout=timeout)
            else:
                r = sess.post(f"{self.base}/{method}", json=data or {}, timeout=timeout)
            j = r.json()
            if j.get("ok"):
                return j.get("result")
            cid_str = f" to {data.get('chat_id')}" if isinstance(data, dict) and data.get("chat_id") else ""
            self.last_error = str(j.get("description", ""))
            if "not modified" not in self.last_error:
                log.warning(f"[Telegram] {method}{cid_str}: {self.last_error}")
        except Exception as exc:
            self.last_error = str(exc)
            if method != "getUpdates":
                log.warning(f"[Telegram] {method} error: {exc}")
        return None

    def send(self, chat: Any, text: str, markup: Optional[Dict[str, Any]] = None) -> Optional[int]:
        chunks = [text[i:i + 3900] for i in range(0, len(text), 3900)] or [""]
        mid = None
        for idx, chunk in enumerate(chunks):
            payload: Dict[str, Any] = {
                "chat_id": str(chat),
                "text": chunk,
                "parse_mode": "HTML",
                "disable_web_page_preview": True
            }
            if markup and idx == len(chunks) - 1:
                payload["reply_markup"] = markup
            res = self.call("sendMessage", payload)
            if res is None and "parse" in self.last_error.lower():
                payload.pop("parse_mode", None)
                payload["text"] = re.sub(r"<[^>]+>", "", chunk)
                res = self.call("sendMessage", payload)
            mid = res.get("message_id") if isinstance(res, dict) else mid
        return mid

    def edit(self, chat: Any, mid: int, text: str, markup: Optional[Dict[str, Any]] = None) -> bool:
        if len(text) > 3950:
            return False
        payload: Dict[str, Any] = {
            "chat_id": str(chat),
            "message_id": mid,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True
        }
        if markup:
            payload["reply_markup"] = markup
        res = self.call("editMessageText", payload)
        if res is not None or "not modified" in self.last_error:
            return True
        if "parse" in self.last_error.lower():
            payload.pop("parse_mode", None)
            payload["text"] = re.sub(r"<[^>]+>", "", text)
            return self.call("editMessageText", payload) is not None
        return False

    def answer(self, cb_id: str, text: str = "", alert: bool = False) -> None:
        self.call("answerCallbackQuery", {"callback_query_id": cb_id, "text": text[:190], "show_alert": alert})

    def document(self, chat: Any, content: bytes, filename: str, caption: str = "") -> None:
        self.call(
            "sendDocument",
            {"chat_id": str(chat), "caption": caption[:1000]},
            files={"document": (filename, content)},
            timeout=60
        )

    def updates(self, offset: int) -> List[Dict[str, Any]]:
        res = self.call(
            "getUpdates",
            {"offset": offset, "timeout": 25, "allowed_updates": ["message", "callback_query"]},
            timeout=35
        )
        return res if isinstance(res, list) else []


DIR_FA = {"both": "دوطرفه (لانگ و شورت)", "long": "فقط لانگ", "short": "فقط شورت"}


class DemoManager:
    def __init__(self, store: JsonStore):
        self.store = store
        self.lock = threading.RLock()

    def get_account(self, chat_id: Any) -> Optional[Dict[str, Any]]:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            acc = data.get(cid)
            if not acc or not isinstance(acc, dict):
                return None
            if "positions" not in acc:
                acc["positions"] = []
            if "history" not in acc:
                acc["history"] = acc.get("trades") or acc.get("trades_history") or []
            if "auto_trade" not in acc:
                acc["auto_trade"] = True
            if "processed_signal_ids" not in acc:
                acc["processed_signal_ids"] = acc.get("processed_signal_keys") or []
            if "risk_type" not in acc:
                acc["risk_type"] = "fixed"
            if "risk_value" not in acc:
                acc["risk_value"] = 10.0
            if "initial_balance" not in acc:
                acc["initial_balance"] = 1000.0
            if "current_balance" not in acc:
                acc["current_balance"] = acc["initial_balance"]
            return acc

    def has_account(self, chat_id: Any) -> bool:
        return self.get_account(chat_id) is not None

    def create_or_reset(
        self,
        chat_id: Any,
        balance: float = 1000.0,
        risk_type: str = "fixed",
        risk_value: float = 10.0,
        name: str = "",
    ) -> Dict[str, Any]:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            init_bal = max(10.0, float(balance))
            acc = {
                "chat_id": cid,
                "name": name,
                "initial_balance": init_bal,
                "current_balance": init_bal,
                "risk_type": risk_type if risk_type in ("fixed", "percent") else "fixed",
                "risk_value": max(0.1, float(risk_value)),
                "auto_trade": True,
                "selected_symbols": [],
                "positions": [],
                "history": [],
                "processed_signal_ids": [],
                "created_at": now_str(),
                "last_updated_at": now_str(),
            }
            data[cid] = acc
            self.store.save(data)
            log.info(f"[Demo] Account created/reset for {cid} with ${init_bal:,.2f}")
            return acc

    def toggle_auto(self, chat_id: Any) -> bool:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            acc = data.get(cid)
            if not acc:
                return False
            cur = acc.get("auto_trade", True)
            acc["auto_trade"] = not cur
            acc["last_updated_at"] = now_str()
            self.store.save(data)
            return acc["auto_trade"]

    def set_risk(self, chat_id: Any, risk_type: str, risk_value: float) -> bool:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            acc = data.get(cid)
            if not acc:
                return False
            acc["risk_type"] = risk_type if risk_type in ("fixed", "percent") else "fixed"
            acc["risk_value"] = max(0.1, float(risk_value))
            acc["last_updated_at"] = now_str()
            self.store.save(data)
            return True

    def on_signal(self, sig: Signal, strat: Strategy) -> None:
        with self.lock:
            data = self.store.load()
            if not data:
                return
            changed = False
            for cid, raw_acc in list(data.items()):
                if not isinstance(raw_acc, dict):
                    continue
                acc = self.get_account(cid)
                if not acc or not acc.get("auto_trade", True):
                    continue
                selected = acc.get("selected_symbols") or []
                if selected and sig.symbol not in selected:
                    continue

                processed = set(acc.get("processed_signal_ids", []))
                sig_key = f"{sig.id}_{sig.symbol}_{sig.side}"
                if sig.id in processed or sig_key in processed:
                    continue

                processed.add(sig.id)
                processed.add(sig_key)
                acc["processed_signal_ids"] = list(processed)[-200:]

                bal = float(acc.get("current_balance", acc.get("initial_balance", 1000.0)))
                if bal <= 0.0:
                    continue

                rtype = acc.get("risk_type", "fixed")
                rval = float(acc.get("risk_value", 10.0))
                if rtype == "percent":
                    risk_amt = max(1.0, bal * (rval / 100.0))
                else:
                    risk_amt = max(1.0, min(rval, bal * 0.25))

                status = "OPEN" if sig.entry_type == "market" else "PENDING"
                action_lbl = f"{'BUY' if sig.side == 'long' else 'SELL'}_{sig.entry_type.upper()}"

                risk_dist = abs(sig.entry - sig.sl)
                if risk_dist <= 0:
                    risk_dist = sig.entry * 0.01

                if sig.side == "long":
                    one_r_level = sig.entry + risk_dist
                    tp1 = sig.tps[0] if sig.tps else (sig.entry + 2.0 * risk_dist)
                else:
                    one_r_level = sig.entry - risk_dist
                    tp1 = sig.tps[0] if sig.tps else (sig.entry - 2.0 * risk_dist)

                pos = {
                    "id": short_id(),
                    "signal_id": sig.id,
                    "strategy_id": strat.id,
                    "symbol": sig.symbol,
                    "side": sig.side,
                    "action": action_lbl,
                    "status": status,
                    "entry_type": sig.entry_type,
                    "entry_price": sig.entry,
                    "initial_sl": sig.sl,
                    "current_sl": sig.sl,
                    "one_r_level": one_r_level,
                    "tp1": tp1,
                    "tp2": sig.tps[1] if len(sig.tps) > 1 else None,
                    "tp3": sig.tps[2] if len(sig.tps) > 2 else None,
                    "rr": sig.rr,
                    "confidence": sig.confidence,
                    "risk_amount": round(risk_amt, 2),
                    "one_r_hit": False,
                    "one_r_pnl": 0.0,
                    "created_at": now_str(),
                    "opened_at": now_str() if status == "OPEN" else None,
                    "closed_at": None,
                    "exit_price": None,
                    "pnl": 0.0,
                    "r_multiple": 0.0,
                    "close_reason": None,
                }
                acc.setdefault("positions", []).append(pos)
                acc["last_updated_at"] = now_str()
                data[cid] = acc
                changed = True
                log.info(f"[Demo] Silently registered {pos['action']} for {pos['symbol']} in account {cid}")

            if changed:
                self.store.save(data)

    def close_position(self, chat_id: Any, pos_id: str, current_price: float) -> Optional[Dict[str, Any]]:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            acc = data.get(cid)
            if not acc:
                return None
            positions = acc.get("positions", [])
            target = None
            remain = []
            for p in positions:
                if p.get("id") == pos_id:
                    target = p
                else:
                    remain.append(p)
            if not target:
                return None

            acc["positions"] = remain
            status = target.get("status", "PENDING")
            if status == "PENDING":
                target["status"] = "CANCELLED"
                target["closed_at"] = now_str()
                target["close_reason"] = "لغو دستی کاربر"
                target["pnl"] = 0.0
                target["r_multiple"] = 0.0
            else:
                target["status"] = "CLOSED"
                target["closed_at"] = now_str()
                target["close_reason"] = "بستن دستی کاربر"
                target["exit_price"] = current_price
                side = target.get("side", "long").lower()
                entry = float(target.get("entry_price") or current_price)
                sl = float(target.get("initial_sl", target.get("sl", entry * 0.98 if side == "long" else entry * 1.02)))
                risk_amt = float(target.get("risk_amount") or 10.0)
                risk_dist = abs(entry - sl) or 1.0
                if side == "long":
                    r_val = (current_price - entry) / risk_dist
                else:
                    r_val = (entry - current_price) / risk_dist
                
                if target.get("one_r_hit"):
                    # 65% was closed at +1R, remaining 35% closed at current price
                    pnl = target.get("one_r_pnl", 0.65 * risk_amt) + (0.35 * risk_amt * r_val)
                    net_r = 0.65 * 1.0 + 0.35 * r_val
                else:
                    pnl = risk_amt * r_val
                    net_r = r_val

                target["pnl"] = round(pnl, 2)
                target["r_multiple"] = round(net_r, 2)
                acc["current_balance"] = round(acc.get("current_balance", 1000.0) + pnl, 2)

            acc.setdefault("history", []).append(target)
            acc["last_updated_at"] = now_str()
            data[cid] = acc
            self.store.save(data)
            return target

    def close_all(self, chat_id: Any, md: MarketData) -> int:
        with self.lock:
            data = self.store.load()
            cid = str(chat_id)
            acc = data.get(cid)
            if not acc:
                return 0
            positions = list(acc.get("positions", []))
            count = 0
            for pos in positions:
                pid = pos.get("id")
                sym = pos.get("symbol", "BTC")
                try:
                    cur_p = md.price(sym)
                except Exception:
                    cur_p = float(pos.get("entry_price") or 0.0)
                self.close_position(cid, pid, cur_p)
                count += 1
            return count

    def monitor_tick(self, md: MarketData) -> None:
        with self.lock:
            data = self.store.load()
            if not data:
                return
            changed = False
            price_cache: Dict[str, float] = {}

            for cid, raw_acc in list(data.items()):
                if not isinstance(raw_acc, dict):
                    continue
                positions = raw_acc.get("positions", [])
                if not positions:
                    continue

                remaining_positions: List[Dict[str, Any]] = []
                for pos in positions:
                    sym = pos.get("symbol", "")
                    if not sym:
                        continue
                    if sym not in price_cache:
                        try:
                            price_cache[sym] = md.price(sym)
                        except Exception as err:
                            log.debug(f"[Demo] Price error for {sym}: {err}")
                            price_cache[sym] = -1.0

                    price = price_cache.get(sym, -1.0)
                    if price <= 0:
                        remaining_positions.append(pos)
                        continue

                    side = pos.get("side", "long").lower()
                    entry = float(pos.get("entry_price") or price)
                    initial_sl = float(pos.get("initial_sl", pos.get("sl", entry * 0.98 if side == "long" else entry * 1.02)))
                    current_sl = float(pos.get("current_sl", initial_sl))
                    risk_dist = abs(entry - initial_sl) or (entry * 0.01)
                    one_r_level = float(pos.get("one_r_level", entry + risk_dist if side == "long" else entry - risk_dist))
                    tp1 = float(pos.get("tp1") or (entry + 2.0 * risk_dist if side == "long" else entry - 2.0 * risk_dist))
                    risk_amt = float(pos.get("risk_amount") or 10.0)
                    r1 = abs(tp1 - entry) / risk_dist

                    status = pos.get("status", "PENDING")

                    # 1. PENDING ORDER MONITORING
                    if status == "PENDING":
                        # Invalidation check: did price touch TP1 before Entry?
                        invalidated = False
                        if side == "long" and price >= tp1:
                            invalidated = True
                        elif side == "short" and price <= tp1:
                            invalidated = True

                        if invalidated:
                            pos["status"] = "INVALIDATED"
                            pos["closed_at"] = now_str()
                            pos["close_reason"] = "ابطال ستاپ (لمس TP قبل از رسیدن به نقطه ورود)"
                            pos["pnl"] = 0.0
                            pos["r_multiple"] = 0.0
                            raw_acc.setdefault("history", []).append(pos)
                            changed = True
                            log.info(f"[Demo] Order invalidated for {sym} in {cid} (TP reached before Entry)")
                            continue

                        # Entry fill check
                        filled = False
                        if side == "long" and price <= entry:
                            filled = True
                        elif side == "short" and price >= entry:
                            filled = True

                        if filled:
                            pos["status"] = "OPEN"
                            pos["opened_at"] = now_str()
                            changed = True
                            remaining_positions.append(pos)
                            log.info(f"[Demo] Order filled for {sym} in {cid} @ {entry}")
                            continue

                        remaining_positions.append(pos)
                        continue

                    # 2. OPEN POSITION MONITORING (65% @ 1R, 35% @ TP1)
                    if status == "OPEN":
                        one_r_hit = bool(pos.get("one_r_hit", False))

                        # Check Stop Loss hit
                        hit_sl = False
                        if side == "long" and price <= current_sl:
                            hit_sl = True
                        elif side == "short" and price >= current_sl:
                            hit_sl = True

                        if hit_sl:
                            pos["status"] = "CLOSED"
                            pos["closed_at"] = now_str()
                            pos["exit_price"] = current_sl
                            if one_r_hit:
                                # Breakeven exit: 65% was closed with +1R profit, 35% closed at entry (0R)
                                net_r = 0.65 * 1.0
                                pnl = round(0.65 * risk_amt, 2)
                                pos["close_reason"] = "سر به سر: ۶۵٪ در ریوارد ۱ برداشت شد و بقیه در ورود بسته شد"
                                pos["pnl"] = pnl
                                pos["r_multiple"] = round(net_r, 2)
                                raw_acc["current_balance"] = round(raw_acc.get("current_balance", 1000.0) + pnl, 2)
                            else:
                                # Full initial SL loss
                                loss = round(risk_amt, 2)
                                pos["close_reason"] = "حد ضرر اولیه (SL)"
                                pos["pnl"] = -loss
                                pos["r_multiple"] = -1.0
                                raw_acc["current_balance"] = round(max(0.0, raw_acc.get("current_balance", 1000.0) - loss), 2)

                            raw_acc.setdefault("history", []).append(pos)
                            changed = True
                            log.info(f"[Demo] Position closed on SL/BE for {sym} in {cid}: {pos['close_reason']}, PnL={pos['pnl']}")
                            continue

                        # Check 1R Hit: take 65% off, move stop to entry
                        hit_one_r = False
                        if not one_r_hit:
                            if side == "long" and price >= one_r_level:
                                hit_one_r = True
                            elif side == "short" and price <= one_r_level:
                                hit_one_r = True

                        if hit_one_r:
                            pos["one_r_hit"] = True
                            pos["one_r_pnl"] = round(0.65 * risk_amt, 2)
                            pos["current_sl"] = entry  # Move SL to breakeven!
                            changed = True
                            log.info(f"[Demo] 1R hit for {sym} in {cid}: secured 65% (+{pos['one_r_pnl']}$), moved SL to BE ({entry})")

                        # Check TP1 Hit: exit remaining 35%
                        hit_tp1 = False
                        if side == "long" and price >= tp1:
                            hit_tp1 = True
                        elif side == "short" and price <= tp1:
                            hit_tp1 = True

                        if hit_tp1:
                            pos["status"] = "CLOSED"
                            pos["closed_at"] = now_str()
                            pos["exit_price"] = tp1
                            if pos.get("one_r_hit"):
                                net_r = 0.65 * 1.0 + 0.35 * r1
                                total_pnl = round(pos["one_r_pnl"] + 0.35 * risk_amt * r1, 2)
                                pos["close_reason"] = "لمس ریوارد ۱ (۶۵٪) و تارگت TP1 (۳۵٪)"
                            else:
                                net_r = r1
                                total_pnl = round(risk_amt * r1, 2)
                                pos["close_reason"] = "حد سود (TP1)"

                            pos["pnl"] = total_pnl
                            pos["r_multiple"] = round(net_r, 2)
                            raw_acc["current_balance"] = round(raw_acc.get("current_balance", 1000.0) + total_pnl, 2)
                            raw_acc.setdefault("history", []).append(pos)
                            changed = True
                            log.info(f"[Demo] Position TP1 hit for {sym} in {cid}: PnL={total_pnl} ({net_r:.2f}R)")
                            continue

                        remaining_positions.append(pos)
                        continue

                    remaining_positions.append(pos)

                raw_acc["positions"] = remaining_positions
                raw_acc["last_updated_at"] = now_str()
                data[cid] = raw_acc

            if changed:
                self.store.save(data)


class Bot:
    def __init__(self, api: TelegramAPI, app: "App"):
        self.api = api
        self.app = app
        self.state: Dict[str, Dict[str, Any]] = {}
        self.offset = 0
        self.stop_evt = threading.Event()

    @staticmethod
    def is_admin(uid: Any) -> bool:
        return str(uid) in Config.ADMIN_IDS

    @staticmethod
    def subscribers() -> List[str]:
        return list(USERS_DB.load()["subscribers"].keys())

    def to_admins(self, text: str, markup: Optional[Dict[str, Any]] = None) -> None:
        for a in Config.ADMIN_IDS:
            self.api.send(a, text, markup)

    def broadcast(self, text: str) -> None:
        targets = set(str(a).strip() for a in Config.ADMIN_IDS if a)
        targets.update(self.subscribers())
        targets.update(KNOWN_CHATS.all())
        for chat in targets:
            if not chat:
                continue
            try:
                self.api.send(chat, text)
            except Exception as exc:
                log.warning(f"[Bot] Broadcast to {chat} failed: {exc}")
            time.sleep(0.04)

    def notify(self, text: str, public: bool) -> None:
        if public:
            self.broadcast(text)
        else:
            self.to_admins(text)

    def loop(self) -> None:
        log.info("[Bot] polling started")
        while not self.stop_evt.is_set():
            for upd in self.api.updates(self.offset):
                self.offset = upd["update_id"] + 1
                try:
                    for k in ("message", "my_chat_member", "channel_post", "edited_message"):
                        c = upd.get(k, {}).get("chat", {})
                        if c and c.get("id"):
                            KNOWN_CHATS.add(str(c["id"]))

                    if "message" in upd:
                        self.on_message(upd["message"])
                    elif "callback_query" in upd:
                        self.on_callback(upd["callback_query"])
                except Exception as exc:
                    log.error(f"[Bot] update error: {exc}\n{traceback.format_exc()}")
            if self.api.last_error and "Conflict" in self.api.last_error:
                time.sleep(5)

    def reply(self, chat: str, mid: Optional[int], text: str, markup: Optional[Dict[str, Any]] = None) -> None:
        if not (mid and self.api.edit(chat, mid, text, markup)):
            self.api.send(chat, text, markup)

    def on_message(self, msg: Dict[str, Any]) -> None:
        chat = str(msg.get("chat", {}).get("id", ""))
        user = msg.get("from", {}) or {}
        uid = str(user.get("id", chat))
        text = norm_digits(str(msg.get("text") or "")).strip()
        if not chat:
            return
        KNOWN_CHATS.add(chat)
        if not text:
            return
        if not self.is_admin(uid):
            return self.on_user_message(chat, uid, user, text)

        cmd = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
        if cmd:
            self.state.pop(chat, None)
        if cmd in ("/start", "/menu"):
            return self.show_menu(chat, None)
        if cmd in ("/demo",):
            return self.show_demo_hub(chat, None)
        if cmd in ("/positions",):
            return self.show_demo_positions(chat, None)
        if cmd == "/status":
            return self.show_status(chat, None)
        if cmd == "/signals":
            return self.show_recent_signals(chat, None)
        if cmd == "/new":
            return self.prompt_new(chat, None)
        if cmd == "/backtest":
            parts = text.split()
            if len(parts) >= 2:
                sid = parts[1].upper()
                sym = base_of(parts[2]) if len(parts) >= 3 else "SOL"
                days = int(to_float(parts[3]) or 7) if len(parts) >= 4 else 7
                max_s = int(to_float(parts[4]) or 8) if len(parts) >= 5 else 8
                s = StrategyRepo.get(sid)
                if not s:
                    return self.api.send(chat, f"❌ استراتژی <code>{esc(sid)}</code> یافت نشد.")
                return self.launch_backtest(chat, None, s, sym, days, max_s)
            return self.show_backtest_hub(chat, None)
        if cmd == "/scan":
            parts = text.split()
            targets = [StrategyRepo.get(parts[1].upper())] if len(parts) > 1 else [s for s in StrategyRepo.all() if s.active]
            started = [s.id for s in targets if s and self.app.scanner.trigger(s)]
            return self.api.send(chat, f"🔍 اسکن فوری نمادها شروع شد: <code>{', '.join(started) or 'هیچ استراتژی فعالی نیست'}</code>")
        if cmd == "/help":
            return self.api.send(chat, HELP_TEXT)

        st = self.state.get(chat, {})
        action = st.get("action")
        if action == "new_strategy":
            return self.process_new_strategy(chat, text)
        if action == "edit_strategy_text":
            return self.process_edit_strategy(chat, st["sid"], text)
        if action == "diag_custom_symbol":
            sym = base_of(text)
            if not re.fullmatch(r"[A-Z0-9]{2,15}", sym):
                return self.api.send(chat, "❌ نماد نامعتبر است. مثال: <code>SOL</code> یا <code>BTC</code>")
            sid = st["sid"]
            self.state.pop(chat, None)
            s = StrategyRepo.get(sid)
            if not s:
                return self.show_strategies(chat, None)
            return self.run_live_diagnostic(chat, None, s, sym)
        if action == "bt_custom_symbol":
            sym = base_of(text)
            if not re.fullmatch(r"[A-Z0-9]{2,15}", sym):
                return self.api.send(chat, "❌ نماد نامعتبر است. مثال: <code>SOL</code> یا <code>BTC</code>")
            sid = st["sid"]
            self.state.pop(chat, None)
            return self.show_backtest_period(chat, None, sid, sym)
        if action in ("strategy_symbols", "draft_symbols", "global_symbols"):
            syms = [
                base_of(x) for x in re.split(r"[,\s،]+", text)
                if re.fullmatch(r"[A-Z0-9]{2,15}", base_of(x))
            ]
            if action == "global_symbols":
                if not syms:
                    return self.api.send(chat, "❌ لیست نماد نامعتبر است. مثال: <code>BTC,ETH,SOL</code>")
                SETTINGS.set("symbols", syms)
                self.state.pop(chat, None)
                self.api.send(chat, f"✅ نمادهای سراسری بروزرسانی شد: <code>{', '.join(syms)}</code>")
                return self.show_settings(chat, None)
            if action == "draft_symbols":
                draft: Optional[Strategy] = st.get("draft")
                if draft:
                    draft.symbols = [] if text.lower() in ("*", "all", "همه") else syms
                    self.state[chat] = {"draft": draft}
                    return self.show_draft(chat, None)
            s = StrategyRepo.get(st.get("sid", ""))
            if s:
                s.symbols = [] if text.lower() in ("*", "all", "همه") else syms
                StrategyRepo.save(s)
                self.state.pop(chat, None)
                return self.show_strategy(chat, None, s.id)
        if action == "custom_cycle":
            mins = int(to_float(text) or 0)
            if mins < 1:
                return self.api.send(chat, "❌ یک عدد دقیقه معتبر (بزرگتر از ۱) بفرستید.")
            if st.get("draft"):
                st["draft"].cycle_minutes = mins
                self.state[chat] = {"draft": st["draft"]}
                return self.show_draft(chat, None)
            s = StrategyRepo.get(st.get("sid", ""))
            if s:
                s.cycle_minutes = mins
                StrategyRepo.save(s)
            self.state.pop(chat, None)
            return self.show_strategy(chat, None, st.get("sid", ""))
        if action == "edit_setting_num":
            key = st.get("key")
            val = to_float(text)
            if val is None or val <= 0:
                return self.api.send(chat, "❌ مقدار عددی معتبر بزرگتر از صفر وارد کنید.")
            if key in ("leverage", "min_confidence", "signal_cooldown_minutes", "auto_discover_count"):
                SETTINGS.set(key, int(val))
            else:
                SETTINGS.set(key, float(val))
            self.state.pop(chat, None)
            return self.show_settings(chat, None)

        if action == "demo_custom_balance":
            amt = to_float(text)
            if not amt or amt <= 0:
                return self.api.send(chat, "❌ لطفاً یک مبلغ معتبر بزرگتر از صفر وارد کنید (مثال: <code>2500</code>):")
            self.state.pop(chat, None)
            uname = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
            self.app.demo.create_or_reset(chat, balance=amt, risk_type="fixed", risk_value=10.0, name=uname)
            self.api.send(chat, f"✅ حساب دمو شما با موجودی اولیه <b>${amt:,.2f}</b> فعال شد!")
            return self.show_demo_hub(chat, None)

        self.show_menu(chat, None)

    def on_user_message(self, chat: str, uid: str, user: Dict[str, Any], text: str) -> None:
        cmd = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
        if cmd == "/demo" or text in ("اکانت دمو", "دمو", "💼 وضعیت حساب دمو", "💼 ساخت اکانت دمو"):
            return self.show_demo_hub(chat, None)
        if cmd == "/positions" or text in ("پوزیشن‌ها", "معاملات"):
            return self.show_demo_positions(chat, None)

        st = self.state.get(chat, {})
        action = st.get("action")
        if action == "demo_custom_balance":
            amt = to_float(text)
            if not amt or amt <= 0:
                return self.api.send(chat, "❌ لطفاً یک مبلغ معتبر بزرگتر از صفر وارد کنید (مثال: <code>2500</code>):")
            self.state.pop(chat, None)
            uname = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
            self.app.demo.create_or_reset(chat, balance=amt, risk_type="fixed", risk_value=10.0, name=uname)
            self.api.send(chat, f"✅ حساب دمو شما با موجودی اولیه <b>${amt:,.2f}</b> فعال شد!")
            return self.show_demo_hub(chat, None)

        db = USERS_DB.load()
        if uid in db["subscribers"]:
            self.api.send(chat, "✅ شما عضو فعال ربات CROS v2 هستید و سیگنال‌ها برایتان ارسال می‌شود.\nبرای مشاهده و مدیریت حساب دمو دستور /demo را ارسال کنید.")
            return
        if uid in db["pending"]:
            self.api.send(chat, "⏳ درخواست عضویت شما در انتظار تایید ادمین است.\nمی‌توانید با دستور /demo حساب دموی خود را بسازید و آزمایش کنید.")
            return
        name = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip() or "کاربر"
        uname = f"@{user['username']}" if user.get("username") else "—"
        USERS_DB.update(lambda d: d["pending"].__setitem__(uid, {"name": name, "username": uname, "time": now_str()}))
        self.api.send(chat, "👋 به ربات CROS v2 خوش آمدید.\nدرخواست عضویت شما برای ادمین ارسال شد.\nهمچنین می‌توانید با دستور /demo حساب معاملاتی دمو بسازید.")
        self.to_admins(
            f"🔔 <b>درخواست عضویت جدید</b>\n👤 {esc(name)} ({esc(uname)})\n🆔 <code>{uid}</code>",
            kb([[("✅ تایید", f"ua:{uid}"), ("❌ رد", f"ud:{uid}")]])
        )

    def on_callback(self, cb: Dict[str, Any]) -> None:
        cb_id = str(cb.get("id", ""))
        data = str(cb.get("data", ""))
        message = cb.get("message", {}) or {}
        chat = str(message.get("chat", {}).get("id", ""))
        mid = message.get("message_id")
        user = cb.get("from", {}) or {}
        uid = str(user.get("id", chat))

        if not self.is_admin(uid):
            if not (data.startswith("demo:") or data in ("m:menu", "m:demo", "demo:hub")):
                self.api.answer(cb_id, "دسترسی غیرمجاز", alert=True)
                return

        if data in ("m:menu",):
            self.api.answer(cb_id)
            return self.show_menu(chat, mid)
        if data in ("m:demo", "demo:hub"):
            self.api.answer(cb_id)
            return self.show_demo_hub(chat, mid)
        if data.startswith("demo:create:"):
            amt = float(to_float(data.split(":")[2]) or 1000.0)
            uname = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
            self.app.demo.create_or_reset(chat, balance=amt, risk_type="fixed", risk_value=10.0, name=uname)
            self.api.answer(cb_id, f"حساب دمو با ${amt:,.0f} ساخته شد ✅")
            return self.show_demo_hub(chat, mid)
        if data == "demo:custom_balance":
            self.state[chat] = {"action": "demo_custom_balance"}
            self.api.answer(cb_id)
            return self.api.send(chat, "✏️ مبلغ موجودی اولیه حساب دمو را به دلار وارد کنید (مثال: <code>2500</code>):")
        if data == "demo:positions":
            self.api.answer(cb_id)
            return self.show_demo_positions(chat, mid)
        if data == "demo:history":
            self.api.answer(cb_id)
            return self.show_demo_history(chat, mid)
        if data.startswith("demo:close:"):
            pid = data.split(":", 2)[2]
            acc = self.app.demo.get_account(chat)
            sym = "BTC"
            if acc:
                for p in acc.get("positions", []):
                    if p.get("id") == pid:
                        sym = p.get("symbol", "BTC")
                        break
            try:
                cur_p = self.app.md.price(sym)
            except Exception:
                cur_p = 0.0
            closed = self.app.demo.close_position(chat, pid, cur_p)
            if closed:
                self.api.answer(cb_id, f"معامله #{sym} بسته شد ❌")
            else:
                self.api.answer(cb_id, "یافت نشد", alert=True)
            return self.show_demo_positions(chat, mid)
        if data == "demo:close_all":
            cnt = self.app.demo.close_all(chat, self.app.md)
            self.api.answer(cb_id, f"{cnt} معامله بسته شد ✅")
            return self.show_demo_positions(chat, mid)
        if data == "demo:toggle_auto":
            state = self.app.demo.toggle_auto(chat)
            self.api.answer(cb_id, f"ترید خودکار {'روشن شد ✅' if state else 'خاموش شد ❌'}")
            return self.show_demo_hub(chat, mid)
        if data == "demo:risk_menu":
            self.api.answer(cb_id)
            return self.show_demo_risk_menu(chat, mid)
        if data.startswith("demo:set_risk:"):
            parts = data.split(":")
            rtype = parts[2]
            rval = float(to_float(parts[3]) or 10.0)
            self.app.demo.set_risk(chat, rtype, rval)
            self.api.answer(cb_id, "ریسک بروزرسانی شد ✅")
            return self.show_demo_hub(chat, mid)
        if data == "demo:reset_prompt":
            self.api.answer(cb_id)
            text = "⚠️ <b>ریست حساب معاملاتی دمو</b>\n━━━━━━━━━━━━━━━━━━━━\nآیا مایل به ریست کردن کامل حساب و پاکسازی معاملات قبلی هستید؟ موجودی جدید را انتخاب کنید:"
            markup = kb([
                [("💵 ریست با ۱,۰۰۰ دلار", "demo:create:1000"), ("💵 ریست با ۵,۰۰۰ دلار", "demo:create:5000")],
                [("💵 ریست با ۱۰,۰۰۰ دلار", "demo:create:10000"), ("✏️ بالانس دلخواه", "demo:custom_balance")],
                [("🔙 انصراف و بازگشت", "demo:hub")]
            ])
            return self.reply(chat, mid, text, markup)
        if data == "m:status":
            self.api.answer(cb_id)
            return self.show_status(chat, mid)
        if data == "m:sigs":
            self.api.answer(cb_id)
            return self.show_recent_signals(chat, mid)
        if data == "m:strats":
            self.api.answer(cb_id)
            return self.show_strategies(chat, mid)
        if data == "m:new":
            self.api.answer(cb_id)
            return self.prompt_new(chat, mid)
        if data == "m:bt":
            self.api.answer(cb_id)
            return self.show_backtest_hub(chat, mid)
        if data == "m:settings":
            self.api.answer(cb_id)
            return self.show_settings(chat, mid)
        if data == "m:users":
            self.api.answer(cb_id)
            return self.show_users(chat, mid)
        if data == "m:logs":
            self.api.answer(cb_id)
            return self.show_logs(chat, mid)

        if data.startswith("st:diag:"):
            parts = data.split(":")
            sid = parts[2]
            if len(parts) == 3:
                self.api.answer(cb_id)
                return self.show_diag_symbols(chat, mid, sid)
            sym = parts[3]
            if sym == "CUSTOM":
                self.state[chat] = {"action": "diag_custom_symbol", "sid": sid}
                self.api.answer(cb_id)
                return self.api.send(
                    chat,
                    f"🔬 نام نماد مورد نظر برای تست و تشریح زنده استراتژی <code>[{sid}]</code> را بفرستید (مثلاً <code>BTC</code> یا <code>SOL</code>):",
                    kb([[("بازگشت 🔙", f"st:diag:{sid}")]])
                )
            s = StrategyRepo.get(sid)
            if not s:
                self.api.answer(cb_id, "استراتژی یافت نشد", alert=True)
                return self.show_strategies(chat, mid)
            self.api.answer(cb_id, f"در حال آنالیز زنده {sym} با AI...")
            return self.run_live_diagnostic(chat, mid, s, sym)

        if data.startswith("st:edit:"):
            sid = data.split(":", 2)[2]
            s = StrategyRepo.get(sid)
            if not s:
                self.api.answer(cb_id, "استراتژی یافت نشد", alert=True)
                return
            self.state[chat] = {"action": "edit_strategy_text", "sid": sid}
            self.api.answer(cb_id)
            return self.api.send(
                chat,
                f"✏️ <b>ویرایش استراتژی [{s.id}] {esc(s.name)}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"متن فعلی استراتژی:\n<code>{esc(s.text)}</code>\n\n"
                f"👇 متن جدید استراتژی را بفرستید تا هوش مصنوعی قوانین، تایم‌فریم‌ها و اندیکاتورهای آن را بروزرسانی کند:",
                kb([[("انصراف 🔙", f"st:view:{s.id}")]])
            )

        if data.startswith("bt:strat:"):
            sid = data.split(":", 2)[2]
            self.api.answer(cb_id)
            return self.show_backtest_symbols(chat, mid, sid)
        if data.startswith("bt:sym:"):
            parts = data.split(":")
            sid, sym = parts[2], parts[3]
            if sym == "CUSTOM":
                self.state[chat] = {"action": "bt_custom_symbol", "sid": sid}
                self.api.answer(cb_id)
                return self.api.send(
                    chat,
                    f"💎 نام نماد مورد نظر برای بک‌تست استراتژی <code>[{sid}]</code> را ارسال کنید (مثال: <code>SOL</code> یا <code>BTC</code>):",
                    kb([[("بازگشت 🔙", f"bt:strat:{sid}")]])
                )
            self.api.answer(cb_id)
            return self.show_backtest_period(chat, mid, sid, sym)
        if data.startswith("bt:run:"):
            parts = data.split(":")
            sid, sym, days, max_s = parts[2], parts[3], int(parts[4]), int(parts[5])
            s = StrategyRepo.get(sid)
            if not s:
                self.api.answer(cb_id, "استراتژی یافت نشد", alert=True)
                return self.show_backtest_hub(chat, mid)
            if self.app.backtester.is_running(f"{sid}:{sym}"):
                self.api.answer(cb_id, "بک‌تست این نماد هم‌اکنون در حال اجراست", alert=True)
                return
            self.api.answer(cb_id, "بک‌تست آغاز شد...")
            return self.launch_backtest(chat, mid, s, sym, days, max_s)
        if data == "bt:history":
            self.api.answer(cb_id)
            return self.show_backtest_history(chat, mid)
        if data.startswith("bt:view:"):
            bt_id = data.split(":", 2)[2]
            res = BACKTESTS_DB.load().get(bt_id)
            if not res:
                self.api.answer(cb_id, "گزارش یافت نشد", alert=True)
                return self.show_backtest_history(chat, mid)
            self.api.answer(cb_id)
            report_html = self.app.backtester.format_report(res)
            markup = kb([
                [("📥 دانلود جزئیات کامل (JSON)", f"bt:dl:{bt_id}")],
                [("🔄 اجرای مجدد همین تست", f"bt:run:{res['strategy']['id']}:{res['symbol']}:{res['days']}:8")],
                [("بازگشت به آرشیو 🔙", "bt:history"), ("منوی اصلی 🏠", "m:menu")]
            ])
            return self.reply(chat, mid, report_html, markup)
        if data.startswith("bt:dl:"):
            bt_id = data.split(":", 2)[2]
            res = BACKTESTS_DB.load().get(bt_id)
            if not res:
                self.api.answer(cb_id, "فایل یافت نشد", alert=True)
                return
            self.api.answer(cb_id, "در حال ارسال فایل...")
            raw_bytes = json.dumps(res, ensure_ascii=False, indent=2).encode("utf-8")
            self.api.document(
                chat,
                raw_bytes,
                f"{bt_id}_{res['strategy']['id']}_{res['symbol']}.json",
                f"📊 دیتای کامل بک‌تست {bt_id} ({res['strategy']['name']} - {res['symbol']}/USDT)"
            )
            return

        if data.startswith("st:view:"):
            sid = data.split(":", 2)[2]
            self.api.answer(cb_id)
            return self.show_strategy(chat, mid, sid)
        if data.startswith("st:toggle:"):
            sid = data.split(":", 2)[2]
            s = StrategyRepo.get(sid)
            if s:
                s.active = not s.active
                StrategyRepo.save(s)
                self.api.answer(cb_id, f"استراتژی {'فعال' if s.active else 'غیرفعال'} شد")
            return self.show_strategy(chat, mid, sid)
        if data.startswith("st:scan:"):
            sid = data.split(":", 2)[2]
            s = StrategyRepo.get(sid)
            if s:
                triggered = self.app.scanner.trigger(s)
                self.api.answer(cb_id, "اسکن شروع شد" if triggered else "اسکن در حال اجرا است", alert=not triggered)
            return self.show_strategy(chat, mid, sid)
        if data == "st:scan_all":
            started = [s.id for s in StrategyRepo.all() if s.active and self.app.scanner.trigger(s)]
            self.api.answer(cb_id, f"اسکن برای {len(started)} استراتژی فعال آغاز شد", alert=True)
            return self.show_status(chat, mid)
        if data.startswith("st:del:"):
            sid = data.split(":", 2)[2]
            StrategyRepo.delete(sid)
            self.api.answer(cb_id, "استراتژی حذف شد")
            return self.show_strategies(chat, mid)
        if data.startswith("st:cycle:"):
            parts = data.split(":")
            sid = parts[2]
            if len(parts) > 3:
                mins = int(parts[3])
                s = StrategyRepo.get(sid)
                if s:
                    s.cycle_minutes = mins
                    StrategyRepo.save(s)
                self.api.answer(cb_id, f"چرخه به {mins} دقیقه تنظیم شد")
                return self.show_strategy(chat, mid, sid)
            else:
                cur_state = self.state.get(chat, {})
                if sid == "draft" and cur_state.get("draft"):
                    self.state[chat] = {"action": "custom_cycle", "sid": "draft", "draft": cur_state["draft"]}
                    self.api.answer(cb_id)
                    return self.api.send(chat, "⏱ چرخه اسکن این پیش‌نویس را به دقیقه بفرستید (مثلاً 15):")
                self.state[chat] = {"action": "custom_cycle", "sid": sid}
                self.api.answer(cb_id)
                return self.api.send(
                    chat,
                    f"⏱ لطفاً چرخه اسکن استراتژی [{sid}] را به دقیقه بفرستید (مثلاً 15):",
                    kb([[("بازگشت 🔙", f"st:view:{sid}")]])
                )
        if data.startswith("st:dir:"):
            parts = data.split(":")
            sid, new_dir = parts[2], parts[3]
            s = StrategyRepo.get(sid)
            if s:
                s.direction = new_dir
                StrategyRepo.save(s)
                self.api.answer(cb_id, f"جهت: {DIR_FA.get(new_dir)}")
            return self.show_strategy(chat, mid, sid)
        if data.startswith("st:syms:"):
            sid = data.split(":", 2)[2]
            self.state[chat] = {"action": "strategy_symbols", "sid": sid}
            self.api.answer(cb_id)
            return self.api.send(
                chat,
                f"🎯 لطفاً نمادهای اختصاصی استراتژی [{sid}] را جدا شده با کاما بفرستید (مثلاً BTC,ETH,SOL) یا کلمه 'all' برای استفاده از نمادهای سراسری:",
                kb([[("بازگشت 🔙", f"st:view:{sid}")]])
            )

        if data == "draft:save":
            st = self.state.get(chat, {})
            draft: Optional[Strategy] = st.get("draft")
            if draft:
                StrategyRepo.save(draft)
                self.state.pop(chat, None)
                self.api.answer(cb_id, "استراتژی ذخیره و فعال شد")
                self.broadcast(
                    f"🚀 <b>استراتژی در {BOT_NAME} ثبت و فعال شد!</b>\n"
                    f"🏷 <code>[{draft.id}] {esc(draft.name)}</code>\n"
                    f"⏱ تایم‌فریم‌ها: <code>{', '.join(draft.timeframes)}</code>\n"
                    f"🔄 چرخه اسکن: هر <code>{draft.cycle_minutes}</code> دقیقه\n"
                    f"📈 جهت: <code>{DIR_FA.get(draft.direction, draft.direction)}</code>"
                )
                self.app.scanner.trigger(draft)
                return self.show_strategy(chat, mid, draft.id)
            self.api.answer(cb_id, "پیش‌نویس منقضی شده است", alert=True)
            return self.show_menu(chat, mid)
        if data == "draft:discard":
            self.state.pop(chat, None)
            self.api.answer(cb_id, "پیش‌نویس لغو شد")
            return self.show_menu(chat, mid)
        if data.startswith("draft:dir:"):
            d_val = data.split(":")[2]
            st = self.state.get(chat, {})
            if st.get("draft"):
                st["draft"].direction = d_val
                self.api.answer(cb_id, f"جهت: {DIR_FA.get(d_val)}")
                return self.show_draft(chat, mid)
        if data == "draft:syms":
            st = self.state.get(chat, {})
            if st.get("draft"):
                self.state[chat] = {"action": "draft_symbols", "draft": st["draft"]}
                self.api.answer(cb_id)
                return self.api.send(chat, "🎯 نمادهای اختصاصی این استراتژی را با کاما بفرستید (مثال: BTC,ETH) یا 'all' برای نمادهای سراسری:")

        if data == "set:flex":
            cur = str(SETTINGS.get("ai_flexibility") or "adaptive").lower()
            nxt = "aggressive" if cur == "adaptive" else ("conservative" if cur == "aggressive" else "adaptive")
            SETTINGS.set("ai_flexibility", nxt)
            flex_fa = {"adaptive": "پویا (تریدر واقعی)", "aggressive": "فرصت‌طلب (سیگنال بیشتر)", "conservative": "سخت‌گیر / انتخابی"}.get(nxt, nxt)
            self.api.answer(cb_id, f"حالت هوش مصنوعی: {flex_fa}")
            return self.show_settings(chat, mid)
        if data.startswith("set:toggle:"):
            key = data.split(":", 2)[2]
            cur = bool(SETTINGS.get(key))
            SETTINGS.set(key, not cur)
            self.api.answer(cb_id, f"{key} {'فعال' if not cur else 'غیرفعال'} شد")
            return self.show_settings(chat, mid)
        if data == "set:syms":
            self.state[chat] = {"action": "global_symbols"}
            self.api.answer(cb_id)
            return self.api.send(
                chat,
                f"نمادهای پیش‌فرض را با کاما وارد کنید (فعلی: {', '.join(SETTINGS.get('symbols'))}):",
                kb([[("بازگشت 🔙", "m:settings")]])
            )
        if data == "set:discover_syms":
            self.api.answer(cb_id, "در حال دریافت نمادهای پرحجم از صرافی...")
            cnt = int(SETTINGS.get("auto_discover_count") or 15)
            top_syms = self.app.md.discover_top_symbols(cnt)
            SETTINGS.set("symbols", top_syms)
            return self.show_settings(chat, mid)
        if data.startswith("set:num:"):
            key = data.split(":", 2)[2]
            labels = {
                "leverage": "ضریب اهرم محاسبه بک‌تست (مثلاً 5 یا 10)",
                "min_rr": "حداقل نسبت R/R مجاز (مثلاً 1.1)",
                "min_confidence": "حداقل وین‌ریت تخمینی معامله بر اساس شرایط بازار (مثلاً 60 درصد)",
                "signal_cooldown_minutes": "فاصله زمانی بین سیگنال‌های تکراری روی یک نماد به دقیقه (مثلاً 15)",
                "auto_discover_count": "تعداد نمادهای کشف خودکار صرافی (مثلاً 15 یا 25)"
            }
            self.state[chat] = {"action": "edit_setting_num", "key": key}
            self.api.answer(cb_id)
            return self.api.send(
                chat,
                f"✏️ مقدار جدید برای <b>{labels.get(key, key)}</b> را به عدد ارسال کنید:",
                kb([[("بازگشت 🔙", "m:settings")]])
            )

        if data.startswith("ua:"):
            target_uid = data.split(":", 1)[1]
            p = USERS_DB.load()["pending"].get(target_uid)
            if p:
                USERS_DB.update(lambda d: (d["pending"].pop(target_uid, None), d["subscribers"].__setitem__(target_uid, p)))
                self.api.answer(cb_id, "کاربر تایید شد")
                self.api.send(target_uid, "🎉 درخواست عضویت شما توسط ادمین تایید شد!\nاز این پس سیگنال‌های ورود و گزارش معاملات CROS v2 برای شما ارسال می‌شود.")
            return self.show_users(chat, mid)
        if data.startswith("ud:"):
            target_uid = data.split(":", 1)[1]
            USERS_DB.update(lambda d: d["pending"].pop(target_uid, None))
            self.api.answer(cb_id, "کاربر رد شد")
            return self.show_users(chat, mid)

        if data == "logs:download":
            self.api.answer(cb_id)
            if os.path.exists(LOG_FILE):
                with open(LOG_FILE, "rb") as f:
                    self.api.document(chat, f.read(), "cros_v2.log", "📜 لاگ کامل ربات CROS v2")
            return

    def show_diag_symbols(self, chat: str, mid: Optional[int], sid: str) -> None:
        s = StrategyRepo.get(sid)
        if not s:
            return self.show_strategies(chat, mid)
        syms = self.app.scanner.symbols_for(s)
        text = (
            f"🔬 <b>تست و تشریح زنده استراتژی [{s.id}] با هوش مصنوعی</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🏷 استراتژی: <b>{esc(s.name)}</b>\n"
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(s.timeframes)}</code>\n\n"
            f"با انتخاب هر نماد، کندل‌های لحظه‌ای آن دریافت شده و هوش مصنوعی تک‌تک شروط استراتژی شما را روی چارت فعلی بررسی و گزارش می‌کند:"
        )
        rows: List[List[Tuple[str, str]]] = []
        cur_row: List[Tuple[str, str]] = []
        for sym in syms[:12]:
            cur_row.append((f"🔬 {sym}", f"st:diag:{s.id}:{sym}"))
            if len(cur_row) == 3:
                rows.append(cur_row)
                cur_row = []
        if cur_row:
            rows.append(cur_row)
        rows.append([("✏️ وارد کردن نماد دلخواه", f"st:diag:{s.id}:CUSTOM")])
        rows.append([("بازگشت به استراتژی 🔙", f"st:view:{s.id}")])
        self.reply(chat, mid, text, kb(rows))

    def run_live_diagnostic(self, chat: str, mid: Optional[int], s: Strategy, sym: str) -> None:
        wait_txt = (
            f"🔬 <b>در حال آنالیز زنده {esc(sym)}/USDT با استراتژی [{s.id}]...</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"⏳ دریافت کندل‌های تایم‌فریم <code>{', '.join(s.timeframes)}</code>، محاسبه اندیکاتورها و ساختار چارت، و استعلام از هوش مصنوعی..."
        )
        if mid:
            self.api.edit(chat, mid, wait_txt)
            status_mid = mid
        else:
            status_mid = self.api.send(chat, wait_txt)

        def _worker():
            try:
                snapshot, price, atr = build_snapshot(self.app.md, sym, s)
                raw = self.app.se.inspect_raw(s, snapshot)
                sig, eval_status = self.app.se.evaluate(s, sym, snapshot, price, atr)

                if not raw:
                    err_msg = f"❌ هوش مصنوعی پاسخ معتبری برای <b>{esc(sym)}/USDT</b> برنگرداند."
                    markup = kb([[("🔄 تلاش مجدد", f"st:diag:{s.id}:{sym}"), ("بازگشت 🔙", f"st:diag:{s.id}")]])
                    return self.reply(chat, status_mid, err_msg, markup)

                decision = str(raw.get("decision", "NONE")).upper()
                conf = int(to_float(raw.get("confidence")) or 0)
                grade = str(raw.get("grade") or "—")
                reason = str(raw.get("reason") or "توضیحی ثبت نشد.")
                checks = [c for c in (raw.get("checks") or []) if isinstance(c, dict)]

                dec_badge = "🟢 سیگنال LONG" if decision == "LONG" else ("🔴 سیگنال SHORT" if decision == "SHORT" else "⚪️ بدون موقعیت ورود (HOLD)")
                lines = [
                    f"🔬 <b>گزارش تشریح زنده هوش مصنوعی ({BOT_NAME})</b>",
                    f"━━━━━━━━━━━━━━━━━━━━",
                    f"🏷 استراتژی: <code>[{s.id}] {esc(s.name)}</code>",
                    f"💎 نماد: <b>{esc(sym)}/USDT</b> | قیمت فعلی: <code>{fmt_price(price)}</code> | ATR: <code>{fmt_price(atr)}</code>",
                    f"⚖️ تصمیم نهایی AI: <b>{dec_badge}</b> (اطمینان: <code>{conf}%</code> | گرید: <code>{esc(grade)}</code>)",
                    f"🛡 وضعیت فیلتر ریسک ربات: <code>{esc(eval_status)}</code>",
                    f"",
                    f"📋 <b>بررسی تک‌تک شروط استراتژی روی چارت فعلی:</b>"
                ]
                if checks:
                    for c in checks[:10]:
                        passed = str(c.get("passed", "false")).strip().lower() in ("true", "1", "yes")
                        em = "✅" if passed else "❌"
                        r_txt = esc(str(c.get("rule", "شرط")))
                        ev_txt = esc(str(c.get("evidence", "")))
                        lines.append(f"{em} <b>{r_txt}:</b> <code>{ev_txt}</code>")
                else:
                    lines.append("<i>چک‌لیست جزئی توسط مدل برگردانده نشد.</i>")

                lines.append(f"\n💡 <b>تحلیل تکنیکال هوش مصنوعی:</b>\n<i>{esc(reason)}</i>")

                if sig:
                    tps_str = " | ".join(fmt_price(t) for t in sig.tps)
                    lines.extend([
                        f"",
                        f"🎯 <b>پارامترهای موقعیت معاملاتی تاییدشده:</b>",
                        f"🔹 ورود ({sig.entry_type.upper()}): <code>{fmt_price(sig.entry)}</code>",
                        f"🛑 حد ضرر (SL): <code>{fmt_price(sig.sl)}</code>",
                        f"🎯 تارگت‌ها (TP): <code>{tps_str}</code> (R/R: <code>{sig.rr}</code>)"
                    ])

                markup = kb([
                    [("🔄 تست مجدد همین نماد", f"st:diag:{s.id}:{sym}"), ("💎 نماد دیگر", f"st:diag:{s.id}")],
                    [("بازگشت به استراتژی 🔙", f"st:view:{s.id}"), ("منوی اصلی 🏠", "m:menu")]
                ])
                self.reply(chat, status_mid, "\n".join(lines), markup)
            except Exception as exc:
                log.error(f"[Diag] error: {exc}\n{traceback.format_exc()}")
                self.reply(
                    chat,
                    status_mid,
                    f"❌ خطا در تست زنده <b>{esc(sym)}</b>:\n<code>{esc(str(exc)[:250])}</code>",
                    kb([[("بازگشت 🔙", f"st:diag:{s.id}")]])
                )

        threading.Thread(target=_worker, daemon=True, name=f"diag-{s.id}-{sym}").start()

    def show_recent_signals(self, chat: str, mid: Optional[int]) -> None:
        sigs = read_recent_signals(10)
        if not sigs:
            return self.reply(
                chat,
                mid,
                "📡 <b>آرشیو سیگنال‌های صادرشده</b>\n━━━━━━━━━━━━━━━━━━━━\nهنوز هیچ سیگنالی توسط اسکنر صادر نشده است.",
                kb([[("⚡️ اسکن فوری همه استراتژی‌ها", "st:scan_all")], [("بازگشت 🔙", "m:menu")]])
            )
        lines = [
            f"📡 <b>۱۰ سیگنال اخیر صادرشده توسط {BOT_NAME}</b>",
            f"━━━━━━━━━━━━━━━━━━━━"
        ]
        for idx, s in enumerate(sigs, 1):
            side_em = "🟢 LONG" if s.get("side") == "long" else "🔴 SHORT"
            tps_str = " | ".join(fmt_price(to_float(x)) for x in (s.get("tps") or []))
            lines.append(
                f"<b>{idx}. {esc(s.get('symbol'))}/USDT</b> {side_em} <code>[{esc(s.get('strategy_id'))}]</code> (گرید {esc(s.get('grade', 'A'))})\n"
                f"   🔹 ورود: <code>{fmt_price(to_float(s.get('entry')))}</code> | SL: <code>{fmt_price(to_float(s.get('sl')))}</code>\n"
                f"   🎯 TP: <code>{tps_str}</code> | RR: <code>{s.get('rr')}</code> | اطمینان: <code>{s.get('confidence')}%</code>\n"
                f"   🕒 <code>{esc(str(s.get('created_at', ''))[:19])}</code>"
            )
        markup = kb([
            [("🔄 بروزرسانی", "m:sigs"), ("⚡️ اسکن فوری بازار", "st:scan_all")],
            [("بازگشت به منوی اصلی 🔙", "m:menu")]
        ])
        self.reply(chat, mid, "\n".join(lines), markup)

    def show_backtest_hub(self, chat: str, mid: Optional[int]) -> None:
        strats = StrategyRepo.all()
        bt_count = len(BACKTESTS_DB.load())
        text = (
            f"🧪 <b>موتور بک‌تست هوشمند استراتژی‌ها ({BOT_NAME})</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"در این بخش، سیستم چارت تاریخی را اسکن کرده و موقعیت‌های کاندید را استخراج می‌کند؛ "
            f"سپس هر موقعیت را <b>بدون دسترسی به کندل‌های آینده</b> به هوش مصنوعی می‌دهد و نتیجه را شبیه‌سازی می‌کند.\n\n"
            f"👇 <b>استراتژی مورد نظر برای بک‌تست را انتخاب کنید:</b>"
        )
        rows: List[List[Tuple[str, str]]] = []
        for s in strats:
            rows.append([(f"🎯 [{s.id}] {s.name} ({', '.join(s.timeframes)})", f"bt:strat:{s.id}")])
        if bt_count > 0:
            rows.append([(f"📂 آرشیو گزارش‌های بک‌تست ({bt_count})", "bt:history")])
        rows.append([("بازگشت به منوی اصلی 🔙", "m:menu")])
        self.reply(chat, mid, text, kb(rows))

    def show_backtest_symbols(self, chat: str, mid: Optional[int], sid: str) -> None:
        s = StrategyRepo.get(sid)
        if not s:
            return self.show_backtest_hub(chat, mid)
        syms = self.app.scanner.symbols_for(s) or ["BTC", "ETH", "SOL"]
        text = (
            f"🧪 <b>بک‌تست استراتژی [{s.id}] {esc(s.name)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(s.timeframes)}</code>\n"
            f"💎 <b>نماد مورد نظر برای اجرای بک‌تست را انتخاب کنید:</b>"
        )
        rows: List[List[Tuple[str, str]]] = []
        cur_row: List[Tuple[str, str]] = []
        for sym in syms[:12]:
            cur_row.append((f"💎 {sym}", f"bt:sym:{s.id}:{sym}"))
            if len(cur_row) == 3:
                rows.append(cur_row)
                cur_row = []
        if cur_row:
            rows.append(cur_row)
        rows.append([("✏️ وارد کردن نماد دلخواه", f"bt:sym:{s.id}:CUSTOM")])
        rows.append([("بازگشت 🔙", "m:bt")])
        self.reply(chat, mid, text, kb(rows))

    def show_backtest_period(self, chat: str, mid: Optional[int], sid: str, sym: str) -> None:
        s = StrategyRepo.get(sid)
        if not s:
            return self.show_backtest_hub(chat, mid)
        text = (
            f"🧪 <b>تنظیم بازه بک‌تست [{s.id}] روی {esc(sym)}/USDT</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🏷 استراتژی: <b>{esc(s.name)}</b>\n"
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(s.timeframes)}</code>\n\n"
            f"📅 <b>بازه زمانی و حداکثر تعداد موقعیت جهت بررسی توسط هوش مصنوعی را انتخاب کنید:</b>"
        )
        rows = [
            [("⚡ ۳ روز اخیر (حداکثر ۵ موقعیت)", f"bt:run:{s.id}:{sym}:3:5")],
            [("📅 ۷ روز اخیر (حداکثر ۸ موقعیت)", f"bt:run:{s.id}:{sym}:7:8")],
            [("📊 ۱۴ روز اخیر (حداکثر ۱۲ موقعیت)", f"bt:run:{s.id}:{sym}:14:12")],
            [("🏛 ۳۰ روز اخیر (حداکثر ۱۵ موقعیت)", f"bt:run:{s.id}:{sym}:30:15")],
            [("بازگشت به انتخاب نماد 🔙", f"bt:strat:{s.id}")]
        ]
        self.reply(chat, mid, text, kb(rows))

    def launch_backtest(self, chat: str, mid: Optional[int], s: Strategy, sym: str, days: int, max_setups: int) -> None:
        init_txt = (
            f"⏳ <b>بک‌تست استراتژی [{s.id}] روی {esc(sym)}/USDT آغاز شد...</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"در حال آماده‌سازی دیتای تاریخی..."
        )
        if mid:
            self.api.edit(chat, mid, init_txt)
            status_mid = mid
        else:
            status_mid = self.api.send(chat, init_txt)

        def _worker():
            last_edit = [0.0]

            def _progress(msg_txt: str):
                if status_mid and (time.time() - last_edit[0] >= 1.8):
                    last_edit[0] = time.time()
                    self.api.edit(
                        chat,
                        status_mid,
                        f"🧪 <b>بک‌تست در حال اجرا [{s.id} - {sym}/USDT]</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n{msg_txt}"
                    )

            try:
                res = self.app.backtester.run(s, sym, days=days, max_setups=max_setups, progress_cb=_progress)
                report_html = self.app.backtester.format_report(res)
                bt_id = res["id"]
                markup = kb([
                    [("📥 دانلود جزئیات کامل (JSON)", f"bt:dl:{bt_id}")],
                    [("🔄 تکرار بک‌تست", f"bt:run:{s.id}:{sym}:{days}:{max_setups}"), ("💎 نماد دیگر", f"bt:strat:{s.id}")],
                    [("📂 آرشیو بک‌تست‌ها", "bt:history"), ("منوی اصلی 🏠", "m:menu")]
                ])
                if status_mid and len(report_html) <= 3900:
                    self.api.edit(chat, status_mid, report_html, markup)
                else:
                    if status_mid:
                        self.api.call("deleteMessage", {"chat_id": chat, "message_id": status_mid})
                    self.api.send(chat, report_html, markup)
            except Exception as exc:
                log.error(f"[Backtest] error on {s.id} {sym}: {exc}\n{traceback.format_exc()}")
                err_txt = f"❌ <b>خطا در اجرای بک‌تست [{s.id} - {esc(sym)}]:</b>\n<code>{esc(str(exc)[:300])}</code>"
                if status_mid:
                    self.api.edit(chat, status_mid, err_txt, kb([[("بازگشت 🔙", "m:bt")]]))
                else:
                    self.api.send(chat, err_txt, kb([[("بازگشت 🔙", "m:bt")]]))

        threading.Thread(target=_worker, daemon=True, name=f"bt-{s.id}-{sym}").start()

    def show_backtest_history(self, chat: str, mid: Optional[int]) -> None:
        db = BACKTESTS_DB.load()
        if not db:
            return self.reply(chat, mid, "📂 هنوز هیچ بک‌تستی در آرشیو ثبت نشده است.", kb([[("بازگشت 🔙", "m:bt")]]))

        items = list(db.values())[-12:]
        items.reverse()
        text = (
            f"📂 <b>آرشیو آخرین بک‌تست‌های انجام‌شده ({len(db)})</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"برای مشاهده گزارش کامل یا دانلود فایل JSON روی مورد دلخواه کلیک کنید:"
        )
        rows: List[List[Tuple[str, str]]] = []
        for it in items:
            st = it["stats"]
            ret = st["total_return"]
            em = "🟢" if ret > 0 else ("🔴" if ret < 0 else "⚪️")
            label = f"{em} [{it['strategy']['id']}] {it['symbol']} ({it['days']}d) | WR: {st['winrate']}% | {'+' if ret > 0 else ''}{ret}%"
            rows.append([(label, f"bt:view:{it['id']}")])
        rows.append([("بازگشت به بخش بک‌تست 🔙", "m:bt")])
        self.reply(chat, mid, text, kb(rows))

    def show_menu(self, chat: str, mid: Optional[int]) -> None:
        active_s = sum(1 for s in StrategyRepo.all() if s.active)
        total_s = len(StrategyRepo.all())
        univ = self.app.md.active_symbol_universe()
        auto_disc = "پویا (صرافی)" if SETTINGS.get("auto_discover_symbols") else "لیست منتخب"
        flex = str(SETTINGS.get("ai_flexibility") or "adaptive").lower()
        flex_fa = {"adaptive": "🧠 پویا (تریدر واقعی)", "aggressive": "🔥 فرصت‌طلب", "conservative": "🛡 محافظه‌کار"}.get(flex, flex)
        recent_sigs = len(read_recent_signals(50))

        text = (
            f"👑 <b>پنل دستیار هوشمند سیگنال‌دهی {BOT_NAME}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🤖 رفتار هوش مصنوعی: <b>{flex_fa}</b>\n"
            f"🎯 استراتژی‌های فعال: <code>{active_s}</code> از <code>{total_s}</code>\n"
            f"💎 نمادهای تحت اسکن: <code>{len(univ)} نماد ({auto_disc})</code>\n"
            f"📡 سیگنال‌های ثبت‌شده اخیر: <code>{recent_sigs}</code>\n"
            f"🕒 زمان سرور: <code>{now_str()}</code>"
        )
        markup = kb([
            [("🎯 استراتژی‌ها", "m:strats"), ("➕ ثبت استراتژی جدید", "m:new")],
            [("📡 آخرین سیگنال‌ها", "m:sigs"), ("⚡️ اسکن فوری بازار", "st:scan_all")],
            [("🎮 اکانت دمو", "demo:hub"), ("📈 پوزیشن‌های دمو", "demo:positions")],
            [("📊 وضعیت لحظه‌ای اسکنر", "m:status"), ("🧪 بک‌تست هوشمند", "m:bt")],
            [("⚙️ تنظیمات و نمادها", "m:settings"), ("👥 مشترکین", "m:users")],
            [("📜 لاگ‌های زنده", "m:logs")]
        ])
        self.reply(chat, mid, text, markup)

    def show_demo_hub(self, chat: str, mid: Optional[int]) -> None:
        acc = self.app.demo.get_account(chat)
        if not acc:
            text = (
                f"💼 <b>ساخت حساب معاملاتی دمو | {BOT_NAME}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"با ایجاد حساب دمو می‌توانید سیگنال‌های تولید شده توسط هوش مصنوعی را در شرایط کاملاً واقعی بازار بدون ریسک مالی تست کنید.\n\n"
                f"سفارشات مطابق سیگنال‌ها (لیمیت یا مارکت) ثبت شده و به صورت لحظه‌ای سود و زیان و وین‌ریت شما محاسبه می‌شود.\n\n"
                f"💵 موجودی اولیه دلخواه خود را انتخاب کنید:"
            )
            markup = kb([
                [("💵 ۱,۰۰۰ دلار (پیش‌فرض)", "demo:create:1000"), ("💵 ۵,۰۰۰ دلار", "demo:create:5000")],
                [("💵 ۱۰,۰۰۰ دلار", "demo:create:10000"), ("✏️ بالانس دلخواه", "demo:custom_balance")],
                [("🔙 بازگشت به منوی اصلی", "m:menu")]
            ])
            return self.reply(chat, mid, text, markup)

        init_bal = float(acc.get("initial_balance", 1000.0))
        cur_bal = float(acc.get("current_balance", 1000.0))
        pnl = cur_bal - init_bal
        pnl_pct = (pnl / init_bal) * 100.0 if init_bal > 0 else 0.0
        pnl_sign = "+" if pnl > 0 else ("-" if pnl < 0 else "")
        pnl_icon = "🟢" if pnl > 0 else ("🔴" if pnl < 0 else "⚪️")

        history = acc.get("history", [])
        closed_trades = [h for h in history if h.get("status") == "CLOSED"]
        wins = sum(1 for h in closed_trades if float(h.get("pnl", 0)) > 0)
        losses = sum(1 for h in closed_trades if float(h.get("pnl", 0)) < 0)
        total_trades = len(closed_trades)
        winrate = (wins / total_trades * 100.0) if total_trades > 0 else 0.0

        positions = acc.get("positions", [])
        open_count = sum(1 for p in positions if p.get("status") == "OPEN")
        pending_count = sum(1 for p in positions if p.get("status") == "PENDING")

        auto_on = acc.get("auto_trade", True)
        auto_lbl = "فعال ✅ (اجرای خودکار سیگنال‌ها)" if auto_on else "غیرفعال ❌"

        rtype = acc.get("risk_type", "fixed")
        rval = float(acc.get("risk_value", 10.0))
        risk_lbl = f"{rval}% از کل بالانس" if rtype == "percent" else f"${rval:,.1f} ثابت دلاری"

        text = (
            f"💼 <b>پنل حساب معاملاتی دمو | {BOT_NAME}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 موجودی فعلی: <b>${cur_bal:,.2f}</b>\n"
            f"💵 سرمایه اولیه: <code>${init_bal:,.2f}</code>\n"
            f"{pnl_icon} سود / زیان کل: <b>{pnl_sign}${abs(pnl):,.2f} ({pnl_pct:+.2f}%)</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"📊 معاملات بسته: <code>{total_trades}</code> (برد: <code>{wins}</code> | باخت: <code>{losses}</code>)\n"
            f"🏆 وین ریت (Win Rate): <b>{winrate:.1f}%</b>\n"
            f"⏳ موقعیت‌های باز: <code>{open_count}</code> | سفارشات در انتظار: <code>{pending_count}</code>\n"
            f"⚡️ وضعیت ترید خودکار: <b>{auto_lbl}</b>\n"
            f"🛡 مدیریت ریسک: <code>{risk_lbl}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🕒 آخرین بروزرسانی: <code>{acc.get('last_updated_at', now_str())}</code>"
        )

        markup = kb([
            [("📈 موقعیت‌های باز و معلق (" + str(len(positions)) + ")", "demo:positions"), ("📜 تاریخچه معاملات", "demo:history")],
            [("⚡️ " + ("خاموش کردن" if auto_on else "روشن کردن") + " ترید خودکار", "demo:toggle_auto"), ("⚙️ تنظیم ریسک", "demo:risk_menu")],
            [("🔄 ریست / شارژ مجدد", "demo:reset_prompt"), ("🔙 منوی اصلی", "m:menu")]
        ])
        self.reply(chat, mid, text, markup)

    def show_demo_positions(self, chat: str, mid: Optional[int]) -> None:
        acc = self.app.demo.get_account(chat)
        if not acc:
            return self.show_demo_hub(chat, mid)

        positions = acc.get("positions", [])
        if not positions:
            text = (
                f"📈 <b>موقعیت‌های فعال حساب دمو</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"📭 در حال حاضر هیچ سفارش معلق یا پوزیشن بازی ندارید.\n\n"
                f"به محض شناسایی و ارسال سیگنال جدید، سفارشات به صورت خودکار ثبت خواهند شد."
            )
            markup = kb([
                [("🔄 بروزرسانی", "demo:positions"), ("🔙 پنل دمو", "demo:hub")]
            ])
            return self.reply(chat, mid, text, markup)

        rows = []
        lines = [f"📈 <b>موقعیت‌ها و سفارشات فعال ({len(positions)} مورد):</b>\n━━━━━━━━━━━━━━━━━━━━"]
        for idx, p in enumerate(positions, 1):
            sym = p.get("symbol", "")
            status = p.get("status", "PENDING")
            side = p.get("side", "long").upper()
            act = p.get("action", f"{side}_LIMIT")
            entry = float(p.get("entry_price") or 0.0)
            sl = float(p.get("sl") or 0.0)
            tp1 = float(p.get("tp1") or 0.0)
            risk = float(p.get("risk_amount") or 10.0)
            pid = p.get("id")

            try:
                cur_p = self.app.md.price(sym)
            except Exception:
                cur_p = entry

            if status == "OPEN":
                risk_dist = abs(entry - sl) or 1.0
                unreal_r = ((cur_p - entry) if side == "LONG" else (entry - cur_p)) / risk_dist
                unreal_pnl = risk * unreal_r
                p_icon = "🟢" if unreal_pnl >= 0 else "🔴"
                if p.get("one_r_hit"):
                    status_fa = f"باز (OPEN) {p_icon} ۶۵٪ در ۱R سیو شد (+0.65R) | استاپ ریسک‌فری | ۳۵٪ در مسیر TP1"
                else:
                    status_fa = f"باز (OPEN) {p_icon} PnL: <code>${unreal_pnl:+.2f}</code> ({unreal_r:+.2f}R)"
            else:
                status_fa = "معلق در صف (PENDING)"

            lines.append(
                f"{idx}. <b>#{esc(sym)}/USDT</b> | <code>{esc(act)}</code>\n"
                f"   وضعیت: {status_fa}\n"
                f"   ورود: <code>{fmt_price(entry)}</code> | قیمت زنده: <code>{fmt_price(cur_p)}</code>\n"
                f"   SL: <code>{fmt_price(sl)}</code> | TP: <code>{fmt_price(tp1)}</code> | ریسک: <code>${risk:.1f}</code>\n"
            )
            rows.append([("❌ بستن / لغو #" + sym, f"demo:close:{pid}")])

        lines.append("━━━━━━━━━━━━━━━━━━━━")
        text = "\n".join(lines)
        rows.append([("❌ بستن تمام پوزیشن‌ها", "demo:close_all")])
        rows.append([("🔄 بروزرسانی", "demo:positions"), ("🔙 بازگشت به دمو", "demo:hub")])
        self.reply(chat, mid, text, kb(rows))

    def show_demo_history(self, chat: str, mid: Optional[int]) -> None:
        acc = self.app.demo.get_account(chat)
        if not acc:
            return self.show_demo_hub(chat, mid)

        history = acc.get("history", [])
        if not history:
            text = "📜 <b>تاریخچه معاملات دمو</b>\n━━━━━━━━━━━━━━━━━━━━\nهنوز معامله‌ای بسته یا باطل نشده است."
            markup = kb([[("🔙 بازگشت به پنل دمو", "demo:hub")]])
            return self.reply(chat, mid, text, markup)

        lines = [f"📜 <b>آخرین معاملات بسته شده دمو:</b>\n━━━━━━━━━━━━━━━━━━━━"]
        for h in list(reversed(history))[:10]:
            sym = h.get("symbol", "")
            act = h.get("action", "")
            status = h.get("status", "")
            pnl = float(h.get("pnl") or 0.0)
            reason = h.get("close_reason") or status
            icon = "🟢" if pnl > 0 else ("🔴" if pnl < 0 else "⚪️")
            lines.append(
                f"{icon} <b>#{esc(sym)}</b> ({esc(act)}) | <code>{esc(reason)}</code>\n"
                f"   سود/زیان: <b>{pnl:+.2f}$</b> | زمان: <code>{h.get('closed_at', h.get('created_at', ''))}</code>"
            )
        text = "\n".join(lines)
        markup = kb([[("🔄 بروزرسانی", "demo:history"), ("🔙 بازگشت به پنل دمو", "demo:hub")]])
        self.reply(chat, mid, text, markup)

    def show_demo_risk_menu(self, chat: str, mid: Optional[int]) -> None:
        text = (
            f"⚙️ <b>تنظیمات مدیریت ریسک حساب دمو</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"میزان ریسک در هر معامله را انتخاب کنید:"
        )
        markup = kb([
            [("💵 $5 ثابت", "demo:set_risk:fixed:5"), ("💵 $10 ثابت", "demo:set_risk:fixed:10")],
            [("💵 $20 ثابت", "demo:set_risk:fixed:20"), ("💵 $50 ثابت", "demo:set_risk:fixed:50")],
            [("📊 1% از بالانس", "demo:set_risk:percent:1"), ("📊 2% از بالانس", "demo:set_risk:percent:2")],
            [("🔙 بازگشت به پنل دمو", "demo:hub")]
        ])
        self.reply(chat, mid, text, markup)

    def show_status(self, chat: str, mid: Optional[int]) -> None:
        univ = self.app.md.active_symbol_universe()
        sigs = read_recent_signals(20)
        text = (
            f"📊 <b>وضعیت لحظه‌ای اسکنر {BOT_NAME}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"💎 نمادهای فعال: <code>{', '.join(univ[:15])}{'...' if len(univ) > 15 else ''}</code>\n"
            f"📡 تعداد سیگنال‌های اخیر در آرشیو: <code>{len(sigs)}</code>\n\n"
            f"<b>وضعیت اجرای استراتژی‌ها:</b>\n"
        )
        for s in StrategyRepo.all():
            st_info = self.app.scanner.status.get(s.id, {})
            last_t = st_info.get("time", "هنوز اجرا نشده")
            dur = f"({st_info.get('duration')}s)" if "duration" in st_info else ""
            sig_cnt = st_info.get("signals", 0)
            res_map = st_info.get("results", {})
            text += f"▪️ <b>[{s.id}] {esc(s.name)}</b>: <code>{last_t}</code> {dur} | سیگنال: <code>{sig_cnt}</code> از <code>{len(res_map)}</code> نماد\n"
            if res_map:
                details = " | ".join(f"{k}: {v[:28]}" for k, v in list(res_map.items())[:6])
                text += f"   └ <code>{esc(details)}</code>\n"

        markup = kb([
            [("⚡️ اجرای اسکن فوری همه استراتژی‌ها", "st:scan_all")],
            [("🔄 بروزرسانی", "m:status"), ("بازگشت 🔙", "m:menu")]
        ])
        self.reply(chat, mid, text, markup)

    def show_strategies(self, chat: str, mid: Optional[int]) -> None:
        strats = StrategyRepo.all()
        if not strats:
            text = (
                f"🎯 <b>استراتژی‌های معاملاتی ({BOT_NAME})</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"هنوز استراتژی‌ای ثبت نشده است."
            )
            markup = kb([[("➕ افزودن استراتژی با AI", "m:new")], [("بازگشت 🔙", "m:menu")]])
            return self.reply(chat, mid, text, markup)

        text = f"🎯 <b>استراتژی‌های فعال و ذخیره‌شده ({len(strats)}):</b>\n"
        buttons = []
        for s in strats:
            icon = "🟢" if s.active else "⏸"
            btn_txt = f"{icon} [{s.id}] {s.name} (هر {s.cycle_minutes}m)"
            buttons.append([(btn_txt, f"st:view:{s.id}")])

        buttons.append([("➕ ثبت استراتژی جدید", "m:new"), ("🧪 بک‌تست", "m:bt")])
        buttons.append([("بازگشت 🔙", "m:menu")])
        self.reply(chat, mid, text, kb(buttons))

    def show_strategy(self, chat: str, mid: Optional[int], sid: str) -> None:
        s = StrategyRepo.get(sid)
        if not s:
            return self.show_strategies(chat, mid)

        inds_str = ", ".join(indicator_label(i) for i in s.indicators) if s.indicators else "پرایس اکشن / فیبوناچی / COP"
        univ = self.app.scanner.symbols_for(s)
        syms_str = (", ".join(s.symbols) if s.symbols else f"سراسری ({len(univ)} نماد: {', '.join(univ[:8])}{'...' if len(univ) > 8 else ''})")
        rules_txt = "\n".join(f"• {esc(r)}" for r in s.rules[:10])
        st_info = self.app.scanner.status.get(s.id, {})
        last_scan_line = ""
        if st_info:
            res_map = st_info.get("results", {})
            sample_res = ", ".join(f"{k}: {v[:22]}" for k, v in list(res_map.items())[:6])
            last_scan_line = f"\n🔎 <b>آخرین اسکن ({st_info.get('time')}):</b>\n<code>{esc(sample_res)}</code>\n"

        text = (
            f"🎯 <b>استراتژی [{s.id}]: {esc(s.name)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"📌 وضعیت اسکنر: <b>{'🟢 فعال' if s.active else '⏸ متوقف'}</b>\n"
            f"📈 جهت مجاز: <code>{DIR_FA.get(s.direction, s.direction)}</code>\n"
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(s.timeframes)}</code>\n"
            f"🔄 چرخه اسکن: هر <code>{s.cycle_minutes}</code> دقیقه\n"
            f"📊 ابزارها: <code>{esc(inds_str)}</code>\n"
            f"🎯 نمادها: <code>{esc(syms_str)}</code>\n"
            f"🛑 حد ضرر (SL): <i>{esc(s.sl_rule)}</i>\n"
            f"🎯 حد سود (TP): <i>{esc(s.tp_rule)}</i>\n\n"
            f"📋 <b>اصول و قواعد استراتژی:</b>\n{rules_txt}\n"
            f"{last_scan_line}"
        )
        toggle_txt = "⏸ توقف اسکن" if s.active else "▶️ فعال‌سازی اسکن"
        next_dir = "short" if s.direction == "long" else ("both" if s.direction == "short" else "long")
        markup = kb([
            [(toggle_txt, f"st:toggle:{s.id}"), ("⚡️ اسکن فوری نمادها", f"st:scan:{s.id}")],
            [("🔬 تست زنده روی تک‌نماد", f"st:diag:{s.id}"), ("🧪 بک‌تست هوشمند", f"bt:strat:{s.id}")],
            [(f"⏱ چرخه ({s.cycle_minutes}m)", f"st:cycle:{s.id}"), (f"📈 جهت ({s.direction})", f"st:dir:{s.id}:{next_dir}")],
            [("🎯 نمادهای اسکن", f"st:syms:{s.id}"), ("✏️ ویرایش متن استراتژی", f"st:edit:{s.id}")],
            [("🗑 حذف استراتژی", f"st:del:{s.id}"), ("بازگشت 🔙", "m:strats")]
        ])
        self.reply(chat, mid, text, markup)

    def prompt_new(self, chat: str, mid: Optional[int]) -> None:
        self.state[chat] = {"action": "new_strategy"}
        text = (
            f"✨ <b>ثبت استراتژی جدید با هوش مصنوعی</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"استراتژی معاملاتی خود را به زبان ساده بنویسید تا هوش مصنوعی تایم‌فریم‌ها، قواعد ورود، حد ضرر و حد سود آن را استخراج کرده و نمادها را بر اساس آن اسکن کند:"
        )
        markup = kb([[("انصراف ❌", "m:menu")]])
        self.reply(chat, mid, text, markup)

    def process_new_strategy(self, chat: str, text: str) -> None:
        self.state.pop(chat, None)
        wait_msg = self.api.send(chat, "🧠 در حال آنالیز استراتژی با هوش مصنوعی...")
        try:
            next_id = StrategyRepo.next_id()
            strategy = self.app.parser.parse(text, next_id)
            self.state[chat] = {"draft": strategy}
            if wait_msg:
                self.api.call("deleteMessage", {"chat_id": chat, "message_id": wait_msg})
            self.show_draft(chat, None)
        except Exception as exc:
            log.error(f"[Bot] parse error: {exc}")
            self.api.send(chat, f"❌ خطا در پردازش استراتژی: <code>{esc(exc)}</code>")

    def process_edit_strategy(self, chat: str, sid: str, text: str) -> None:
        self.state.pop(chat, None)
        old_s = StrategyRepo.get(sid)
        if not old_s:
            return self.show_strategies(chat, None)
        wait_msg = self.api.send(chat, f"🧠 در حال بازنویسی قوانین استراتژی [{sid}] با هوش مصنوعی...")
        try:
            updated = self.app.parser.parse(text, sid)
            updated.symbols = old_s.symbols
            updated.active = old_s.active
            StrategyRepo.save(updated)
            if wait_msg:
                self.api.call("deleteMessage", {"chat_id": chat, "message_id": wait_msg})
            self.api.send(chat, f"✅ استراتژی <b>[{sid}] {esc(updated.name)}</b> بروزرسانی شد.")
            self.show_strategy(chat, None, sid)
        except Exception as exc:
            log.error(f"[Bot] edit strategy error: {exc}")
            self.api.send(chat, f"❌ خطا در ویرایش استراتژی: <code>{esc(exc)}</code>")

    def show_draft(self, chat: str, mid: Optional[int]) -> None:
        st = self.state.get(chat, {})
        draft: Optional[Strategy] = st.get("draft")
        if not draft:
            return self.show_menu(chat, mid)

        inds_str = ", ".join(indicator_label(i) for i in draft.indicators) if draft.indicators else "پرایس اکشن / SMC"
        syms_str = ", ".join(draft.symbols) if draft.symbols else "نمادهای سراسری"
        rules_txt = "\n".join(f"• {esc(r)}" for r in draft.rules[:10])
        text = (
            f"📝 <b>پیش‌نویس استراتژی [{draft.id}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🏷 نام: <code>{esc(draft.name)}</code>\n"
            f"📈 جهت: <code>{DIR_FA.get(draft.direction, draft.direction)}</code>\n"
            f"⏱ تایم‌فریم‌ها: <code>{', '.join(draft.timeframes)}</code>\n"
            f"🔄 چرخه اسکن: هر <code>{draft.cycle_minutes}</code> دقیقه\n"
            f"📊 ابزارها: <code>{esc(inds_str)}</code>\n"
            f"🎯 نمادها: <code>{esc(syms_str)}</code>\n"
            f"🛑 حد ضرر: <i>{esc(draft.sl_rule)}</i>\n"
            f"🎯 حد سود: <i>{esc(draft.tp_rule)}</i>\n\n"
            f"📋 <b>قواعد استخراج‌شده:</b>\n{rules_txt}"
        )
        next_dir = "short" if draft.direction == "long" else ("both" if draft.direction == "short" else "long")
        markup = kb([
            [("✅ تایید، ذخیره و شروع اسکن", "draft:save")],
            [(f"⏱ چرخه ({draft.cycle_minutes}m)", "st:cycle:draft"), (f"📈 جهت ({draft.direction})", f"draft:dir:{next_dir}")],
            [("🎯 تعیین نمادهای اختصاصی", "draft:syms")],
            [("انصراف ❌", "draft:discard")]
        ])
        self.reply(chat, mid, text, markup)

    def show_settings(self, chat: str, mid: Optional[int]) -> None:
        st = SETTINGS.all()
        auto_disc = bool(st.get("auto_discover_symbols"))
        disc_cnt = int(st.get("auto_discover_count") or 15)
        flex = str(st.get("ai_flexibility") or "adaptive").lower()
        flex_fa = {"adaptive": "🧠 پویا (تریدر واقعی)", "aggressive": "🔥 فرصت‌طلب (سیگنال بیشتر)", "conservative": "🛡 محافظه‌کار"}.get(flex, flex)
        univ = self.app.md.active_symbol_universe()
        text = (
            f"⚙️ <b>تنظیمات اسکنر و هوش مصنوعی {BOT_NAME}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🔹 رفتار هوش مصنوعی: <b>{flex_fa}</b>\n"
            f"🔹 حداقل نسبت R/R مجاز: <code>{st.get('min_rr')}</code>\n"
            f"🔹 حداقل وین‌ریت تخمینی هوش مصنوعی: <code>{st.get('min_confidence')}%</code>\n"
            f"🔹 کول‌داون سیگنال تکراری: <code>{st.get('signal_cooldown_minutes', 15)} دقیقه</code>\n"
            f"🔹 اهرم محاسبه بک‌تست: <code>{st.get('leverage')}x</code>\n"
            f"🔹 کشف خودکار نمادهای پرحجم: <code>{'فعال ✅ (' + str(disc_cnt) + ' نماد)' if auto_disc else 'غیرفعال (لیست دستی)'}</code>\n"
            f"🔹 ارسال سیگنال به مشترکین: <code>{'فعال' if st.get('broadcast_signals') else 'غیرفعال'}</code>\n"
            f"🔹 نمادهای فعلی ({len(univ)}): <code>{', '.join(univ[:20])}{'...' if len(univ) > 20 else ''}</code>"
        )
        markup = kb([
            [(f"🤖 حساسیت AI: {flex_fa}", "set:flex")],
            [(f"🎯 حداقل RR ({st.get('min_rr')})", "set:num:min_rr"),
             (f"🧠 اطمینان ({st.get('min_confidence')}%)", "set:num:min_confidence")],
            [(f"⏳ کول‌داون ({st.get('signal_cooldown_minutes', 15)}m)", "set:num:signal_cooldown_minutes"),
             (f"⚡️ اهرم بک‌تست ({st.get('leverage')}x)", "set:num:leverage")],
            [(f"🌐 کشف خودکار نمادها: {'روشن ✅' if auto_disc else 'خاموش ❌'}", "set:toggle:auto_discover_symbols"),
             (f"🔢 تعداد کشف ({disc_cnt})", "set:num:auto_discover_count")],
            [("🎯 ویرایش دستی نمادها", "set:syms"), ("🔄 بروزرسانی لیست از صرافی", "set:discover_syms")],
            [(f"پخش سیگنال‌ها: {'خاموش' if st.get('broadcast_signals') else 'روشن'}", "set:toggle:broadcast_signals")],
            [("بازگشت 🔙", "m:menu")]
        ])
        self.reply(chat, mid, text, markup)

    def show_users(self, chat: str, mid: Optional[int]) -> None:
        db = USERS_DB.load()
        subs = db.get("subscribers", {})
        pending = db.get("pending", {})
        text = (
            f"👥 <b>مدیریت مشترکین {BOT_NAME}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"مشترکین فعال دریافت سیگنال: <code>{len(subs)}</code> نفر\n"
            f"درخواست‌های در انتظار: <code>{len(pending)}</code> نفر\n\n"
        )
        buttons = []
        if pending:
            text += "<b>درخواست‌های در انتظار تایید:</b>\n"
            for u_id, u_info in list(pending.items())[:5]:
                text += f"▪️ {esc(u_info.get('name'))} ({esc(u_info.get('username'))}) - <code>{u_id}</code>\n"
                buttons.append([(f"✅ تایید {u_info.get('name', '')[:10]}", f"ua:{u_id}"), ("❌ رد", f"ud:{u_id}")])

        buttons.append([("بازگشت 🔙", "m:menu")])
        self.reply(chat, mid, text, kb(buttons))

    def show_logs(self, chat: str, mid: Optional[int]) -> None:
        lines = []
        if os.path.exists(LOG_FILE):
            try:
                with open(LOG_FILE, "r", encoding="utf-8", errors="replace") as f:
                    lines = [ln.strip() for ln in f.readlines() if ln.strip()][-25:]
            except Exception:
                pass

        snippet = "\n".join(lines) or "هنوز لاگی ثبت نشده است."
        if len(snippet) > 3000:
            snippet = snippet[-3000:]

        text = f"📜 <b>۲۵ لاگ اخیر سرور ({BOT_NAME}):</b>\n<pre>{esc(snippet)}</pre>"
        markup = kb([
            [("📥 دانلود فایل کامل لاگ", "logs:download"), ("🔄 بروزرسانی", "m:logs")],
            [("بازگشت 🔙", "m:menu")]
        ])
        self.reply(chat, mid, text, markup)


HELP_TEXT = """📖 <b>راهنمای دستورات ربات CROS v2:</b>

/menu یا /start - نمایش منوی اصلی
/status - وضعیت لحظه‌ای اسکنر
/signals - نمایش ۱۰ سیگنال اخیر
/new - ثبت استراتژی جدید با هوش مصنوعی
/backtest [S1] [SOL] [7] [8] - اجرای بک‌تست هوشمند
/scan [id] - اجرای فوری اسکن بازار
/help - راهنمای دستورات"""


class App:
    def __init__(self):
        self.md = MarketData(Config.DATA_EXCHANGES)
        self.ai = AIClient()
        self.parser = StrategyParser(self.ai)
        self.se = SignalEngine(self.ai)
        self.backtester = BacktestEngine(self.md, self.se)
        self.api = TelegramAPI(Config.TELEGRAM_TOKEN)
        self.demo = DemoManager(DEMO_DB)
        self.bot = Bot(self.api, self)
        self.scanner = Scanner(self.md, self.se, on_signal=self.on_signal)
        self.stop_evt = threading.Event()
        self.scanner_thread: Optional[threading.Thread] = None
        self.bot_thread: Optional[threading.Thread] = None
        self.demo_thread: Optional[threading.Thread] = None

    def on_signal(self, sig: Signal, strat: Strategy) -> None:
        action = f"{'BUY' if sig.side == 'long' else 'SELL'}_{sig.entry_type.upper()}"
        tp1_str = fmt_price(sig.tps[0]) if len(sig.tps) > 0 else "N/A"
        tp2_str = fmt_price(sig.tps[1]) if len(sig.tps) > 1 else "N/A"
        tp3_str = fmt_price(sig.tps[2]) if len(sig.tps) > 2 else "N/A"

        msg = (
            f"✅ {esc(sig.symbol)}\n"
            f"🕒 {now_str()}\n\n"
            f"Symbol: {esc(sig.symbol)}/USDT\n"
            f"ACTION: {action}\n"
            f"ENTRY: {fmt_price(sig.entry)}\n"
            f"SL: {fmt_price(sig.sl)}\n"
            f"TP1: {tp1_str}\n"
            f"TP2: {tp2_str}\n"
            f"TP3: {tp3_str}\n"
            f"RR: {sig.rr:.2f}\n"
            f"WIN RATE: {sig.confidence}%\n"
            f"INVALIDATION: {esc(sig.invalidation)}\n"
            f"UNCONFIRMED: {esc(sig.unconfirmed)}"
        )
        # Always broadcast signal to group(s) and admins
        self.bot.broadcast(msg)

        # Silent and permanent execution on demo accounts (no chat messages)
        try:
            self.demo.on_signal(sig, strat)
        except Exception as exc:
            log.error(f"[Demo] on_signal execution error: {exc}\n{traceback.format_exc()}")

    def _demo_loop(self) -> None:
        log.info("[Demo] Monitor loop started")
        while not self.stop_evt.is_set():
            try:
                self.demo.monitor_tick(self.md)
            except Exception as exc:
                log.error(f"[Demo] monitor tick error: {exc}\n{traceback.format_exc()}")
            time.sleep(12)

    def start(self) -> None:
        log.info(f"Starting {BOT_NAME} (v{VERSION})...")
        self.scanner_thread = threading.Thread(target=self.scanner.loop, daemon=True, name="Scanner")
        self.bot_thread = threading.Thread(target=self.bot.loop, daemon=True, name="Bot")
        self.demo_thread = threading.Thread(target=self._demo_loop, daemon=True, name="DemoMonitor")

        self.scanner_thread.start()
        self.bot_thread.start()
        self.demo_thread.start()

        univ = self.md.active_symbol_universe()
        self.bot.to_admins(
            f"🚀 <b>ربات سیگنال‌دهی هوشمند {BOT_NAME} راه‌اندازی شد!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"🕒 زمان: <code>{now_str()}</code>\n"
            f"🎯 استراتژی‌های فعال: <code>{sum(1 for s in StrategyRepo.all() if s.active)}</code>\n"
            f"💎 نمادهای تحت اسکن: <code>{len(univ)} نماد ({', '.join(univ[:10])})</code>"
        )

    def stop(self) -> None:
        log.info(f"Stopping {BOT_NAME}...")
        self.stop_evt.set()
        self.scanner.stop_evt.set()
        self.bot.stop_evt.set()


def main() -> None:
    print("=" * 65)
    print(f"{BOT_NAME} (Version {VERSION}) - AI Dynamic Strategy & Signal Scanner")
    print("=" * 65)
    print(f"Tehran Time : {now_str()}")
    print(f"Admin ID(s) : {', '.join(Config.ADMIN_IDS) or 'None'}")
    print(f"AI Endpoint : {Config.AI_API_URL or 'None'}")
    print(f"AI Model    : {Config.AI_MODEL or 'None'}")
    print("=" * 65)

    if not Config.TELEGRAM_TOKEN:
        log.error("TELEGRAM_BOT_TOKEN is not set in .env! Exiting.")
        sys.exit(1)

    app = App()
    app.start()

    def handle_exit(sig, frame):
        print("\nShutting down cleanly...")
        app.stop()
        sys.exit(0)

    os_signal.signal(os_signal.SIGINT, handle_exit)
    os_signal.signal(os_signal.SIGTERM, handle_exit)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        handle_exit(None, None)


if __name__ == "__main__":
    main()
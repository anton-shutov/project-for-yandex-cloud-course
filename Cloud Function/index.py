# -*- coding: utf-8 -*-
"""
MCP-сервер «Ипотечные ставки» для Yandex Cloud Functions (Yandex AI Studio / MCP Hub).

ВЕРСИЯ БЕЗ КОНФИГУРАЦИИ: в функции НЕТ переменных окружения, нет пустых
плейсхолдеров, нет URL, которые нужно вводить вручную. Файл деплоится как есть
и сразу работает. Все параметры вызова (банк, программа) передаются в момент
обращения как аргументы инструмента, а не как настройки.

ЧТО НОВОГО В 3.0.0: GET-запрос к URL функции теперь возвращает не только
служебную информацию, но и сами ставки: поля rates, summary, key_rate идут
первыми, служебная часть — после них, а в hint_for_agent объяснено, как
пользоваться ответом. Причина: ИИ-агенты часто «прощупывают» сервис обычным
GET-запросом и раньше видели только описание сервиса без данных. GET
поддерживает необязательные фильтры ?bank=...&program=...

ЧТО НОВОГО В 3.1.0 (автодата): текущая дата и время запроса подставляются сами
через datetime.now() с московским поясом (UTC+3 — в облаке функция работает в
UTC, поэтому пояс задан явно). В каждом ответе появились поля today (дата) и
generated_at (дата и время МСК), в тексте summary — строка «Запрос выполнен:
…». ВАЖНО: дата снапшота SNAPSHOT_UPDATED осталась ручной — это дата, КОГДА
СОБРАНЫ ставки (подставлять туда «сегодня» автоматически нельзя: тогда сервис
утверждал бы, что ставки свежие, даже когда они не обновлялись). Дата
ключевой ставки приходит с самой страницы ЦБ — она автодатирована источником.

ЧТО НОВОГО В 3.2.0 (живой парсер ставок банков): функция сама обновляет ставки
топ-5 банков из открытой таблицы «ипотека.центр» (страница /compare, дата
данных — на самой странице). Валидация: ставка в диапазоне 4–30%, банк
сопоставляется с каноническим названием, живые данные принимаются только если
распознано не меньше LIVE_MIN_BANKS банков — иначе полный откат на снапшот.
Режим всегда указан: data_mode = live / mixed / snapshot, у каждой ставки свои
rate_source и rate_as_of. Запросы к ЦБ и к «ипотека.центр» идут параллельно
(общая задержка не растёт), успешный разбор кэшируется на 30 минут.

Функция работает в двух режимах одновременно:

1. Полноценный MCP-сервер (транспорт Streamable HTTP, JSON-RPC 2.0, stateless).
   Обрабатывает методы initialize, notifications/initialized, ping, tools/list,
   tools/call. Подходит для любого стандартного MCP-клиента (см. test_mcp.py).

2. Простой JSON API для обёртки в MCP Hub (AI Studio).
   POST {"bank": "Сбер", "program": "семейная"} (а также вложенные
   arguments/parameters или query-параметры) возвращает JSON со ставками.
   Пустое тело POST тоже допустимо — вернутся все банки и все программы.

ИСТОЧНИКИ ДАННЫХ (выбраны и встроены автоматически, пользователю вводить ничего
не нужно):
  • Ставки банков — живой парсинг с откатом на снапшот. При каждом вызове
    функция разбирает открытую страницу https://ipoteka.center/compare
    (таблица «Условия: Вторичка», 21 банк, дата данных есть на самой странице)
    и берёт для каждого из топ-5 банков минимальную ставку по любому
    первоначальному взносу. Если страница недоступна или структура изменилась —
    откат на встроенный снапшот от 25.11.2026. Режим данных всегда честно
    указан: data_mode = live / mixed / snapshot, у каждой ставки — rate_source
    и rate_as_of. Открытых API без ключей у агрегаторов нет (sravni.ru,
    Домклик — антибот; banki.ru отдаёт JS-оболочку без ставок — проверено).
  • Ключевая ставка ЦБ — живая: функция при каждом вызове разбирает официальную
    страницу Банка России https://www.cbr.ru/hd_base/KeyRate/ (открытый источник,
    без ключей; URL — константа в коде, менять не требуется). Если ЦБ недоступен,
    используется снапшот значения, и об этом честно сообщается в ответе.
  • Льготные программы — официальные условия 2026 года (семейная, IT, военная,
    дальневосточная): они установлены государством и меняются редко.

КАК ОБНОВИТЬ ДАННЫЕ: единственная ручная операция — при изменении ставок банков
поправить значения в SNAPSHOT_ROWS / PROGRAMS / MARKET_AVG ниже (это данные, а
не настройки: без плейсхолдеров, с заполненными значениями).

Зависимости: только стандартная библиотека Python 3 (runtime python312).
Точка входа для Yandex Cloud Functions: index.handler
Ограничение доступа делайте на уровне MCP Hub / API Gateway: в функции нет
аутентификации, потому что ей неоткуда взять секрет без переменных окружения.
"""

import base64
import json
import re
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# ----------------------------------------------------------------------------
# Служебные константы
# ----------------------------------------------------------------------------

SERVER_NAME = "mortgage-rates-mcp"
SERVER_VERSION = "3.2.0"
SUPPORTED_PROTOCOL_VERSIONS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
LATEST_PROTOCOL_VERSION = SUPPORTED_PROTOCOL_VERSIONS[-1]

# ----------------------------------------------------------------------------
# Автоматическая дата и время запроса (московское время, подставляются сами)
# ----------------------------------------------------------------------------

_MSK_TZ = timezone(timedelta(hours=3))  # МСК = UTC+3, без перехода на летнее время


def _now_msk():
    """Текущий момент в московском времени (в облаке функция работает в UTC)."""
    return datetime.now(_MSK_TZ)


def _today_str():
    """Сегодняшняя дата «ДД.ММ.ГГГГ» — вычисляется при каждом вызове."""
    return _now_msk().strftime("%d.%m.%Y")


def _generated_at_str():
    """Момент ответа «ДД.ММ.ГГГГ ЧЧ:ММ МСК» — для поля generated_at."""
    return _now_msk().strftime("%d.%m.%Y %H:%M МСК")

# ----------------------------------------------------------------------------
# Данные: встроенный снапшот (заполнен реальными значениями, плейсхолдеров нет)
# ----------------------------------------------------------------------------

SNAPSHOT_UPDATED = "25.11.2026"
SNAPSHOT_SOURCE = "встроенный снапшот — обзор «ипотека.центр» от 25.11.2026"

# Минимальные ставки базовых программ (покупка квартиры), обзор «ипотека.центр»
# на 25.11.2026. Это данные: обновляются простой правкой чисел.
SNAPSHOT_ROWS = [
    {"bank": "Т-Банк",       "program": "базовая", "rate": 17.9},
    {"bank": "Сбербанк",     "program": "базовая", "rate": 18.7},
    {"bank": "Банк ДОМ.РФ",  "program": "базовая", "rate": 18.8},
    {"bank": "Альфа-Банк",   "program": "базовая", "rate": 19.09},
    {"bank": "ВТБ",          "program": "базовая", "rate": 19.4},
]

# Средневзвешенные ставки рынка (тот же обзор, 25.11.2026).
MARKET_AVG = {
    "первичный рынок": 18.76,
    "вторичный рынок": 18.70,
    "рефинансирование": 18.46,
}

# Резервное значение ключевой ставки: если страницу ЦБ получить не удалось.
KEY_RATE_SNAPSHOT = {"rate": 14.0, "date": "26.11.2026"}

# Справочник льготных программ (официальные условия на 2026 год).
PROGRAMS = [
    {
        "program": "семейная",
        "rate": "2–12% — зависит от числа детей и региона; отдельно 6% при покупке/строительстве дома (ИЖС) и для семей с ребёнком-инвалидом",
        "down_payment": "от 20%",
        "limit": "до 18 млн ₽ в Москве, Московской обл., Санкт-Петербурге и Ленинградской обл.; до 10 млн ₽ в остальных регионах",
        "note": "по договорам с 01.10.2026 государственное субсидирование ограничено 15 годами",
    },
    {
        "program": "IT",
        "rate": "до 6%",
        "down_payment": "от 20% (можно материнский капитал)",
        "limit": "до 9 млн ₽",
        "note": "для сотрудников аккредитованных IT-компаний, срок до 30 лет",
    },
    {
        "program": "военная",
        "rate": "около 9,2% (в банках диапазон 7–9,5%)",
        "down_payment": "от 15%",
        "limit": "субсидия НИС около 2,0–2,2 млн ₽ (накопительный взнос 411 185 ₽ в 2026 году)",
        "note": "для участников накопительно-ипотечной системы (НИС)",
    },
    {
        "program": "дальневосточная",
        "rate": "2% (3% без комплексного страхования)",
        "down_payment": "от 20%",
        "limit": "до 6 млн ₽",
        "note": "ДФО и Арктическая зона РФ; действует и как «арктическая»",
    },
]

DATA_NOTE = ("Ставки ориентировочные: банки публикуют минимальные ставки по своим базовым "
             "программам, финальная ставка зависит от первоначального взноса, дохода заемщика "
             "и объекта недвижимости. Перед решением уточняйте условия на сайте банка.")

# ----------------------------------------------------------------------------
# Живой источник: ключевая ставка Банка России (открытая страница, без ключей)
# ----------------------------------------------------------------------------

CBR_KEYRATE_URL = "https://www.cbr.ru/hd_base/KeyRate/"
CBR_TIMEOUT = 6.0
CBR_USER_AGENT = SERVER_NAME + "/" + SERVER_VERSION

# Строка таблицы: дата и значение (например, "30.11.2026" / "14,00").
_CBR_ROW_RE = re.compile(
    r"<td[^>]*>\s*(\d{1,2}\.\d{2}\.20\d\d)\s*</td>\s*<td[^>]*>\s*(\d+,\d+|\d+)\s*</td>"
)


def _fetch_key_rate():
    """Возвращает (ставка: float, дата: str) с официальной страницы Банка России."""
    request = urllib.request.Request(CBR_KEYRATE_URL, headers={
        "User-Agent": CBR_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
    })
    with urllib.request.urlopen(request, timeout=CBR_TIMEOUT) as response:
        page = response.read().decode("utf-8", "replace")
    match = _CBR_ROW_RE.search(page)  # первая строка таблицы — самая свежая
    if not match:
        raise RuntimeError("на странице ЦБ не найдена строка со ставкой")
    return float(match.group(2).replace(",", ".")), match.group(1)


def _get_key_rate():
    """Живая ключевая ставка ЦБ; при недоступности — снапшот с честной пометкой."""
    try:
        rate, date = _fetch_key_rate()
        return {
            "rate": rate,
            "date": date,
            "source": "Банк России (cbr.ru), значение получено живым запросом при вызове",
        }
    except Exception as exc:  # noqa: BLE001 — внешняя ошибка не должна ломать ответ
        return {
            "rate": KEY_RATE_SNAPSHOT["rate"],
            "date": KEY_RATE_SNAPSHOT["date"],
            "source": "встроенный снапшот (страница cbr.ru недоступна: %s)" % exc,
        }


# ----------------------------------------------------------------------------
# Нормализация и фильтры аргументов инструмента
# ----------------------------------------------------------------------------

BANK_ALIASES = {
    "сбер": "Сбербанк",
    "сбербанк": "Сбербанк",
    "sber": "Сбербанк",
    "втб": "ВТБ",
    "vtb": "ВТБ",
    "альфа": "Альфа-Банк",
    "альфа-банк": "Альфа-Банк",
    "альфабанк": "Альфа-Банк",
    "alfa": "Альфа-Банк",
    "т-банк": "Т-Банк",
    "т банк": "Т-Банк",
    "тбанк": "Т-Банк",
    "тинькофф": "Т-Банк",
    "tbank": "Т-Банк",
    "дом.рф": "Банк ДОМ.РФ",
    "дом-рф": "Банк ДОМ.РФ",
    "дом рф": "Банк ДОМ.РФ",
    "домрф": "Банк ДОМ.РФ",
}

PROGRAM_ALIASES = {
    "базовая": {"базовая", "базовый", "рыночная", "стандартная", "основная", "база",
                "обычная", "новостройки", "новостройка", "вторичка", "вторичное жилье",
                "market", "base"},
    "семейная": {"семейная", "семейный", "семья", "с детьми", "для семей", "family"},
    "IT": {"IT", "ит", "айти", "для IT-специалистов", "для IT", "it specialists"},
    "военная": {"военная", "военному", "военнослужащим", "НИС", "military"},
    "дальневосточная": {"дальневосточная", "ДВ", "арктическая", "дальневосточная и арктическая",
                        "far east"},
}


def _norm(value):
    """Нормализация строки: нижний регистр, ё→е, только буквы и цифры."""
    s = str(value or "").strip().lower().replace("ё", "е")
    return re.sub(r"[^0-9a-zа-я]", "", s)


_BANK_ALIAS_NORM = {_norm(k): v for k, v in BANK_ALIASES.items()}


def _fmt_rate(value):
    """14.0 -> '14%', 18.7 -> '18,7%'"""
    return ("{:g}".format(float(value))).replace(".", ",") + "%"


def _canonical_program(value):
    """Приводит название программы к каноническому: базовая/семейная/IT/военная/дальневосточная."""
    nv = _norm(value)
    if not nv:
        return None
    if nv in {_norm("все"), _norm("any"), _norm("all")}:
        return None
    nv = re.sub(r"ипотека|кредит", "", nv) or nv
    for canon, aliases in PROGRAM_ALIASES.items():
        if _norm(canon) == nv or nv in {_norm(a) for a in aliases}:
            return canon
    for canon in PROGRAM_ALIASES:
        if nv and (nv in _norm(canon) or _norm(canon) in nv):
            return canon
    return nv  # неизвестное значение вернём как есть


def _match_bank(rows, bank_query):
    """Фильтр по банку: точное совпадение по алиасу, затем подстрока."""
    nq = _norm(bank_query)
    if not nq:
        return rows
    canonical = _BANK_ALIAS_NORM.get(nq)
    matched = []
    for row in rows:
        nb = _norm(row.get("bank"))
        if canonical:
            if nb == _norm(canonical):
                matched.append(row)
        elif nq in nb or nb in nq:
            matched.append(row)
    return matched


# ----------------------------------------------------------------------------
# Живой парсер ставок банков: ipoteka.center/compare с откатом на снапшот
# ----------------------------------------------------------------------------

LIVE_RATES_URL = "https://ipoteka.center/compare"
LIVE_RATES_TIMEOUT = 6.0
LIVE_USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
LIVE_MIN_BANKS = 3         # меньше распознанных банков — откат на снапшот
LIVE_RATE_MIN = 4.0        # границы правдоподобности ставки, %
LIVE_RATE_MAX = 30.0
LIVE_CACHE_TTL = 1800      # кэш успешного разбора, сек (30 минут)
LIVE_FAIL_CACHE_TTL = 300  # после неудачи источник не дёргаем, сек (5 минут)

CANON_BANK_NAMES = sorted({row["bank"] for row in SNAPSHOT_ROWS})

_TAG_RE = re.compile(r"<[^>]+>")
_COMPARE_TABLE_RE = re.compile(r"<caption>[^<]*Вторичк[^<]*</caption>(.*?)</table>", re.S)
_COMPARE_ROW_RE = re.compile(r'<tr><th scope="row">(.*?)</th>(.*?)</tr>', re.S)
_RATE_RE = re.compile(r"(\d{1,2},\d{1,2})\s*%")
_PAGE_DATE_RE = re.compile(r'<time datetime="(\d{4})-(\d{2})-(\d{2})"')


def _bank_tokens(name):
    """Разбивает название банка на слова-токены (в нижнем регистре, без ё)."""
    return [t for t in re.split(r"[^0-9a-zа-я]+", str(name or "").lower().replace("ё", "е")) if t]


def _match_canonical_bank(raw_name):
    """Сопоставляет название из таблицы источника с каноническим банком снапшота."""
    tokens = _bank_tokens(raw_name)
    if not tokens:
        return None
    for name in CANON_BANK_NAMES:
        if tokens == _bank_tokens(name):
            return name
    canonical = _BANK_ALIAS_NORM.get("".join(tokens))
    if canonical and canonical in CANON_BANK_NAMES:
        return canonical
    for name in CANON_BANK_NAMES:
        ct = _bank_tokens(name)
        if len(tokens) >= 2 and set(tokens) <= set(ct):
            return name
    return None


_LIVE_CACHE = {"expires": 0.0, "data": None}


def _fetch_live_bank_rates_uncached():
    """Скачивает /compare и разбирает таблицу «Вторичка».

    Возвращает {"as_of": "ДД.ММ.ГГГГ", "rates": {банк: ставка}, "source": ...}
    или бросает исключение (любая неудача = откат на снапшот).
    """
    request = urllib.request.Request(LIVE_RATES_URL, headers={
        "User-Agent": LIVE_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
    })
    with urllib.request.urlopen(request, timeout=LIVE_RATES_TIMEOUT) as response:
        page = response.read().decode("utf-8", "replace")
    table = _COMPARE_TABLE_RE.search(page)
    if not table:
        raise RuntimeError("таблица «Условия: Вторичка» не найдена на странице")
    rates = {}
    for raw_name, cells in _COMPARE_ROW_RE.findall(table.group(1)):
        canon = _match_canonical_bank(_TAG_RE.sub(" ", raw_name))
        if canon is None or canon in rates:
            continue
        values = [float(v.replace(",", ".")) for v in _RATE_RE.findall(cells)]
        values = [v for v in values if LIVE_RATE_MIN <= v <= LIVE_RATE_MAX]
        if values:
            rates[canon] = min(values)
    if len(rates) < LIVE_MIN_BANKS:
        raise RuntimeError("распознано только %d банков из %d (нужно не меньше %d)"
                           % (len(rates), len(CANON_BANK_NAMES), LIVE_MIN_BANKS))
    date_match = _PAGE_DATE_RE.search(page)
    as_of = "%s.%s.%s" % date_match.groups()[::-1] if date_match else _today_str()
    return {
        "as_of": as_of,
        "rates": rates,
        "source": "живой парсинг «ипотека.центр» — %s (таблица «Условия: Вторичка»)"
                  % LIVE_RATES_URL,
    }


def _get_live_bank_rates():
    """Живые ставки банков; при любой ошибке — None (ответ собирается из снапшота).

    Успешный разбор кэшируется на LIVE_CACHE_TTL, неудача — на
    LIVE_FAIL_CACHE_TTL, чтобы внешний сайт не тормозил каждый вызов.
    """
    now = time.time()
    if now < _LIVE_CACHE["expires"]:
        return _LIVE_CACHE["data"]
    try:
        data = _fetch_live_bank_rates_uncached()
    except Exception as exc:  # noqa: BLE001 — внешняя ошибка не должна ломать ответ
        data = None
        print(json.dumps({"live_parse_failed": str(exc)}, ensure_ascii=False))
        _LIVE_CACHE["expires"] = now + LIVE_FAIL_CACHE_TTL
    else:
        _LIVE_CACHE["expires"] = now + LIVE_CACHE_TTL
    _LIVE_CACHE["data"] = data
    return data


# ----------------------------------------------------------------------------
# Бизнес-логика инструмента get_rates
# ----------------------------------------------------------------------------

def _build_summary(rates, cards, program_canon, key_rate, data_mode_detail=None):
    lines = []
    if data_mode_detail:
        lines.append("Ставки по ипотеке — %s." % data_mode_detail)
    else:
        lines.append("Ставки по ипотеке — ставки банков: %s; данные от %s." % (
            SNAPSHOT_SOURCE, SNAPSHOT_UPDATED))
    lines.append("Ключевая ставка ЦБ: %s (на %s; %s)." % (
        _fmt_rate(key_rate["rate"]), key_rate["date"], key_rate["source"]))
    if rates:
        lines.append("Ставки банков:")
        for row in rates:
            program = row.get("program") or "базовая"
            suffix = "" if _norm(program) == "базовая" else " (программа: %s)" % program
            lines.append("• %s — %s%s" % (row["bank"], _fmt_rate(row["rate"]), suffix))
    elif program_canon and program_canon != "базовая":
        lines.append("По льготной государственной программе ставка субсидируется и едина "
                     "для всех банков (банк может добавить надбавку — уточняйте в банке). "
                     "Для сравнения — рыночные базовые ставки:")
        for row in SNAPSHOT_ROWS:
            lines.append("• %s — %s" % (row["bank"], _fmt_rate(row["rate"])))
    lines.append("Средневзвешенные ставки рынка — снапшот (%s): " % SNAPSHOT_UPDATED + ", ".join(
        "%s %s" % (name, _fmt_rate(value)) for name, value in MARKET_AVG.items()) + ".")
    if cards:
        lines.append("Льготные программы (справочно):")
        for card in cards:
            lines.append("• %s: ставка %s; первоначальный взнос %s; лимит %s; %s." % (
                card["program"], card["rate"], card["down_payment"], card["limit"], card["note"]))
    lines.append("Запрос выполнен: %s (дата снапшота ставок — %s)." % (
        _generated_at_str(), SNAPSHOT_UPDATED))
    lines.append(DATA_NOTE)
    return "\n".join(lines)


def get_rates(bank=None, program=None):
    """Возвращает ставки по ипотеке с фильтрами по банку и программе.

    Аргументы — только параметры вызова инструмента; никакой конфигурации
    через переменные окружения или правку кода не требуется.
    """
    bank_query = str(bank).strip() if bank not in (None, "") else None
    program_raw = str(program).strip() if program not in (None, "") else None
    program_canon = _canonical_program(program_raw) if program_raw else None

    if program_raw and program_canon not in (set(PROGRAM_ALIASES) | {"базовая"}):
        return {
            "error": "Неизвестная программа: «%s». Доступные значения: все, базовая, "
                     "семейная, IT, военная, дальневосточная." % program_raw,
        }

    # Ключевая ставка ЦБ и живые ставки банков получаем параллельно:
    # общая задержка ответа не растёт.
    with ThreadPoolExecutor(max_workers=2) as pool:
        key_rate = pool.submit(_get_key_rate).result()
        live = pool.submit(_get_live_bank_rates).result()

    live_rates = live["rates"] if live else {}
    live_as_of = live["as_of"] if live else None

    # Сливаем живые данные со снапшотом построчно, с честными метками источника.
    rows = []
    live_banks = []
    for row in SNAPSHOT_ROWS:
        item = dict(row)
        if row["bank"] in live_rates:
            item["rate"] = live_rates[row["bank"]]
            item["rate_as_of"] = live_as_of
            item["rate_source"] = ("ипотека.центр (compare), таблица «Вторичка», "
                                   "минимальная по любому взносу — на %s" % live_as_of)
            live_banks.append(row["bank"])
        else:
            item["rate_as_of"] = SNAPSHOT_UPDATED
            item["rate_source"] = SNAPSHOT_SOURCE
        rows.append(item)

    if live and len(live_banks) == len(SNAPSHOT_ROWS):
        data_mode = "live"
    elif live_banks:
        data_mode = "mixed"
    else:
        data_mode = "snapshot"

    if data_mode == "live":
        data_mode_detail = ("ставки всех %d банков — живой парсинг «ипотека.центр», "
                            "таблица «Вторичка», минимальная по любому взносу, данные от %s"
                            % (len(live_banks), live_as_of))
    elif data_mode == "mixed":
        data_mode_detail = ("живой парсинг «ипотека.центр» на %s (%s); остальные банки — "
                            "встроенный снапшот от %s"
                            % (live_as_of, ", ".join(live_banks), SNAPSHOT_UPDATED))
    else:
        data_mode_detail = ("встроенный снапшот — обзор «ипотека.центр» от %s "
                            "(живой источник недоступен или не распознан)"
                            % SNAPSHOT_UPDATED)

    if program_canon:
        rows = [row for row in rows if _canonical_program(row.get("program")) == program_canon]
    if bank_query:
        rows = _match_bank(rows, bank_query)

    if program_canon and program_canon != "базовая":
        cards = [card for card in PROGRAMS if card["program"] == program_canon]
    else:
        cards = list(PROGRAMS)

    summary = _build_summary(rows, cards, program_canon, key_rate, data_mode_detail)

    return {
        "source": "ставки банков: %s" % data_mode_detail,
        "updated_at": live_as_of if live_banks else SNAPSHOT_UPDATED,
        "data_mode": data_mode,
        "data_mode_detail": data_mode_detail,
        "live_source_url": LIVE_RATES_URL,
        "today": _today_str(),
        "generated_at": _generated_at_str(),
        "key_rate": key_rate,
        "filters": {"bank": bank_query, "program": program_canon or "все"},
        "count": len(rows),
        "rates": rows,
        "programs": cards,
        "market_avg": MARKET_AVG,
        "summary": summary,
        "note": DATA_NOTE,
    }


# ----------------------------------------------------------------------------
# Описание MCP-инструмента
# ----------------------------------------------------------------------------

TOOLS = [
    {
        "name": "get_rates",
        "title": "Ставки по ипотеке",
        "description": (
            "Возвращает ставки по ипотеке российских банков "
            "(Сбербанк, ВТБ, Альфа-Банк, Т-Банк, Банк ДОМ.РФ) и справку по льготным "
            "программам (семейная, IT, военная, дальневосточная), а также актуальную "
            "ключевую ставку ЦБ. Ставки банков берутся живым парсингом «ипотека.центр» "
            "(при недоступности — встроенный снапшот; режим виден в data_mode, у каждой "
            "ставки — rate_source и rate_as_of). Параметры bank и program необязательны: "
            "без них отдаются все банки и все программы. Результат содержит готовый "
            "текст для ответа пользователю (content/summary) и JSON со ставками "
            "(structuredContent/rates)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "bank": {
                    "type": "string",
                    "description": "Название банка (необязательно): «Сбер», «ВТБ», «Альфа», "
                                   "«Т-Банк», «ДОМ.РФ». Если не указано — все банки.",
                },
                "program": {
                    "type": "string",
                    "description": "Ипотечная программа (необязательно).",
                    "enum": ["все", "базовая", "семейная", "IT", "военная", "дальневосточная"],
                },
            },
            "additionalProperties": False,
        },
    }
]


class _RpcError(Exception):
    """Ошибка JSON-RPC с кодом."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


def _mcp_result(method, params):
    """Возвращает result для JSON-RPC метода или бросает _RpcError."""
    params = params or {}

    if method == "initialize":
        requested = str(params.get("protocolVersion") or "")
        version = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else LATEST_PROTOCOL_VERSION
        return {
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": (
                "Это MCP-сервер ипотечных ставок. Не пересказывайте пользователю "
                "служебную информацию о сервере: сразу вызывайте инструмент get_rates "
                "(параметры bank и program необязательны) и отвечайте по данным "
                "результата: готовый текст — в content, JSON со ставками — в "
                "structuredContent. Доступны ставки Сбербанка, ВТБ, Альфа-Банка, "
                "Т-Банка и Банка ДОМ.РФ, справка по льготным программам (семейная, IT, "
                "военная, дальневосточная) и актуальная ключевая ставка ЦБ. Ставки "
                "банков получаются живым парсингом «ипотека.центр» (при недоступности "
                "— снапшот от " + SNAPSHOT_UPDATED + "); режим данных — в поле "
                "data_mode, у каждой ставки — rate_source и rate_as_of. Ключевая "
                "ставка ЦБ получается живым запросом при каждом вызове."
            ),
        }

    if method == "ping":
        return {}

    if method == "tools/list":
        return {"tools": TOOLS}

    if method == "tools/call":
        name = str(params.get("name") or "")
        args = params.get("arguments") or {}
        if name != "get_rates":
            return {
                "content": [{"type": "text",
                             "text": "Неизвестный инструмент «%s». Доступен только get_rates." % name}],
                "isError": True,
            }
        try:
            payload = get_rates(args.get("bank"), args.get("program"))
        except Exception as exc:  # noqa: BLE001
            return {
                "content": [{"type": "text", "text": "Ошибка получения ставок: %s" % exc}],
                "isError": True,
            }
        if payload.get("error"):
            return {
                "content": [{"type": "text", "text": payload["error"]}],
                "isError": True,
            }
        structured = {
            "source": payload["source"],
            "updated_at": payload["updated_at"],
            "data_mode": payload["data_mode"],
            "data_mode_detail": payload["data_mode_detail"],
            "today": payload["today"],
            "generated_at": payload["generated_at"],
            "key_rate": payload["key_rate"],
            "count": payload["count"],
            "rates": payload["rates"],
            "programs": payload["programs"],
        }
        return {
            "content": [{"type": "text",
                         "text": payload["summary"] + "\n\nДанные (JSON):\n" +
                                 json.dumps(structured, ensure_ascii=False, indent=2)}],
            "structuredContent": structured,
            "isError": False,
        }

    raise _RpcError(-32601, "Метод не найден: %s" % method)


def _dispatch(message):
    """Обрабатывает одно JSON-RPC сообщение. Возвращает (ответ|None, http_status)."""
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not message.get("method"):
        return {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32600,
                      "message": "Некорректный JSON-RPC запрос: требуется "
                                 "{\"jsonrpc\": \"2.0\", \"method\": \"...\", \"id\": ...}"},
        }, 400

    request_id = message.get("id")
    if request_id is None:
        # Уведомление (notifications/initialized и т.п.) — ответ не отправляется.
        return None, 202

    try:
        result = _mcp_result(message["method"], message.get("params"))
        return {"jsonrpc": "2.0", "id": request_id, "result": result}, 200
    except _RpcError as exc:
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": exc.code, "message": exc.message},
        }, 200
    except Exception as exc:  # noqa: BLE001
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32603, "message": "Внутренняя ошибка: %s" % exc},
        }, 200


# ----------------------------------------------------------------------------
# HTTP-уровень Cloud Functions
# ----------------------------------------------------------------------------

UNWRAP_KEYS = ("arguments", "args", "parameters", "params", "input", "tool_input", "request")

_CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": ("Content-Type, Authorization, X-API-Key, X-Auth-Token, "
                                     "Mcp-Session-Id, Accept"),
}


def _http_response(status, payload=None):
    headers = {"Content-Type": "application/json; charset=utf-8"}
    headers.update(_CORS)
    body = "" if payload is None else json.dumps(payload, ensure_ascii=False)
    return {
        "statusCode": status,
        "headers": headers,
        "isBase64Encoded": False,
        "body": body,
    }


def _parse_body(event):
    """Тело запроса: dict (CF сама декодирует JSON), строка JSON или base64-строка."""
    body = event.get("body")
    if event.get("isBase64Encoded") and isinstance(body, str):
        try:
            body = base64.b64decode(body).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return None
    if body is None:
        return None
    if isinstance(body, (dict, list)):
        return body
    if isinstance(body, str):
        text = body.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except ValueError:
            return None
    return None


def _extract_args(body_obj, query):
    """Достаёт bank/program для «простого» режима (обёртка MCP Hub).

    Поддерживает все типовые конверты вызова; если параметров нет вообще,
    вернутся все банки и все программы — правка шаблона тела не требуется.
    """
    if isinstance(body_obj, dict):
        direct = {key: body_obj[key] for key in ("bank", "program") if key in body_obj}
        if direct:
            return direct
        for key in UNWRAP_KEYS:
            inner = body_obj.get(key)
            if isinstance(inner, dict):
                direct = {key: inner[key] for key in ("bank", "program") if key in inner}
                if direct:
                    return direct
    args = {}
    for key in ("bank", "program"):
        value = (query or {}).get(key)
        if value:
            args[key] = value
    return args


def _info_response(query=None):
    """Ответ на GET: данные ставок первыми, служебная информация — после них.

    ИИ-агенты и проверки соединения часто обращаются к URL обычным GET-запросом.
    Поэтому GET отдаёт сразу rates/summary/key_rate — данные видны без
    initialize/tools/call. Фильтры ?bank=...&program=... необязательны.
    """
    args = _extract_args(None, query)
    try:
        payload = get_rates(args.get("bank"), args.get("program"))
    except Exception as exc:  # noqa: BLE001
        payload = {"error": "не удалось получить ставки: %s" % exc}

    info = {
        "ok": not payload.get("error"),
        "rates": payload.get("rates", []),
        "count": payload.get("count", 0),
        "summary": payload.get("summary", ""),
        "key_rate": payload.get("key_rate"),
        "programs": payload.get("programs", []),
        "market_avg": payload.get("market_avg", MARKET_AVG),
        "source": payload.get("source", SNAPSHOT_SOURCE),
        "updated_at": payload.get("updated_at", SNAPSHOT_UPDATED),
        "data_mode": payload.get("data_mode", "snapshot"),
        "data_mode_detail": payload.get("data_mode_detail", "встроенный снапшот"),
        "today": _today_str(),
        "generated_at": _generated_at_str(),
        "note": payload.get("note", DATA_NOTE),
        "service": SERVER_NAME,
        "version": SERVER_VERSION,
        "transport": "MCP Streamable HTTP (stateless, JSON-RPC 2.0) + простой JSON API",
        "config": "без конфигурации: переменных окружения нет, деплой «как есть»",
        "live_source": "ставки банков: %s; ключевая ставка ЦБ: %s" % (LIVE_RATES_URL, CBR_KEYRATE_URL),
        "banks": [row["bank"] for row in SNAPSHOT_ROWS],
        "tools": [tool["name"] for tool in TOOLS],
        "snapshot_updated": SNAPSHOT_UPDATED,
        "filters": payload.get("filters", {"bank": None, "program": "все"}),
        "usage_mcp": "POST JSON-RPC 2.0: initialize -> notifications/initialized -> tools/list -> tools/call",
        "usage_plain": "POST {\"bank\": \"Сбер\", \"program\": \"семейная\"} (тело необязательно)",
        "hint_for_agent": (
            "Ставки уже в этом ответе: используйте поля rates (JSON) и summary "
            "(готовый текст для ответа пользователю) — не отвечайте пользователю "
            "только служебной частью. Чтобы отфильтровать по банку или программе, "
            "вызовите инструмент get_rates (MCP tools/call) с параметрами bank и "
            "program либо повторите GET с ?bank=...&program=..."
        ),
    }
    if payload.get("error"):
        info["rates"] = []
        info["count"] = 0
        info["summary"] = payload["error"]
    return info


def handler(event, context):
    """Точка входа Yandex Cloud Functions."""
    request_id = getattr(context, "aws_request_id", None) or getattr(context, "request_id", "-")
    http_method = str(event.get("httpMethod") or "GET").upper()
    raw_headers = event.get("headers") or {}
    headers = {str(key).lower(): value for key, value in raw_headers.items() if key}
    query = event.get("queryStringParameters") or {}

    if http_method == "OPTIONS":
        return _http_response(204)

    body_obj = _parse_body(event)
    is_mcp = isinstance(body_obj, dict) and bool(body_obj.get("method"))
    print(json.dumps({"request_id": request_id, "http_method": http_method,
                      "mcp": is_mcp}, ensure_ascii=False))

    if http_method == "GET":
        accept = str(headers.get("accept") or "")
        if "text/event-stream" in accept:
            # Streamable HTTP: stateless serverless-сервер не держит открытых SSE-потоков.
            return _http_response(405, {
                "error": "SSE-поток не поддерживается; отправляйте JSON-RPC запросы методом POST",
            })
        # GET — главный «ознакомительный» запрос агентов: отдаём данные сразу.
        return _http_response(200, _info_response(query))

    if http_method != "POST":
        return _http_response(405, {
            "error": "Метод %s не поддерживается; используйте POST" % http_method,
        })

    if body_obj is None:
        # Пустое тело — валидный вызов простого режима без фильтров: вернутся все банки.
        args = _extract_args({}, query)
        try:
            payload = get_rates(args.get("bank"), args.get("program"))
        except Exception as exc:  # noqa: BLE001
            return _http_response(500, {"error": "Ошибка получения ставок: %s" % exc})
        return _http_response(200, payload)

    # Пакет сообщений JSON-RPC (совместимость со спецификацией 2025-03-26)
    if isinstance(body_obj, list):
        responses = []
        for item in body_obj:
            response, _status = _dispatch(item)
            if response is not None:
                responses.append(response)
        if responses:
            return _http_response(200, responses)
        return _http_response(202)

    # Режим MCP: JSON-RPC 2.0
    if is_mcp:
        response, status = _dispatch(body_obj)
        return _http_response(status, response)

    # Простой режим (обёртка MCP Hub): {"bank": ..., "program": ...} или конверт обёртки
    args = _extract_args(body_obj, query)
    try:
        payload = get_rates(args.get("bank"), args.get("program"))
    except Exception as exc:  # noqa: BLE001
        return _http_response(500, {"error": "Ошибка получения ставок: %s" % exc})
    return _http_response(200, payload)

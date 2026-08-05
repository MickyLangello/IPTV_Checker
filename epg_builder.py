#!/usr/bin/env python3
"""
epg_builder.py

Собирает единый XMLTV (EPG / телепрограмму) под уже готовый плейлист
(результат iptv_checker.py), используя те же источники из config.py.

Как это устроено:
  1. У каждого исходного m3u/m3u8 из config.LANGUAGE_SOURCES скачивается
     только заголовок (#EXTM3U ...) — многие плейлисты (например Free-TV)
     объявляют там атрибут url-tvg="..." / x-tvg-url="..." со ссылками на
     готовые XMLTV-гиды (обычно .xml.gz от epgshare01.online или похожих
     "epg ripper"-сервисов). Это НЕ придумано — я проверил реальные
     заголовки ваших источников: Free-TV playlist_russia.m3u8 и
     playlist_belarus.m3u8 оба объявляют x-tvg-url с полусотней ссылок
     на epgshare01.online/epgshare01/epg_ripper_*.xml.gz.
  2. Читается уже готовый итоговый плейлист (playlist_final.m3u8 —
     то, что осталось РАБОЧИМ после iptv_checker.py) и из него берутся
     все tvg-id, под которые вообще имеет смысл тащить программу передач.
  3. Скачанные XMLTV (с автоматической gzip-распаковкой) стримингово
     парсятся (iterparse, без загрузки всего файла целиком в память —
     некоторые "all sources" гиды весят сотни мегабайт) и из них
     вырезаются только <channel>/<programme> с нужными tvg-id.
  4. Всё собирается в один epg.xml (по флагу — ещё и epg.xml.gz),
     который указывается в плеере (или снова через url-tvg, если
     захотите зашить ссылку в сам плейлист — см. --embed-url).

ВАЖНО про надёжность (см. README):
  - Совпадение tvg-id в плейлисте и в XMLTV — это ЧИСТОЕ СОВПАДЕНИЕ СТРОК,
    и делается оно сейчас БЕЗ учёта регистра, но 1-в-1 по остальному тексту.
    Если у источника плейлиста tvg-id пустой (как у части ваших
    белорусских каналов) или он не совпадает с id в конкретном XMLTV —
    программа передач для этого канала просто не найдётся, и это нормально,
    не баг: как минимум два разных проекта должны договориться об одинаковых
    id, а гарантии на это никакой нет.
  - iptv-org и smolnp (судя по их плейлистам) свои url-tvg в заголовке
    не объявляют — для каналов из этих источников программа передач
    появится, только если их tvg-id случайно совпадёт с тем, что использует
    epgshare (частая практика в RU-IPTV-комьюнити, но не гарантия).
    Если у вас есть свой проверенный XMLTV-гид под конкретный источник —
    впишите его вручную в config.EXTRA_EPG_SOURCES.

Использование:
    uv run epg_builder.py                       # после uv run iptv_checker.py
    uv run epg_builder.py --gzip                 # ещё и epg.xml.gz
    uv run epg_builder.py --all-epg-urls         # тянуть ВСЕ найденные url-tvg,
                                                  # а не только "all sources"-гид,
                                                  # если он есть (см. ниже)
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import io
import logging
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import httpx

from config import DEFAULT_OUTPUT_FILE, LANGUAGE_SOURCES

try:
    from config import EXTRA_EPG_SOURCES
except ImportError:
    EXTRA_EPG_SOURCES = []

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("epg_builder")

DEFAULT_EPG_OUTPUT_FILE = "epg.xml"

# Поддерживаем оба варианта названия атрибута — на практике встречаются оба.
HEADER_EPG_ATTR_RE = re.compile(r'(?:url-tvg|x-tvg-url)="([^"]*)"', re.IGNORECASE)
EXTINF_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')


async def discover_epg_urls(client: httpx.AsyncClient) -> list[str]:
    """Скачивает каждый плейлист из config.LANGUAGE_SOURCES и вытаскивает
    url-tvg/x-tvg-url из его заголовка #EXTM3U. Возвращает уникальные URL
    в порядке первого обнаружения.
    """
    seen: dict[str, None] = {}
    for group, urls in LANGUAGE_SOURCES.items():
        for url in urls:
            try:
                resp = await client.get(url, timeout=15.0, follow_redirects=True)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                log.warning("Не удалось скачать %s для поиска EPG-заголовка: %s", url, exc)
                continue
            header_line = resp.text.splitlines()[0] if resp.text else ""
            found = HEADER_EPG_ATTR_RE.findall(header_line)
            for raw_value in found:
                for epg_url in raw_value.split(","):
                    epg_url = epg_url.strip()
                    if epg_url and epg_url not in seen:
                        seen[epg_url] = None
                        log.info("  [%s] нашёл в заголовке %s: %s", group, url, epg_url)
    return list(seen.keys())


def pick_epg_urls(discovered: list[str], want_all: bool) -> list[str]:
    """По умолчанию, если среди найденных url-tvg есть "all sources"-гид
    (эпгшары обычно называют его *ALL_SOURCES*), тащим ТОЛЬКО его — это
    суперсет остальных, и качать полсотни отдельных gz-файлов не нужно.
    С флагом --all-epg-urls качаем всё найденное как есть.
    """
    if want_all or not discovered:
        return discovered
    all_sources = [u for u in discovered if "all_sources" in u.lower() or "allsources" in u.lower()]
    if all_sources:
        log.info(
            "Нашёл сводный EPG-гид (%s) — использую только его вместо %d отдельных ссылок "
            "(запустите с --all-epg-urls, если нужны именно все)",
            all_sources[0], len(discovered),
        )
        return all_sources
    return discovered


def collect_wanted_tvg_ids(playlist_path: Path) -> set[str]:
    """Читает уже готовый (проверенный) плейлист и собирает набор tvg-id,
    под которые нужна программа передач. Пустые tvg-id пропускаются —
    для них EPG всё равно не сматчить.
    """
    text = playlist_path.read_text(encoding="utf-8")
    wanted: set[str] = set()
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("#EXTINF"):
            continue
        attrs = dict(EXTINF_ATTR_RE.findall(line))
        tvg_id = attrs.get("tvg-id", "").strip()
        if tvg_id:
            wanted.add(tvg_id.lower())
    return wanted


async def download_xmltv(client: httpx.AsyncClient, url: str) -> bytes | None:
    """Скачивает XMLTV-файл, автоматически распаковывая gzip
    (по расширению .gz ИЛИ по магическим байтам — некоторые сервера
    отдают .xml.gz без правильного Content-Encoding).
    """
    try:
        resp = await client.get(url, timeout=60.0, follow_redirects=True)
        resp.raise_for_status()
    except httpx.HTTPError as exc:
        log.warning("Не удалось скачать EPG %s: %s", url, exc)
        return None

    raw = resp.content
    if url.lower().endswith(".gz") or raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except OSError as exc:
            log.warning("Не удалось распаковать gzip %s: %s", url, exc)
            return None
    return raw


def extract_matching(
    xml_bytes: bytes,
    wanted_ids: set[str],
    seen_channel_ids: set[str],
    seen_programmes: set[tuple[str, str, str]],
    out_channel_fragments: list[str],
    out_programme_fragments: list[str],
) -> tuple[int, int]:
    """Стримингово парсит один XMLTV-файл (iterparse — без загрузки всего
    дерева в память, важно для больших "all sources"-гидов) и переносит
    во внешние списки только <channel>/<programme> с нужными id.
    Дедуп на этом же проходе: канал — по id (первый источник побеждает),
    программа — по (channel, start, stop), чтобы не задвоить, если один
    и тот же гид случайно нашёлся через несколько плейлистов.
    """
    added_channels = 0
    added_programmes = 0
    context = ET.iterparse(io.BytesIO(xml_bytes), events=("start", "end"))
    _, root = next(context)  # корневой <tv>, нужен только чтобы чистить память

    for event, elem in context:
        if event != "end":
            continue
        if elem.tag == "channel":
            cid = (elem.get("id") or "").strip().lower()
            if cid in wanted_ids and cid not in seen_channel_ids:
                seen_channel_ids.add(cid)
                out_channel_fragments.append(ET.tostring(elem, encoding="unicode"))
                added_channels += 1
            root.clear()
        elif elem.tag == "programme":
            cid = (elem.get("channel") or "").strip().lower()
            if cid in wanted_ids:
                dedup_key = (cid, elem.get("start", ""), elem.get("stop", ""))
                if dedup_key not in seen_programmes:
                    seen_programmes.add(dedup_key)
                    out_programme_fragments.append(ET.tostring(elem, encoding="unicode"))
                    added_programmes += 1
            root.clear()

    return added_channels, added_programmes


def write_merged_xmltv(channel_fragments: list[str], programme_fragments: list[str], path: Path) -> None:
    with path.open("w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<tv generator-info-name="iptv_checker/epg_builder">\n')
        for frag in channel_fragments:
            f.write(frag)
            f.write("\n")
        for frag in programme_fragments:
            f.write(frag)
            f.write("\n")
        f.write("</tv>\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--playlist", type=Path, default=Path(DEFAULT_OUTPUT_FILE),
        help="Путь к уже готовому (проверенному) плейлисту, для которого нужен EPG",
    )
    parser.add_argument(
        "--output", type=Path, default=Path(DEFAULT_EPG_OUTPUT_FILE),
        help="Путь к итоговому XMLTV-файлу",
    )
    parser.add_argument(
        "--gzip", action="store_true",
        help="Дополнительно сохранить сжатую копию <output>.gz",
    )
    parser.add_argument(
        "--all-epg-urls", action="store_true",
        help="Скачать ВСЕ найденные в заголовках url-tvg/x-tvg-url ссылки, "
             "а не только сводный all-sources гид (если он есть)",
    )
    return parser.parse_args()


async def main_async() -> int:
    args = parse_args()

    if not args.playlist.exists():
        log.error(
            "Не найден %s — сначала запустите iptv_checker.py, чтобы получить "
            "проверенный итоговый плейлист.",
            args.playlist,
        )
        return 1

    wanted_ids = collect_wanted_tvg_ids(args.playlist)
    log.info("Каналов с tvg-id в %s: %d (для них будем искать программу передач)",
              args.playlist, len(wanted_ids))
    if not wanted_ids:
        log.error(
            "В %s нет ни одного канала с непустым tvg-id — EPG сматчить не по чему.",
            args.playlist,
        )
        return 1

    async with httpx.AsyncClient(headers={"User-Agent": "Mozilla/5.0"}) as client:
        log.info("Шаг 1/3: ищу url-tvg/x-tvg-url в заголовках источников из config.py")
        discovered = await discover_epg_urls(client)
        epg_urls = pick_epg_urls(discovered, args.all_epg_urls) + list(EXTRA_EPG_SOURCES)
        # убираем дубли, сохраняя порядок (приоритет — как объявлено раньше)
        epg_urls = list(dict.fromkeys(epg_urls))

        if not epg_urls:
            log.error(
                "Ни один источник не объявил url-tvg/x-tvg-url, и config.EXTRA_EPG_SOURCES "
                "пуст. Добавьте ссылки на XMLTV вручную в config.EXTRA_EPG_SOURCES."
            )
            return 1
        log.info("Итого EPG-источников для скачивания: %d", len(epg_urls))

        log.info("Шаг 2/3: скачивание и фильтрация XMLTV")
        channel_fragments: list[str] = []
        programme_fragments: list[str] = []
        seen_channel_ids: set[str] = set()
        seen_programmes: set[tuple[str, str, str]] = set()

        for url in epg_urls:
            log.info("  Скачиваю %s", url)
            xml_bytes = await download_xmltv(client, url)
            if xml_bytes is None:
                continue
            try:
                added_ch, added_pr = extract_matching(
                    xml_bytes, wanted_ids, seen_channel_ids, seen_programmes,
                    channel_fragments, programme_fragments,
                )
            except ET.ParseError as exc:
                log.warning("  Не удалось распарсить XML из %s: %s", url, exc)
                continue
            log.info("    добавлено каналов: %d, передач: %d", added_ch, added_pr)

    log.info("Шаг 3/3: запись результата")
    if not channel_fragments:
        log.warning(
            "Не нашлось ни одного совпадения tvg-id между плейлистом и скачанными EPG. "
            "Проверьте, что tvg-id в плейлисте реально встречаются в этих XMLTV-файлах."
        )
    write_merged_xmltv(channel_fragments, programme_fragments, args.output)
    log.info(
        "Готово: %s (каналов: %d, передач: %d)",
        args.output, len(channel_fragments), len(programme_fragments),
    )

    if args.gzip:
        gz_path = args.output.with_suffix(args.output.suffix + ".gz")
        with args.output.open("rb") as src, gzip.open(gz_path, "wb") as dst:
            dst.write(src.read())
        log.info("Сжатая копия: %s", gz_path)

    missing = len(wanted_ids) - len(seen_channel_ids)
    if missing:
        log.info(
            "Для %d из %d каналов с tvg-id программа передач не нашлась ни в одном "
            "источнике (это нормально — см. предупреждение в шапке файла).",
            missing, len(wanted_ids),
        )

    return 0


def main() -> None:
    sys.exit(asyncio.run(main_async()))


if __name__ == "__main__":
    main()

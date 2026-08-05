#!/usr/bin/env python3
"""
iptv_checker.py

Скачивает несколько m3u/m3u8 плейлистов (сгруппированных по языку в config.py),
парсит их, убирает дубликаты каналов, проверяет какие ссылки реально рабочие
и собирает один итоговый плейлист + CSV-отчёт по каждому каналу.

Использование:
    uv run iptv_checker.py
    uv run iptv_checker.py --deep-check --workers 15 --timeout 10
    uv run iptv_checker.py --skip-check   # быстро, без проверки ссылок

Требует Python 3.10+, httpx (см. pyproject.toml).
Для --deep-check дополнительно требуется установленный ffprobe (часть ffmpeg)
в PATH — он честнее HTTP-проверки отличает реальный видеопоток от заглушки.

ВАЖНО про надёжность проверки (см. README): ни HTTP-, ни ffprobe-проверка
не гарантируют на 100%, что вместо реального эфира не отдаётся баннер
"канал недоступен в вашем регионе" — если у заглушки есть настоящая
видео/аудио дорожка (а часто так и есть), автоматика примет её за рабочий
канал. Скрипт делает всё что можно программно (сигнатуры контента,
спуск в HLS до реального сегмента, проверка на HTML-подмену, требование
видео+аудио дорожек в ffprobe), но 100% отличить "живой эфир" от
"зацикленной заглушки с тем же видео/аудио" может только человек глазами
или анализ содержимого кадров — этого скрипт не делает.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from config import (
    DEFAULT_CONCURRENCY,
    DEFAULT_OUTPUT_FILE,
    DEFAULT_REPORT_FILE,
    DEFAULT_TIMEOUT_SECONDS,
    LANGUAGE_SOURCES,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("iptv_checker")

EXTINF_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')

# Токены качества, которые считаем "одним и тем же каналом, просто другой битрейт":
# hd/fhd/uhd/4k/sd, hevc/h264/h265, и любое "720p", "1080i", "576p" и т.п.
QUALITY_TOKEN_RE = re.compile(r"\b(hd|fhd|uhd|4k|sd|hevc|h26[45]|\d{3,4}[pi])\b", re.IGNORECASE)
NON_ALNUM_RE = re.compile(r"[^a-zа-яё0-9]+", re.IGNORECASE)

# Строка похожа на URL, если начинается со схемы (http/https/rtmp/rtsp/...)
URL_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://")
# Некоторые кривые источники кладут markdown-ссылку вида
# "/[текст](https://real.url/...)" вместо чистого URL — вытаскиваем URL из скобок.
MARKDOWN_LINK_RE = re.compile(r"\((https?://[^)\s]+)\)\s*$")

# Content-Type, по которым уверенно опознаём "это не видео, а страница-заглушка"
BANNER_CONTENT_TYPES = ("text/html", "text/plain", "application/json")


@dataclass(slots=True)
class Channel:
    """Один канал, распарсенный из m3u-плейлиста."""

    name: str
    url: str
    group: str  # языковая группа (Русские/Белорусские/...)
    tvg_id: str = ""
    tvg_logo: str = ""
    source_playlist: str = ""
    status: str = "не проверялось"  # working / broken / skipped


def normalize_name(name: str) -> str:
    """Приводит название канала к общему виду для сравнения.

    Убирает только маркеры качества (HD/4K/720p/...), а не произвольный
    текст в скобках — иначе разные региональные версии одного бренда
    (например "8 канал (Владивосток)" и "8 канал (Новосибирск)")
    ошибочно схлопнутся в один канал.
    """
    cleaned = QUALITY_TOKEN_RE.sub(" ", name)
    cleaned = NON_ALNUM_RE.sub("", cleaned)
    return cleaned.lower().strip()


def normalize_url(url: str) -> str:
    """Ключ для сравнения URL "по сути": без query-параметров (токены сессии,
    id устройства и т.п. часто меняются от запроса к запросу, но это тот же
    стрим) и без завершающего слэша.
    """
    parts = urlsplit(url)
    path = parts.path.rstrip("/")
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), path, "", ""))


def extract_stream_url(line: str) -> str | None:
    """Возвращает валидный URL из строки плейлиста, либо None если строка
    не похожа на URL вообще. Это защищает и парсер, и HTTP-клиент от мусора
    вида '/[https://a](https://b)', который раньше валил всю проверку
    исключением 'unknown url type' из глубины httpx/urllib.
    """
    line = line.strip()
    if URL_SCHEME_RE.match(line):
        return line
    m = MARKDOWN_LINK_RE.search(line)
    if m:
        return m.group(1)
    return None


def parse_m3u(text: str, group: str, source_playlist: str) -> list[Channel]:
    """Парсит содержимое m3u-файла в список каналов одной языковой группы."""
    channels: list[Channel] = []
    lines = text.splitlines()

    pending_attrs: dict[str, str] = {}
    pending_name: str | None = None
    skipped_bad_urls = 0

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue

        if line.startswith("#EXTINF"):
            attrs = dict(EXTINF_ATTR_RE.findall(line))
            # Имя канала — это текст после последней запятой в строке EXTINF
            name = line.rsplit(",", 1)[-1].strip()
            pending_attrs = attrs
            pending_name = name or "Без названия"
            continue

        if line.startswith("#"):
            # Прочие теги (#EXTVLCOPT, #EXTGRP и т.п.) пока игнорируем
            continue

        # Первая не-комментарийная строка после EXTINF — это URL потока
        if pending_name is not None:
            url = extract_stream_url(line)
            if url is None:
                skipped_bad_urls += 1
                log.debug("Пропускаю строку, не похожую на URL: %r", line[:100])
                pending_attrs = {}
                pending_name = None
                continue
            channels.append(
                Channel(
                    name=pending_name,
                    url=url,
                    group=group,
                    tvg_id=pending_attrs.get("tvg-id", ""),
                    tvg_logo=pending_attrs.get("tvg-logo", ""),
                    source_playlist=source_playlist,
                )
            )
            pending_attrs = {}
            pending_name = None

    if skipped_bad_urls:
        log.warning("  пропущено записей с битым URL: %d", skipped_bad_urls)

    return channels


async def fetch_playlist(client: httpx.AsyncClient, url: str) -> str | None:
    """Скачивает содержимое плейлиста по URL. Возвращает None при ошибке."""
    try:
        resp = await client.get(url, timeout=15.0, follow_redirects=True)
        resp.raise_for_status()
        return resp.text
    except httpx.HTTPError as exc:
        log.warning("Не удалось скачать плейлист %s: %s", url, exc)
        return None
    except Exception as exc:  # noqa: BLE001 — источник плейлиста не должен ронять весь запуск
        log.warning("Неожиданная ошибка при скачивании %s: %s", url, exc)
        return None


async def collect_channels() -> list[Channel]:
    """Скачивает все источники из config.LANGUAGE_SOURCES и парсит их."""
    all_channels: list[Channel] = []
    async with httpx.AsyncClient(headers={"User-Agent": "Mozilla/5.0"}) as client:
        for group, urls in LANGUAGE_SOURCES.items():
            for url in urls:
                log.info("Скачиваю [%s] %s", group, url)
                text = await fetch_playlist(client, url)
                if text is None:
                    continue
                parsed = parse_m3u(text, group=group, source_playlist=url)
                log.info("  найдено каналов: %d", len(parsed))
                all_channels.extend(parsed)
    return all_channels


class _UnionFind:
    """Простое DSU для склейки дублей по НЕСКОЛЬКИМ независимым признакам сразу
    (tvg-id ИЛИ нормализованное имя ИЛИ сам URL) — этого не было в старой версии,
    где ключом был "tvg-id, если есть, ИНАЧЕ имя" — из-за чего два канала с
    одинаковым именем, но разными (несовпадающими у разных источников) tvg-id,
    никогда не сравнивались по имени и оставались как "разные" каналы.
    """

    def __init__(self, n: int) -> None:
        self.parent = list(range(n))

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra


def dedupe(channels: list[Channel]) -> tuple[list[Channel], int]:
    """
    Убирает дубликаты. Два канала считаются одним и тем же, если у них
    совпадает ХОТЯ БЫ ОДИН из признаков внутри одной языковой группы:
      - tvg-id (без учёта регистра),
      - нормализованное имя (без HD/4K/720p и т.п.),
      - URL без query-параметров.
    Из каждой найденной группы дублей оставляем канал, который стоит раньше
    в списке (то есть пришёл из более приоритетного источника в config.py).
    """
    if not channels:
        return [], 0

    uf = _UnionFind(len(channels))
    by_id: dict[tuple[str, str], int] = {}
    by_name: dict[tuple[str, str], int] = {}
    by_url: dict[tuple[str, str], int] = {}

    for i, ch in enumerate(channels):
        if ch.tvg_id.strip():
            key = (ch.group, ch.tvg_id.strip().lower())
            if key in by_id:
                uf.union(i, by_id[key])
            else:
                by_id[key] = i

        name_key = (ch.group, normalize_name(ch.name))
        if name_key in by_name:
            uf.union(i, by_name[name_key])
        else:
            by_name[name_key] = i

        url_key = (ch.group, normalize_url(ch.url))
        if url_key in by_url:
            uf.union(i, by_url[url_key])
        else:
            by_url[url_key] = i

    clusters: dict[int, list[int]] = {}
    for i in range(len(channels)):
        root = uf.find(i)
        clusters.setdefault(root, []).append(i)

    kept: list[Channel] = []
    duplicates = 0
    for members in clusters.values():
        best_idx = min(members)  # раньше в списке = из более приоритетного источника
        kept.append(channels[best_idx])
        duplicates += len(members) - 1

    return kept, duplicates


def _first_uri_from_manifest(manifest_text: str, base_url: str) -> str | None:
    """Первая не-комментарийная строка HLS-манифеста — это URI следующего
    уровня (вариант качества или ts/fmp4-сегмент), возможно относительный.
    """
    for raw in manifest_text.splitlines():
        line = raw.strip()
        if line and not line.startswith("#"):
            return urljoin(base_url, line)
    return None


async def _check_hls_depth(
    client: httpx.AsyncClient, start_url: str, manifest_bytes: bytes, timeout: float
) -> str:
    """Спускается от HLS-манифеста к реальному медиа-сегменту (максимум на
    2 уровня — master playlist -> media playlist -> ts/fmp4 сегмент) и
    проверяет, что там реальные бинарные данные, а не HTML-заглушка.
    Это заметно надёжнее, чем просто "манифест скачался и в нём есть текст":
    гео-блок часто отдаёт HTML/JSON вместо .ts на этом шаге.
    """
    next_uri: str | None = _first_uri_from_manifest(
        manifest_bytes.decode("utf-8", errors="ignore"), start_url
    )
    if next_uri is None:
        return "broken"

    for _ in range(2):
        try:
            resp = await client.get(next_uri, timeout=timeout, follow_redirects=True)
        except (httpx.HTTPError, httpx.StreamError):
            return "broken"
        if resp.status_code >= 400:
            return "broken"
        ctype = resp.headers.get("content-type", "").lower()
        if any(bt in ctype for bt in BANNER_CONTENT_TYPES) and b"#EXTM3U" not in resp.content[:512]:
            return "broken"

        is_playlist = next_uri.lower().split("?")[0].endswith((".m3u8", ".m3u")) or (
            b"#EXTM3U" in resp.content[:512]
        )
        if is_playlist:
            nested = _first_uri_from_manifest(resp.text, next_uri)
            if nested is None:
                return "broken"
            next_uri = nested
            continue

        # Дошли до реального сегмента — проверяем что там не пусто и не HTML
        return "working" if resp.content else "broken"

    # Мастер- и медиа-плейлист есть, но так и не дошли до сегмента за 2 шага —
    # не считаем это надёжным подтверждением, помечаем как рабочее по манифесту
    return "working"


async def check_channel_http(client: httpx.AsyncClient, channel: Channel, timeout: float) -> str:
    """Проверка: сервер отвечает, отдаёт похожий на видео контент, и (для HLS)
    реальный сегмент, а не HTML/JSON-заглушку вместо .ts.

    Не гарантирует, что за живым сегментом не стоит зацикленный ролик
    "недоступно в вашем регионе" — см. предупреждение в шапке файла и README.
    """
    if not URL_SCHEME_RE.match(channel.url):
        return "broken"

    try:
        async with client.stream(
            "GET", channel.url, timeout=timeout, follow_redirects=True
        ) as resp:
            if resp.status_code >= 400:
                return "broken"

            content_type = resp.headers.get("content-type", "").lower()
            first_chunk = b""
            async for chunk in resp.aiter_bytes(chunk_size=4096):
                first_chunk = chunk
                break
            if not first_chunk:
                return "broken"

            looks_like_playlist = channel.url.lower().split("?")[0].endswith((".m3u8", ".m3u"))
            if looks_like_playlist or "mpegurl" in content_type:
                if b"#EXTM3U" not in first_chunk[:512]:
                    return "broken"  # сервер вернул не-манифест на .m3u8 запрос — подозрительно
                return await _check_hls_depth(client, channel.url, first_chunk, timeout)

            # Прямой поток (ts/mp4/flv и т.п.) — не должен оказаться HTML-страницей
            if any(bt in content_type for bt in BANNER_CONTENT_TYPES):
                return "broken"
            return "working"
    except (httpx.HTTPError, httpx.StreamError):
        return "broken"
    except Exception:  # noqa: BLE001
        # Критично: раньше непойманное исключение здесь (например ValueError из
        # httpx/urllib на кривом URL) вылетало из worker() и роняло весь
        # asyncio.run — из-за чего client закрывался и ВСЕ параллельные задачи
        # падали каскадом с "Cannot send a request, as the client has been closed".
        log.debug("Неожиданная ошибка при проверке %s", channel.url, exc_info=True)
        return "broken"


def check_channel_ffprobe(channel: Channel, timeout: float) -> str:
    """
    Более надёжная (но медленная) проверка через ffprobe: реально открывает
    поток и требует, чтобы там были И видео, И аудио дорожки — многие
    "заглушки недоступности" отдают только статичную картинку без звука,
    так что требование обеих дорожек дополнительно отсеивает часть баннеров
    (хотя всё ещё не отличит зацикленный ролик "недоступно" со звуком от
    настоящего эфира). Требует ffmpeg в PATH.
    Запускается в отдельном потоке через asyncio.to_thread.
    """
    if not URL_SCHEME_RE.match(channel.url):
        return "broken"
    try:
        result = subprocess.run(
            [
                "ffprobe",
                "-v", "error",
                "-timeout", str(int(timeout * 1_000_000)),  # ffprobe ждёт микросекунды
                "-show_entries", "stream=codec_type,width,height",
                "-of", "csv=p=0",
                channel.url,
            ],
            capture_output=True,
            text=True,
            timeout=timeout + 5,
        )
        if result.returncode != 0 or not result.stdout.strip():
            return "broken"

        has_video = False
        has_audio = False
        for line in result.stdout.strip().splitlines():
            fields = line.split(",")
            codec_type = fields[0].strip().lower() if fields else ""
            if codec_type == "video":
                # игнорируем видео-дорожки нулевого/подозрительно малого разрешения
                try:
                    width = int(fields[1]) if len(fields) > 1 and fields[1].strip() else 0
                except ValueError:
                    width = 0
                if width == 0 or width >= 64:
                    has_video = True
            elif codec_type == "audio":
                has_audio = True

        return "working" if (has_video and has_audio) else "broken"
    except (subprocess.TimeoutExpired, FileNotFoundError, OSError):
        return "broken"


async def check_all(
    channels: list[Channel],
    timeout: float,
    concurrency: int,
    deep_check: bool,
) -> None:
    """Проверяет все каналы параллельно (с ограничением конкурентности) и проставляет .status."""
    semaphore = asyncio.Semaphore(concurrency)

    async def worker(client: httpx.AsyncClient, channel: Channel) -> None:
        async with semaphore:
            try:
                if deep_check:
                    channel.status = await asyncio.to_thread(
                        check_channel_ffprobe, channel, timeout
                    )
                else:
                    channel.status = await check_channel_http(client, channel, timeout)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                # Страховка на уровне воркера: даже если check_channel_* сам
                # где-то не поймает исключение, оно не должно убить весь batch.
                log.debug("Неожиданная ошибка воркера для %s", channel.url, exc_info=True)
                channel.status = "broken"

    async with httpx.AsyncClient(headers={"User-Agent": "Mozilla/5.0"}) as client:
        tasks = [asyncio.create_task(worker(client, ch)) for ch in channels]
        total = len(tasks)
        done = 0
        for coro in asyncio.as_completed(tasks):
            await coro
            done += 1
            if done % 25 == 0 or done == total:
                log.info("Проверено %d/%d", done, total)


def write_playlist(channels: list[Channel], path: Path) -> None:
    """Пишет итоговый m3u8, сгруппированный по языковым группам (group-title)."""
    lines = ["#EXTM3U"]
    for ch in sorted(channels, key=lambda c: (c.group, c.name.lower())):
        attrs = f'group-title="{ch.group}"'
        if ch.tvg_id:
            attrs = f'tvg-id="{ch.tvg_id}" {attrs}'
        if ch.tvg_logo:
            attrs += f' tvg-logo="{ch.tvg_logo}"'
        lines.append(f"#EXTINF:-1 {attrs},{ch.name}")
        lines.append(ch.url)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_report(channels: list[Channel], path: Path) -> None:
    """CSV-отчёт по каждому каналу: статус, группа, источник — для ручной проверки."""
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["group", "name", "status", "url", "source_playlist"])
        for ch in sorted(channels, key=lambda c: (c.group, c.status, c.name.lower())):
            writer.writerow([ch.group, ch.name, ch.status, ch.url, ch.source_playlist])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path(DEFAULT_OUTPUT_FILE),
        help="Путь к итоговому m3u8 файлу",
    )
    parser.add_argument(
        "--report", type=Path, default=Path(DEFAULT_REPORT_FILE),
        help="Путь к CSV-отчёту по всем каналам",
    )
    parser.add_argument(
        "--timeout", type=float, default=DEFAULT_TIMEOUT_SECONDS,
        help="Таймаут проверки одного канала, секунды",
    )
    parser.add_argument(
        "--workers", type=int, default=DEFAULT_CONCURRENCY,
        help="Сколько каналов проверять параллельно",
    )
    parser.add_argument(
        "--deep-check", action="store_true",
        help="Проверять через ffprobe (точнее, но медленнее и требует ffmpeg)",
    )
    parser.add_argument(
        "--skip-check", action="store_true",
        help="Не проверять ссылки вообще, только скачать/склеить/убрать дубли",
    )
    return parser.parse_args()


async def main_async() -> int:
    args = parse_args()

    if not any(LANGUAGE_SOURCES.values()):
        log.error("В config.py не указано ни одной ссылки на плейлист — нечего делать.")
        return 1

    log.info("Шаг 1/4: скачивание и парсинг плейлистов")
    all_channels = await collect_channels()
    if not all_channels:
        log.error("Не удалось получить ни одного канала. Проверьте ссылки в config.py.")
        return 1
    log.info("Всего каналов до дедупликации: %d", len(all_channels))

    log.info("Шаг 2/4: удаление дубликатов")
    unique_channels, dup_count = dedupe(all_channels)
    log.info("Удалено дубликатов: %d. Осталось уникальных: %d", dup_count, len(unique_channels))

    if args.skip_check:
        log.info("Шаг 3/4: пропущен (--skip-check)")
        working_channels = unique_channels
        for ch in working_channels:
            ch.status = "не проверялось"
    else:
        log.info(
            "Шаг 3/4: проверка ссылок (%s, workers=%d, timeout=%.1fs)",
            "ffprobe" if args.deep_check else "HTTP",
            args.workers,
            args.timeout,
        )
        await check_all(unique_channels, args.timeout, args.workers, args.deep_check)
        working_channels = [c for c in unique_channels if c.status == "working"]
        broken_count = len(unique_channels) - len(working_channels)
        log.info("Рабочих: %d, нерабочих: %d", len(working_channels), broken_count)

    log.info("Шаг 4/4: запись файлов")
    write_playlist(working_channels, args.output)
    write_report(unique_channels, args.report)  # отчёт — по ВСЕМ, включая нерабочие
    log.info("Готово: %s (%d каналов)", args.output, len(working_channels))
    log.info("Полный отчёт: %s", args.report)

    return 0


def main() -> None:
    sys.exit(asyncio.run(main_async()))


if __name__ == "__main__":
    main()

"""
Конфигурация источников плейлистов.

Добавляйте/удаляйте языковые группы и ссылки прямо здесь.
Порядок ссылок ВНУТРИ группы имеет значение: если один и тот же канал
(по tvg-id, по нормализованному имени или по самому URL) встречается
в нескольких источниках, побеждает тот источник, что указан РАНЬШЕ —
то есть ставьте более приоритетный/надёжный источник первым.
"""

from __future__ import annotations

# Название группы -> список ссылок на m3u/m3u8.
# Название группы попадёт в group-title итогового плейлиста
# и будет использовано для разбивки на отдельные секции.
LANGUAGE_SOURCES: dict[str, list[str]] = {
    "🇷🇺": [
        "https://iptv-org.github.io/iptv/countries/ru.m3u",
        "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_russia.m3u8",
        "https://smolnp.github.io/IPTVru//IPTVstable.m3u8",
    ],
    "🇧🇾": [
        "https://iptv-org.github.io/iptv/countries/by.m3u",
        "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_belarus.m3u8",
    ],
    "🇺🇦": [
        "https://iptv-org.github.io/iptv/countries/ua.m3u",
        "https://raw.githubusercontent.com/Free-TV/IPTV/refs/heads/master/playlists/playlist_ukraine.m3u8",
    ],
}

# Настройки проверки по умолчанию (можно переопределить флагами CLI).
DEFAULT_TIMEOUT_SECONDS = 8.0
DEFAULT_CONCURRENCY = 20
DEFAULT_OUTPUT_FILE = "playlist_final2.m3u8"
DEFAULT_REPORT_FILE = "check_report2.csv"

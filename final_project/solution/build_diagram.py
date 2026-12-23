from html import escape
from pathlib import Path

import cairosvg

ROOT = Path(__file__).resolve().parent
W, H = 1800, 1500
parts = [f'''<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">
<defs>
  <marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="5" orient="auto" markerUnits="userSpaceOnUse"><path d="M0,0 L9,5 L0,10 Z" fill="#50657f"/></marker>
</defs>
<style>
  text {{font-family: Arial, Helvetica, sans-serif; fill:#172b45;}}
  .edge {{fill:none;stroke:#50657f;stroke-width:2.5;stroke-linejoin:round;}}
</style>
<rect width="{W}" height="{H}" fill="#f7f9fc"/>
''']


def rect(x, y, w, h, fill='#ffffff', stroke='#cbd5e1', radius=16):
    parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{radius}" '
                 f'fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>')


def text(x, y, value, size=18, color='#172b45', weight=400):
    parts.append(f'<text x="{x}" y="{y}" font-size="{size}" style="fill:{color}" '
                 f'font-weight="{weight}">{escape(value)}</text>')


def lines(x, y, values, size=18, step=28, color='#405572'):
    for i, value in enumerate(values):
        text(x, y + step * i, value, size, color)


def edge(points):
    path = 'M' + ' L'.join(f'{x},{y}' for x, y in points)
    parts.append(f'<path class="edge" d="{path}"/>')
    x, y = points[-1]
    px, py = points[-2]
    length = ((x - px) ** 2 + (y - py) ** 2) ** 0.5
    dx, dy = (x - px) / length, (y - py) / length
    triangle = [(x, y), (x - 12 * dx + 5 * dy, y - 12 * dy - 5 * dx),
                (x - 12 * dx - 5 * dy, y - 12 * dy + 5 * dx)]
    coords = ' '.join(f'{a},{b}' for a, b in triangle)
    parts.append(f'<polygon points="{coords}" fill="#50657f"/>')


text(60, 64, 'Итоговый проект: DWH онлайн-кинотеатра', 38, weight=700)
text(60, 101, 'Сервисы, топики, таблицы и префиксы S3',
     20, '#52657e')

# Group backgrounds.
rect(60, 350, 500, 700, '#ecf5ff', '#b6d3f2', 22)
text(85, 389, 'ПОСТОЯННО · ОПЕРАТИВНЫЙ СЛОЙ', 19, '#225d98', 700)
rect(640, 555, 1100, 330, '#f1edff', '#d0c3ed', 22)
text(663, 593, 'ПО РАСПИСАНИЮ · AIRFLOW DAG cinema_dwh · SPARK local[2]', 20, '#624596', 700)

# Data routes. Drawn before cards so they never cover labels.
edge([(480, 205), (590, 205)])
edge([(860, 280), (860, 315), (35, 315), (35, 480), (85, 480)])
text(130, 306, 'только cinema.events', 16, '#52657e')
edge([(1000, 280), (1000, 350)])
text(1020, 321, 'оба топика · archive.py', 16, '#52657e')
edge([(1505, 280), (1505, 350)])
text(1525, 321, 'cinema.control catalogue', 16, '#52657e')
edge([(310, 540), (310, 580)])
edge([(310, 690), (310, 730)])
edge([(310, 840), (310, 880)])
edge([(1000, 510), (1000, 555)])
text(1020, 540, 'снимок архива', 16, '#52657e')
edge([(1000, 667), (1020, 667)])
edge([(1360, 667), (1380, 667)])
edge([(1550, 715), (1550, 750)])
edge([(1380, 797), (1360, 797)])
edge([(1020, 797), (1000, 797)])
edge([(830, 845), (830, 930)])
text(850, 910, 'вставка stage_* + запись commits', 16, '#52657e')
edge([(310, 1010), (310, 1135), (650, 1135), (650, 1170)])
edge([(1150, 1080), (1150, 1170)])
edge([(1575, 1080), (1575, 1170)])

# Sources.
rect(60, 145, 420, 135, '#ffffff')
text(82, 176, 'Источник · data/ и scripts/', 22, weight=700)
lines(82, 210, ['replay_kafka.py отправляет JSONL', 'события и изменения профилей'], 18, 27)

rect(590, 145, 540, 135, '#ffffff')
text(614, 179, 'Kafka 3.9.1 · kafka:9092', 23, weight=700)
lines(614, 216, ['cinema.events · cinema.profile_changes', 'Повторы и опоздания приходят из набора'], 18, 27)

rect(1270, 145, 470, 135, '#ffffff')
text(1293, 179, 'Каталог · catalogue.jsonl', 21, weight=700)
lines(1293, 216, ['Контент, категория, длительность', 'Версия фиксируется в S3'], 18, 27)

# Operational layer in ClickHouse.
CH = '#a6c6e9'
rect(85, 430, 450, 110, '#ffffff', CH)
text(107, 468, 'cinema.kafka_events', 22, '#225d98', 700)
lines(107, 500, ['Kafka Engine, группа cinema_clickhouse_v1', 'Ошибки разбора: kafka_handle_error_mode'], 17, 25)

rect(85, 580, 450, 110, '#ffffff', CH)
text(107, 618, 'cinema.ingest_views · MV', 22, '#225d98', 700)
lines(107, 650, ['Только корректные просмотры (view)', 'Приводит типы и время к UTC'], 17, 25)

rect(85, 730, 450, 110, '#ffffff', CH)
text(107, 768, 'cinema.live_events', 22, '#225d98', 700)
lines(107, 800, ['ReplacingMergeTree, повторы схлопываются', 'ORDER BY (минута, content_id, event_id)'], 17, 25)

rect(85, 880, 450, 130, '#ffffff', CH)
text(107, 918, 'cinema.live_minute · VIEW', 22, '#225d98', 700)
lines(107, 950, ['Дедупликация по event_id при чтении', 'Просмотры и секунды: минута + контент'], 17, 25)

# S3 archive.
rect(640, 350, 1100, 160, '#ecf8f2', '#afd6c1')
text(665, 389, 'MinIO (S3) · бакет cinema · полный архив и результаты расчётов', 24, '#286646', 700)
lines(665, 426, ['raw/<dataset>/<topic>/<partition>/…jsonl · исходные сообщения и метаданные Kafka',
                 'reference/<dataset>/ · каталог и current.json с хэшем версии',
                 'runs/<dataset>/<sha256(run_id)>/ · снимок, Parquet, SCD2, витрины, validated.json'], 18, 29)


def task(x, y, number, title, details):
    rect(x, y, 340, 95, '#ffffff', '#d0c3ed', 12)
    text(x + 15, y + 29, f'{number}. {title}', 19, '#56387f', 700)
    lines(x + 15, y + 56, details, 16, 23)


task(660, 620, 1, 'snapshot', ['Фиксирует объекты архива,', 'каталог и интервал run.json'])
task(1020, 620, 2, 'prepare', ['Схема, очистка, дедупликация', 'по event_id и change_id'])
task(1380, 620, 3, 'scd2', ['[valid_from, valid_to) по', 'пользователю, check_scd2'])
task(1380, 750, 4, 'marts', ['JOIN: просмотр + профиль + каталог', '4 витрины: минута, страна, топ, слова'])
task(1020, 750, 5, 'validate', ['Ключи, JOIN, итоги, RDD ↔ DataFrame', 'Пишет validated.json'])
task(660, 750, 6, 'publish', ['Проверка границы T, загрузка в stage_*', 'Затем commits и новая граница T'])

# Published batch tables.
rect(640, 930, 1100, 150, '#ffffff', '#c4b2e0')
text(665, 969, 'ClickHouse · пакетные таблицы и представления', 24, '#56387f', 700)
lines(665, 1007, ['stage_minute · stage_country_tier · stage_top_content · stage_search_words (+ метаполя)',
                  'commits (generation, days, new_t) → active_generation, watermark → history_minute, report_*'], 18, 30)

# Serving semantics.
rect(440, 1170, 900, 165, '#172b45', '#172b45', 20)
text(466, 1209, 'cinema.report_minute · общий отчёт', 23, '#ffffff', 700)
text(466, 1250, 'history_minute: minute < T   +   live_minute: minute ≥ T', 23, '#ffffff', 700)
lines(466, 1285, ['T = cinema.watermark: максимум new_t из commits, не раньше 2026-01-01.',
                  'Периоды не пересекаются, поэтому первая публикация не удваивает просмотры.'], 17, 27, '#d9e5f4')

rect(1410, 1170, 330, 165, '#ffffff', '#c4b2e0')
text(1430, 1209, 'Исторические отчёты', 21, '#56387f', 700)
lines(1430, 1250, ['report_country_tier', 'report_top_content', 'report_search_words'], 17, 28)

# Legend.
text(60, 1383, 'Оперативный слой, архив и пакетный слой работают независимо', 19,
     weight=700)

parts.append('</svg>')

target = ROOT / 'architecture.png'
cairosvg.svg2png(bytestring='\n'.join(parts).encode('utf-8'), write_to=str(target))
print(target)

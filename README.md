# Horde Alarm

Horde Alarm отслеживает доступность создания персонажей за Орду в WoW Forever EU PvP. Источник данных — [HordeOpen](https://hordeopen.com). Сервис читает [публичный API](https://hordeopen.com/api/status) и определяет открытие только по `rulesets["eu-pvp"].state == "open"`.

## Архитектура

Один worker Uvicorn запускает FastAPI. В lifespan работают последовательный опрос HordeOpen через один HTTPX-клиент и рассылка heartbeat. Снимок, предыдущий свежий статус и подписчики хранятся в памяти. После перезапуска первый успешный опрос формирует новый снимок. Docker Compose поднимает один контейнер в собственной bridge-сети с выходом в Интернет. Процесс работает от UID/GID 10001, слушает порт 8000, а хост публикует его на `127.0.0.1:8002`. HTTPS и WSS обслуживает существующий Caddy.

| Путь | Назначение |
| --- | --- |
| `horde_alarm/main.py` | Lifespan, настройки, Bearer-авторизация, REST и WebSocket |
| `horde_alarm/monitor.py` | Модели сообщений, проверка и свежесть данных, повторы запросов, события |
| `horde_alarm/healthcheck.py` | Авторизованная проверка API из контейнера |
| `Dockerfile`, `compose.yaml` | Сборка и запуск |
| `deploy/Caddyfile.fragment` | Виртуальный хост Horde Alarm |
| `tests/test_horde_alarm.py` | Тесты с замоканным источником |

## Запуск на VPS

Разместите файлы проекта в `/opt/horde-alarm`. При первом запуске создайте `.env` с правами 600.

```bash
cd /opt/horde-alarm
if [ ! -e .env ]; then
    (umask 077; python3 -c 'import secrets; print("HORDE_ALARM_TOKEN=" + secrets.token_urlsafe(48))' > .env)
fi
docker compose up -d --build --wait
docker compose ps
docker compose logs -f --tail=100 api
```

Остановка приложения — `docker compose stop` из `/opt/horde-alarm`. Запуск с текущим образом и настройками — `docker compose up -d --wait`. Docker хранит до трёх файлов логов размером до 10 МБ каждый.

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `HORDE_ALARM_TOKEN` | Обязательная | Общий секрет, минимум 32 символа |
| `POLL_INTERVAL_SECONDS` | `5` | Пауза между завершением запроса и началом следующего |
| `STALE_AFTER_SECONDS` | `60` | Максимальный возраст локальной успешной проверки и `generatedAt` источника |
| `MAX_WEBSOCKET_CONNECTIONS` | `32` | Максимум одновременных соединений |

После двух ошибок подряд пауза удваивается до 60 секунд или до заданного обычного интервала, если он больше. При HTTP 429 сервис ждёт как минимум время из корректного `Retry-After` в секундах или в формате HTTP-даты. После восстановления возвращается обычный интервал.

## REST API

Базовый адрес — `https://horde.xn--80aikacgjbfdk2duetd.xn--p1ai`. Все запросы требуют заголовок `Authorization: Bearer TOKEN`. Без корректного заголовка REST отвечает HTTP 401 с `WWW-Authenticate: Bearer`. Получить токен можно в приватной SSH-сессии командой `sed -n 's/^HORDE_ALARM_TOKEN=//p' /opt/horde-alarm/.env`.

`GET /health` отвечает HTTP 200, пока работает приложение. Доступность и свежесть HordeOpen передаются отдельными полями. Docker использует этот HTTP 200 для проверки приложения.

```json
{
  "status": "ok",
  "source_available": true,
  "stale": false,
  "source": "https://hordeopen.com"
}
```

`GET /status` отвечает HTTP 200 со следующим снимком.

```json
{
  "region": "EU",
  "realm_type": "PVP",
  "state": "locked",
  "state_changed_at": "2026-12-13T21:03:20.541000Z",
  "last_open": "2026-12-13T13:26:25.325000Z",
  "last_lock": "2026-12-13T21:03:20.541000Z",
  "generated_at": "2026-12-13T21:03:27.000000Z",
  "last_checked_at": "2026-12-13T21:03:30.431000Z",
  "source_available": true,
  "stale": false,
  "source": "https://hordeopen.com"
}
```

Временные метки приходят в ISO 8601 UTC с суффиксом `Z`. Все пять полей времени допускают `null`. `state_changed_at`, `last_open`, `last_lock` и `generated_at` соответствуют `at`, `lastOpen`, `lastLock` и `generatedAt` HordeOpen. `last_checked_at` — время получения последнего валидного ответа на VPS.

До первого валидного ответа `state` равен `unknown`, `source_available` — `false`, `stale` — `true`. После ошибки последний известный `state` и его временные метки сохраняются, а `source_available` становится `false`. `stale` становится `true` при ошибке, превышении возраста проверки или превышении возраста `generated_at`. При доступном источнике с устаревшим снимком возможны одновременно `source_available: true` и `stale: true`.

Пример запроса в Bash. Заголовок передаётся по stdin curl.

```bash
read -rsp 'Bearer token: ' TOKEN
printf '\n'
printf 'Authorization: Bearer %s\n' "$TOKEN" |
    curl --fail-with-body --header @- \
    https://horde.xn--80aikacgjbfdk2duetd.xn--p1ai/status
unset TOKEN
```

## WebSocket

Адрес — `wss://horde.xn--80aikacgjbfdk2duetd.xn--p1ai/ws`. Укажите тот же Bearer-заголовок в HTTP-запросе Upgrade. Сервер отклоняет Upgrade с HTTP 403 при неверном токене или исчерпанном лимите подключений. При успешном Upgrade первое сообщение всегда `STATUS`. Сервер посылает текстовые JSON-сообщения. Клиенту достаточно читать соединение. При переполнении очереди медленного клиента или таймауте отправки сервер закрывает соединение с кодом 1013. После разрыва клиент может повторно подключиться и получить новый снимок.

Каждое сообщение содержит **все поля** `GET /status` и ещё три поля. `event` — тип сообщения, `timestamp` — время его формирования в UTC, `event_id` — строка или `null`. Идентификатор совпадает с `last_open` для снимков с `state: "open"` и для события `HORDE_LOCKED` с известным последним открытием. В остальных случаях он равен `null`.

| `event` | Условие отправки |
| --- | --- |
| `STATUS` | Сразу при подключении и при первом подтверждённом свежем состоянии после запуска |
| `HORDE_OPEN` | Подтверждённый переход от последнего свежего `locked` к `open` |
| `HORDE_LOCKED` | Подтверждённый переход от последнего свежего `open` к `locked` |
| `SOURCE_UNAVAILABLE` | Первая ошибка в серии, включая ошибку при запуске |
| `SOURCE_RESTORED` | Первый валидный ответ после серии ошибок, перед возможным событием перехода |
| `HEARTBEAT` | Каждые 15 секунд с текущим снимком и оценкой свежести |

```json
{
  "event": "HORDE_OPEN",
  "event_id": "2026-12-13T21:03:20.541000Z",
  "timestamp": "2026-12-13T21:03:21.000000Z",
  "region": "EU",
  "realm_type": "PVP",
  "state": "open",
  "state_changed_at": "2026-12-13T21:03:20.541000Z",
  "last_open": "2026-12-13T21:03:20.541000Z",
  "last_lock": "2026-12-13T13:26:25.325000Z",
  "generated_at": "2026-12-13T21:03:20.700000Z",
  "last_checked_at": "2026-12-13T21:03:21.000000Z",
  "source_available": true,
  "stale": false,
  "source": "https://hordeopen.com"
}
```

Для Android условие срабатывания по любому снимку — `state == "open" && source_available && !stale && event_id != null`. Храните последний обработанный `event_id` между запусками приложения и переподключениями. Одно новое значение должно запускать будильник ровно один раз, даже если его принесли одновременно REST, `STATUS` и `HORDE_OPEN`. `timestamp` относится к сообщению, а `event_id` — к открытию. Пример запроса для OkHttp.

```kotlin
val request = Request.Builder()
    .url("wss://horde.xn--80aikacgjbfdk2duetd.xn--p1ai/ws")
    .header("Authorization", "Bearer $token")
    .build()
val socket = client.newWebSocket(request, listener)
```

## Тесты

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q
```

Все тесты переходов, ошибок и восстановления используют HTTPX MockTransport. Подключения к HordeOpen из тестов отсутствуют.

## Caddy на VPS

DNS-запись `horde.xn--80aikacgjbfdk2duetd.xn--p1ai` типа A указывает на `193.233.16.27`. Виртуальный хост берётся из `deploy/Caddyfile.fragment`. Caddy получает и продлевает сертификат через ACME TLS-ALPN-01 на TCP 443, так как TCP 80 занят Nginx. Глобальное правило Layer 4 для REALITY совпадает с SNI `www.wikipedia.org`.

Перед добавлением блока сохраните копию `/opt/nl-vpn/caddy/Caddyfile` и проверьте, что такого хоста ещё нет. Сначала проверьте кандидат командой `caddy validate` в контейнере `nl-caddy`. Caddyfile смонтирован как отдельный файл, поэтому копируйте содержимое кандидата в существующий файл через перенаправление с сохранением inode. Затем проверьте файл через Docker и выполните reload.

```bash
docker exec nl-caddy caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
docker exec nl-caddy caddy reload --config /etc/caddy/Caddyfile --adapter caddyfile
```

При откате сравните сохранённый Caddyfile с текущим на VPS. Если после развёртывания появились другие изменения, подготовьте кандидат с удалением только блока Horde Alarm. Проверьте кандидат в том же контейнере, перенесите его содержимое в существующий Caddyfile, повторите валидацию и reload. При отсутствии последующих изменений кандидатом служит резервная копия.

## Обновление и откат приложения

Перед обновлением сохраните копию текущих файлов приложения и Compose, а также отметьте работающий образ командой `docker image tag horde-alarm:local horde-alarm:rollback`. Перенесите проверенные файлы новой версии в `/opt/horde-alarm`, сохранив серверный `.env`. Запустите `docker compose up -d --build --wait` и проверьте `/health`, `/status` и подключение к `/ws`.

Чтобы откатить обновление, восстановите предыдущие файлы, назначьте предыдущему образу текущий тег командой `docker image tag horde-alarm:rollback horde-alarm:local` и выполните `docker compose up -d --no-build --wait`. При откате первого развёртывания восстановите Caddyfile по процедуре выше и выполните `docker compose stop` из `/opt/horde-alarm`.

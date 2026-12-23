# Hearth

Универсальный UI-шлюз к домашним агентам (Hermes, OpenClaw) с доступом из любой
точки мира без VPN: демон `hearthd` на домашнем ПК, веб-интерфейс и PWA для
телефона/ноутбука, внешний доступ через облачный туннель Cloudflare.

Статус: **фазы 1–5 завершены** (демон-ядро, адаптеры агентов, туннель, PWA,
инсталлятор/мастер/self-update).

## Возможности

- **Демон `hearthd`** — один статический бинарник (Go, без CGO), работает в
  сессии пользователя, автозапуск через HKCU Run (`--install` / `--uninstall`).
- **Мастер первого запуска** — 4 шага в браузере при первом запуске:
  автозапуск → агенты → согласие на туннель → QR/код сопряжения для телефона.
- **Адаптеры агентов** — Hermes (HTTP API) и OpenClaw (WebSocket); mock-адаптер
  для разработки. Токены задаются только через переменные окружения.
- **Удалённый доступ** — trycloudflare quick tunnel (v1.0) + LAN-маяк (UDP
  51821) для анонса публичного URL в локальной сети.
- **PWA + серверная страница** — чаты с агентами через WebSocket-протокол
  (заморожен), сопряжение устройств по короткому коду.
- **Self-update** — manifest.json с sha256 + подписью ed25519 из GitHub
  Releases; без встроенного публичного ключа функция выключена by design.
- **Ресурсы** — < 150 МБ RAM, работа 24/7.

## Сборка

```
go build ./...
go test ./...
go run ./cmd/hearthd --version   # hearth dev
go run ./cmd/hearthd --data-dir <dir>
```

GUI-сборка и релизный zip:

```
.\build.ps1                       # hearthd.exe (-H windowsgui), -Console для отладки
.\release.ps1 -Version 1.0.0     # dist\hearth-<v>-windows-amd64.zip + manifest.json
.\release.ps1 -Version 1.0.0 -SignKey ***   # подписанный манифест (ed25519)
```

JS-тесты PWA: `node --test internal/web/app/app.test.mjs` (без внешних зависимостей).

## Конфигурация

Конфиг: `%APPDATA%\Hearth\config.json` (или `--data-dir` / `HEARTH_DATA_DIR`).
Шаблон — `release/config.example.json`. Дефолты: `listen_addr=127.0.0.1:8787`,
`adapters=["mock"]`.

Секреты (приватный ключ ed25519, токены агентов, GITHUB_TOKEN) — только в
GitHub Secrets/CI или у мейнтейнера, в репозитории никогда.

## Branch protection

Branch protection на `main` настроена через API
(`required_pull_request_reviews`, 1 approving review, admin не блокируется).
Слияние фаз — только через PR + merge; прямой push в `main` запрещён.
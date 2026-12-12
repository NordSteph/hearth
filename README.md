# Hearth

Универсальный UI-шлюз к домашним агентам (Hermes, OpenClaw). Демоны: hearthd.

Статус: фаза 1 — Daemon Core в разработке.

## Замечание по branch protection

Попытка включить branch protection на `main`
(`required_pull_request_reviews`) вернула HTTP 404 на момент инициализации
репозитория (ветка `main` ещё не существовала на remote; при 403 это означает,
что функция доступна только на приватном плане). Настроить вручную при
необходимости: Settings → Branches → Add branch protection rule → `main` →
Require a pull request before merging.

## Сборка

```
go build ./...
go test ./...
go run ./cmd/hearthd --version   # hearth dev
go run ./cmd/hearthd --data-dir <dir>
```

Конфиг: `%APPDATA%\Hearth\config.json` (или `--data-dir` / `HEARTH_DATA_DIR`).
Дефолты: `listen_addr=127.0.0.1:8787`, `adapters=["mock"]`.

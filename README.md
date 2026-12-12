# Hearth

Универсальный UI-шлюз к домашним агентам (Hermes, OpenClaw). Демоны: hearthd.

Статус: фаза 1 — Daemon Core в разработке.

## Branch protection

Branch protection на `main` настроена через API
(`required_pull_request_reviews`, 1 approving review, admin не блокируется).
При первой попытке API вернул 404 (ветка `main` ещё не существовала на remote);
повтор после push `main` — успех. Если у репозитория появится приватный план или
политика изменится — проверить: Settings → Branches.

## Сборка

```
go build ./...
go test ./...
go run ./cmd/hearthd --version   # hearth dev
go run ./cmd/hearthd --data-dir <dir>
```

Конфиг: `%APPDATA%\Hearth\config.json` (или `--data-dir` / `HEARTH_DATA_DIR`).
Дефолты: `listen_addr=127.0.0.1:8787`, `adapters=["mock"]`.

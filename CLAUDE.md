# pow-gossip-go — context for agents/teammates

Учебная P2P-сеть: **PoW-gossip сообщений** на Go (не блокчейн — блоков/цепи нет). Нода берёт строку, майнит nonce, флудит соседям по TCP; соседи проверяют PoW, кладут в мемпул, ре-флудят. Только stdlib.

## Команды

```bash
make build      # bin/vault <- ./cmd/node
make test       # все пакеты
make race       # под детектором гонок (держи зелёным)
make lint       # golangci-lint (нужен бинарь под текущий go-тулчейн)
make cluster N=8 DIFF=4          # поднять кластер локально
./scripts/cluster.sh 16 4 3 8    # N=16, diff=4, max-out=3, max-in=8
go run ./cmd/node -port 9001 -http 10001
curl -X POST localhost:10001/broadcast -d '{"text":"go"}'
curl localhost:10001/mempool
```

## Карта кода

`cmd/node` (entrypoint, флаги, сигналы) → `internal/node` (оркестрация, реализует `p2p.Handler`, HTTP) → `internal/{p2p, gossip, mempool, consensus, message}`. Граф ацикличен; `p2p` не знает про `node` (общается через `Handler`). Подробно — README «Архитектура».

## Решения и поведение

- **Почему так** (TCP не libp2p, in-memory, лимиты степени, FIFO-эвикция, отвергнутые альтернативы): [`docs/adr.md`](docs/adr.md).
- **Протокол и контракт поведения**: [`docs/spec.md`](docs/spec.md).

## Guardrails

- **Только stdlib.** Не добавляй внешние зависимости.
- **Scope зафиксирован** (PO: «без изменения требований»). НЕ добавляй: цепочку блоков, персист на диск, крипто-подписи, консенсус. Это упаковка и корректность того что есть.
- **`make race` должен оставаться зелёным.** Любая правка состояния ноды/транспорта — под мьютексом.
- **Граф пакетов ацикличен.** Новую зависимость от `node` в нижних пакетах — через интерфейс, не импортом.
- **Лимиты степени:** out жёстко (атомарный резерв), in до потолка. Не возвращай единый total-cap — он раскалывает сеть (ADR-5).

## Gotchas

- `golangci-lint` должен быть собран тем же go-тулчейном (`go install .../golangci-lint/v2/cmd/golangci-lint@latest`), иначе падает на чужой stdlib.
- Демо — localhost; `listen_addr` рекламируется как `127.0.0.1:<port>`. Для не-localhost нужен реальный advertised address (вне scope).

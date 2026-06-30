# pow-gossip-go

[![CI](https://github.com/ArLeyar/pow-gossip-go/actions/workflows/ci.yml/badge.svg)](https://github.com/ArLeyar/pow-gossip-go/actions/workflows/ci.yml)

Учебная P2P-сеть нод на Go: **PoW-gossip сообщений**. Нода принимает произвольную строку, майнит nonce (Proof of Work), флудит соседям по TCP. Соседи проверяют PoW, кладут в мемпул, ре-флудят дальше. Блоков и цепи нет — это PoW-валидированный gossip, не блокчейн.

Полный дизайн и изначальные требования: [`docs/spec.md`](docs/spec.md).

## Архитектура

Один бинарь, разнесён по пакетам, только stdlib. Граф зависимостей ацикличен; `p2p` не знает про оркестрацию (общается через интерфейс `Handler`).

| Пакет | Ответственность |
|-------|-----------------|
| `cmd/node` | entrypoint: флаги, валидация, сигналы, graceful shutdown |
| `internal/message` | кадры протокола (`Frame`/`Hello`/`Peers`/`Message`), хеши (`ID`, `PoWHash`) — лист графа |
| `internal/consensus` | Proof of Work: `Mine` / `Verify` |
| `internal/mempool` | потокобезопасное хранилище + дедуп + FIFO-эвикция |
| `internal/p2p` | TCP-транспорт: коннекты, handshake, peer exchange, флуд, лимиты степени |
| `internal/gossip` | дедуп + verify + решение о ре-флуде |
| `internal/node` | оркестрация: связывает всё, реализует `p2p.Handler`, HTTP control |

```
message  <-  consensus  <-  gossip  <-  node  ->  p2p  ->  (Handler) node
            mempool     <-/         \->  mempool
```

Запуск: `go run ./cmd/node` (или `make build` → `bin/vault`).

## Протокол

Нода-нода — сырой TCP, один JSON-кадр на строку (`\n`-разделитель).

| Тип | Когда | Назначение |
|-----|-------|------------|
| `hello` | при коннекте | `network_id` (отсекает чужую сеть) + `listen_addr` |
| `peers` | ответ на hello | список известных адресов — сеть достраивается сама |
| `message` | broadcast | `Message` с PoW |

Дедуп по локально вычисленному `id = sha256(text|timestamp)`. Членство в мемпуле = «видели», рвёт петли флуда.

## Быстрый старт

```bash
make cluster          # 3 ноды, цепочка node1<-node2<-node3
make cluster N=5      # 5 нод
make cluster N=4 DIFF=6   # 4 ноды, тяжелее PoW (видно майнинг)
```

В другом терминале:

```bash
curl -X POST localhost:10001/broadcast -d '{"text":"hello vault"}'
curl localhost:10003/mempool    # сообщение доехало через gossip
curl localhost:10003/peers      # топология (node3 узнала node1 через обмен)
```

`Ctrl-C` валит весь кластер.

## HTTP API

Порт по умолчанию `tcp-порт + 1000` (флаг `-http`).

| Метод | Путь | Делает |
|-------|------|--------|
| `POST /broadcast` | `{"text":"..."}` | майнит PoW, кладёт в мемпул, флудит. Ответ `{id, hash, nonce}` |
| `GET /mempool` | — | `[]Message` — что доехало |
| `GET /peers` | — | `[]string` адресов пиров |

## Флаги

| Флаг | Дефолт | Смысл |
|------|--------|-------|
| `-port` | `9000` | TCP-порт gossip |
| `-http` | `port+1000` | HTTP control-порт |
| `-peers` | `""` | csv стартовых TCP-адресов пиров |
| `-difficulty` | `4` | ведущих hex-нулей в PoW (0..8) |
| `-max-out` | `0` | потолок исходящих дозвонов; `0` = без лимита |
| `-max-in` | `0` | потолок входящих коннектов; `0` = без лимита |
| `-mempool-max` | `100000` | потолок размера мемпула (FIFO-эвикция); `0` = без лимита |
| `-network` | `pow-gossip-go` | network_id, отсекает чужие сети |

Одиночная нода вручную:

```bash
go run ./cmd/node -port 9001 -http 10001
go run ./cmd/node -port 9002 -http 10002 -peers 127.0.0.1:9001
```

### Степень и лимиты коннектов

**Степень ноды** = число её пиров (рёбер графа), видно в `GET /peers`. Без лимитов peer exchange достраивает **full mesh**: каждая нода связана со всеми (степень N−1). Не масштабируется — при 1000 нодах каждая держала бы 999 сокетов.

`-max-out` / `-max-in` ограничивают степень (модель как в Bitcoin: исходящие жёстко, входящие до потолка):

- **`-max-out`** — сколько коннектов нода *инициирует* сама. Резервируется атомарно, поэтому реально кусается даже под параллельным flood'ом обмена. Bootstrap-дозвоны (`-peers`) идут первыми → backbone сети цел → граф связный.
- **`-max-in`** — сколько входящих принимает. Лишние отвергает (`inbound rejected`).
- Степень ноды ≤ `max-out + max-in`.

```bash
./scripts/cluster.sh 16 4 0 0   # без лимитов -> full mesh, степень 15
./scripts/cluster.sh 16 4 3 8   # cap: степень <= 11, сеть остаётся связной и сходится
```

**Важно:** слишком низкие лимиты при неудачной топологии могут расколоть сеть на несвязные компоненты (partition) — gossip не перепрыгнет разрыв. `max-in` должен быть заметно больше 1, чтобы backbone-рёбра не отвергались. Для localhost-демо `out=3 in=8` связность держит.

## Тесты

```bash
make test    # все пакеты, быстро
make race    # то же под детектором гонок
make lint    # golangci-lint
```

**Unit** — по пакетам: PoW и детект подмены (text/ts/nonce/hash), difficulty=0, порог difficulty, пустой текст; `msgID` distinctness; мемпул дедуп и FIFO-эвикция; gossip accept/reject/dup; атомарный резерв исходящих.

**Интеграционные** (`internal/node`, in-process, гоняются и под `-race`):
- **сходимость по цепочке** — broadcast на одной ноде доезжает до всех через multi-hop;
- **bounded fanout** — 10 нод, `max-out 3`: сообщение доходит до всех, степень не разрастается в full mesh (живой вопрос ревью — сходится ли при лимите);
- **конкурентный broadcast** — N нод шлют разом, у каждой ровно N сообщений (дубли по путям задедуплены), без гонок под `-race`;
- **отвал пира** — средняя нода уходит, доставка идёт через прямое ребро.

## Ограничения (учебный MVP)

Осознанно вне scope: крипто-подписи, персист на диск, блоки/цепь/консенсус, защита от Sybil/спама/replay, dial-ретраи. Допущения: localhost, одинаковые флаги у нод. Решения и отвергнутые альтернативы — [`docs/adr.md`](docs/adr.md); протокол и поведение — [`docs/spec.md`](docs/spec.md).

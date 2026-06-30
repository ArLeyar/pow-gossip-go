# PoW-Gossip Node — Spec

**Date:** 2026-06-30
**Status:** реализовано
**Goal:** учебная P2P-сеть нод на Go. Нода принимает произвольную строку, майнит nonce (Proof of Work), флудит соседям по TCP. Соседи проверяют PoW, кладут в мемпул, ре-флудят дальше. Блоков/цепи нет — это PoW-валидированный gossip сообщений.

## Изначальные требования

Что было заказано на старте:

1. **Основа блокчейна, код ноды** на Go.
2. **Добавление пиров** к ноде (пиры — такие же ноды).
3. **Механизм broadcast**, чтобы ноды понимали, что они в одной сети.
4. **Мемпул** для сообщений внутри нод.
5. **Broadcast произвольной строки** между нодами.
6. **Счётчик типа nonce + Proof of Work**: нода «решает» сообщение (майнит nonce) и рассылает другим.
7. **Проверка на приёме**: другие ноды верифицируют PoW.

Добавлено по ходу уточнения требований:

8. **HTTP REST для broadcast** — забросить сообщение в ноду через `curl`, посмотреть как доехало до других.
9. **Логи** у нод — видеть путь сообщения по сети.
10. **Лимиты степени коннектов** (`-max-out`/`-max-in`) — чтобы нода держала фиксированное число подключений, а сеть всё равно сходилась.
11. **Удобный запуск кластера** (`scripts/cluster.sh N`) + **e2e-тесты** реального сетевого пути.

## Решения по дизайну

Зафиксировано на старте (ответы на уточняющие вопросы):

| Вопрос | Решение | Почему |
|--------|---------|--------|
| Цепочка блоков или PoW-gossip? | **PoW-gossip сообщений** | Заказ (мемпул, broadcast строки, nonce/PoW на сообщение) — это gossip, не блокчейн. Блоков/цепи/консенсуса нет. |
| Транспорт между нодами? | **Сырой TCP** | Минимум зависимостей, gossip виден руками. Учебная цель. |
| Дискавери пиров? | **Ручной список + обмен** | Старт с адресами в `-peers`, дальше peer exchange достраивает сеть. |
| Зачем это? | **Учёба/демо** | In-memory, без диска и крипто-подписей. Запустить N нод локально, поиграть. |

**Суть в одной фразе:** P2P-сеть нод. Нода берёт строку, майнит nonce (PoW), флудит соседям. Соседи проверяют hash, кладут в мемпул, ре-флудят дальше. Никаких блоков и цепи.

## Scope

**Делаем:**
- Нода с двумя слушателями: TCP (gossip между нодами) + HTTP (управление через curl).
- Ручной список пиров + peer exchange (ноды обмениваются известными адресами).
- Мемпул сообщений с дедупом.
- PoW на каждое сообщение (sha256, difficulty в ведущих hex-нулях).
- Логи каждого события (путь сообщения по сети виден).

**Осознанно НЕ делаем (демо):** крипто-подписи, персист на диск, adjustable difficulty, блоки/консенсус, защита от Sybil/спама/replay.

**Допущения (фиксируем, не код):** запуск на localhost; у всех нод одинаковые `-difficulty` и `-network`; ноды стартуют в порядке зависимостей пиров. Edge-кейсы вне этих рамок (retries, advertised address ≠ localhost, лимиты кадров, cross-dial гонки, согласование difficulty между нодами) — вне scope MVP.

## Архитектура

Один бинарь, разнесён по пакетам. Граф зависимостей ацикличен; `p2p` не знает про оркестрацию (события через интерфейс `Handler`).

```
pow-gossip-go/
  go.mod  Makefile  README.md  CLAUDE.md  AGENTS.md  .golangci.yml
  docs/         spec.md (этот файл) + adr.md (решения)
  scripts/      cluster.sh
  cmd/node/     main.go     entrypoint: флаги, валидация, сигналы, graceful shutdown
  internal/
    message/    кадры (Frame/Hello/Peers/Message), хеши ID/PoWHash — лист графа
    consensus/  Mine / Verify — Proof of Work
    mempool/    Pool: дедуп + FIFO-эвикция, потокобезопасно
    p2p/        Transport: коннекты, handshake, exchange, флуд, лимиты; Handler-интерфейс
    gossip/     Gossiper: дедуп + verify + решение о ре-флуде
    node/       Node: оркестрация, реализует p2p.Handler, HTTP control
```

Граф: `message ← consensus,mempool ← gossip ← node → p2p` (p2p → node через `Handler`).

Зависимости: только stdlib (`net`, `net/http`, `crypto/sha256`, `encoding/json`, `bufio`, `sync`, `context`, `os/signal`, `log`, `flag`).

Жизненный цикл: `node.Start(ctx)` биндит TCP+HTTP (резолвит `:0`), запускает accept-цикл и дозвон до пиров, не блокирует. Отмена `ctx` (SIGINT/SIGTERM) закрывает listener и коннекты — graceful shutdown.

## Транспорт и протокол

Нода-нода: сырой TCP. Каждый кадр — одна JSON-строка, разделитель `\n` (`bufio.Scanner`/`Writer`).

```go
type Frame struct {
    Type    string          `json:"type"`    // "hello" | "peers" | "message"
    Payload json.RawMessage `json:"payload"`
}
```

| Тип | Когда | Payload |
|-----|-------|---------|
| `hello` | сразу при коннекте (обе стороны) | `{network_id, listen_addr}` |
| `peers` | ответ на валидный hello | `{addrs: []string}` |
| `message` | broadcast строки | `Message` (см. ниже) |

**hello:** при подключении обе стороны шлют `hello` с `network_id` (флаг, дефолт `"pow-gossip-go"`) и своим публичным `listen_addr` (TCP-адрес для входящих). Если `network_id` чужой → лог `hello rejected` + дисконнект. Так ноды понимают, что они в одной сети.

**peers (peer exchange):** после валидного hello нода отвечает кадром `peers` со списком известных TCP-адресов. Получатель добавляет незнакомые адреса и инициирует к ним исходящие коннекты (если ещё не связан). Сеть достраивается: нода C, зная только B, узнаёт про A.

## Message + Proof of Work

```go
type Message struct {
    Text      string `json:"text"`
    Timestamp int64  `json:"timestamp"` // UnixNano, ставит автор
    Nonce     uint64 `json:"nonce"`
    Hash      string `json:"hash"`      // sha256hex(text|timestamp|nonce)
}
```

- **ID не передаётся по проводу.** Это производное от сообщения: `id = sha256hex(text|timestamp)`. Приёмник всё равно обязан пересчитать, чтобы доверять, — значит поле в кадре лишнее. Считаем `msgID(text, timestamp)` локально и ключуем им дедуп/мемпул. Подделать ID нечем — его нет на проводе.
- `Timestamp` — `UnixNano`, не секунды: два одинаковых broadcast подряд получают разный ID (иначе второй задедупится и потеряется).
- **PoW preimage:** строка `fmt.Sprintf("%s|%d|%d", text, timestamp, nonce)`. Валиден, если `sha256hex(preimage)` начинается с `difficulty` нулевых hex-символов (`'0'`).
- **Mine:** инкремент `nonce` от 0, пока hash не подойдёт. Возвращает `nonce`, `hash`.
- **Verify:** пересчитать `sha256hex(text|timestamp|nonce)`, проверить (а) `difficulty` ведущих нулей, (б) равенство с `msg.Hash`. Любой провал → дроп.

difficulty — флаг `-difficulty`, дефолт `4` (~мгновенно, ~65536 хешей в среднем). Поднять для видимого майнинга. На старте валидируется в диапазоне `0..8` (потолок 8: при diff=8 уже ~16^8 хешей; выше — майнинг практически навечно, nonce переполнит uint64). Вне диапазона — fatal.

## Gossip: флуд + дедуп

Состояние ноды под `sync.Mutex`:
- `peers map[string]*Peer` — активные коннекты по listen_addr.
- `mempool map[string]Message` — по локально вычисленному id. **Членство в мемпуле = "видели"**, отдельная `seen`-мапа не нужна.

Обработка входящего `message`-кадра (id = `msgID(m.Text, m.Timestamp)`):
1. `mempool[id]` существует → дроп (лог `dup`). Это и есть дедуп, рвущий петли флуда.
2. `Verify` провален → дроп (лог `rejected msg <id> (bad pow)`).
3. Иначе: добавить в мемпул, **ре-broadcast всем пирам кроме отправителя**, лог `relayed <id> to K peers`.

Свой broadcast (из HTTP): майним PoW, тот же путь — дедуп по мемпулу, вставка, флуд всем пирам.

## Лимиты степени коннектов

Без лимитов peer exchange достраивает **full mesh** (степень N−1) — не масштабируется. Флаги `-max-out` / `-max-in` ограничивают степень (модель Bitcoin: исходящие жёстко, входящие до потолка). Степень ноды ≤ `max-out + max-in`.

- **`-max-out`** — потолок исходящих дозвонов. Резервируется **атомарно** под `n.mu` (счётчик `outboundCount`, не `len(peers)`): иначе TOCTOU — N параллельных `connect` из exchange проходят проверку до регистрации и дозваниваются разом → full mesh. Резерв в `connect`, освобождение в `defer` `handleConn` (при любом выходе).
- **`-max-in`** — потолок входящих (`inboundCount`). Лишние отвергаются при регистрации (`inbound rejected`).
- **Связность:** bootstrap-дозвоны (`-peers`) идут первыми (в `DialPeers`, до exchange) и являются исходящими → проходят свой лимит; принимающая сторона режет входящие только сверх `max-in` ≫ 1 → backbone цел → граф связный.
- **Риск partition:** слишком низкие лимиты + неудачная топология могут отрезать компоненту (gossip не перепрыгнет разрыв). `max-in` должен быть заметно больше 1. На localhost-демо `out=3 in=8` (16 нод) сеть связна и сходится, степень ≤ 11 (замер: max=8, avg≈5).

## HTTP control API

Слушатель `net/http` на флаге `-http` (дефолт TCP-порт + 1000).

| Метод | Путь | Тело / ответ |
|-------|------|--------------|
| `POST /broadcast` | `{"text":"..."}` | майнит PoW, кладёт в мемпул, флудит. Ответ `{id, hash, nonce}` |
| `GET /mempool` | — | `[]Message` — что доехало |
| `GET /peers` | — | `[]string` адресов пиров |

Демо:
```
go run ./cmd/node -port 9001 -http 10001
go run ./cmd/node -port 9002 -http 10002 -peers 127.0.0.1:9001
go run ./cmd/node -port 9003 -http 10003 -peers 127.0.0.1:9002
curl -X POST localhost:10001/broadcast -d '{"text":"hello vault"}'
curl localhost:10003/mempool   # сообщение доехало через gossip A->B->C
```

## Конкурентность

- Одна goroutine на пир: читает кадры в цикле (`bufio.Scanner`).
- Запись в пир под per-peer mutex (несколько gossip-источников пишут в один сокет).
- Состояние ноды (`peers/mempool`) под одним `sync.Mutex` ноды.
- HTTP-хендлеры и майнинг — в своих goroutine, ходят в Node через те же методы под мьютексом.
- Майнинг в HTTP-хендлере синхронный (вернуть id/nonce в ответе); difficulty низкий, не блокирует надолго.

## Логи

stdlib `log`, префикс `[:<tcp-port>]`. События:
- `peer connected <addr> (out|in)` / `peer disconnected <addr>`
- `hello rejected <addr> net=<id>` / `inbound rejected <addr> (max-in N reached)`
- `learned N peers via exchange`
- `mined msg <id> nonce=<n>` (своё, из HTTP)
- `recv msg <id> from <addr> text="..."`
- `rejected msg <id> (bad pow)` / `dup msg <id>`
- `mempool +1 (size=N)`
- `relayed <id> to K peers`

## Тесты

Stdlib `testing`, `go test ./...` (и `-race`).

**Unit** (по пакетам): PoW и подмена text/ts/nonce/hash, difficulty=0, порог, пустой текст (`consensus`); `ID` distinctness (`message`); дедуп и FIFO-эвикция (`mempool`); accept/reject/dup и Create (`gossip`); атомарный резерв исходящих (`p2p`, `TestOutboundReserve`).

**Интеграционные** (`internal/node`, in-process на `:0`, гоняются под `-race`):
- сходимость по цепочке — broadcast доезжает до всех через multi-hop;
- bounded fanout — 10 нод, `max-out 3`: доходит до всех, степень не разрастается в full mesh;
- конкурентный broadcast — N нод разом, у каждой ровно N сообщений (дубли по путям задедуплены), без гонок;
- отвал пира — средняя уходит, доставка через прямое ребро.

## Флаги

| Флаг | Дефолт | Смысл |
|------|--------|-------|
| `-port` | `9000` | TCP-порт gossip |
| `-http` | `port+1000` | HTTP control порт |
| `-peers` | `""` | csv стартовых TCP-адресов пиров |
| `-difficulty` | `4` | ведущих hex-нулей в PoW (0..8) |
| `-max-out` | `0` | потолок исходящих дозвонов; 0 = без лимита |
| `-max-in` | `0` | потолок входящих коннектов; 0 = без лимита |
| `-mempool-max` | `100000` | потолок размера мемпула (FIFO-эвикция); 0 = без лимита |
| `-network` | `pow-gossip-go` | network_id для hello |

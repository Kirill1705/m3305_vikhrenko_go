# TripGo — лабораторная работа 4

HTTP и gRPC вызывают одни и те же сценарии создания, чтения и завершения поездок,
записи координаты и получения маршрута. Опрос координат теперь вызывает Push
Service по gRPC. Через Kafka сервис принимает команды на создание поездок,
публикует события о завершении и отправляет необработанные команды в DLQ.

Если кластер ещё не поднят, начните с `tripgoctl cluster start`. При нестандартном
пути к `timestamp.proto` задайте `PROTO_INCLUDE` каталогом, который содержит
`google/protobuf/`. Интеграционные тесты используют PostgreSQL и Redpanda из
`.env`. Временные схема, топики и группа теста имеют уникальные имена.

| Переменная | Значение по умолчанию или источник |
|---|---|
| `GRPC_ADDR` | `:9091` |
| `PUSH_GRPC_ADDR` | `.env` из окружения курса |
| `PUSH_REQUEST_TIMEOUT` | `1s` |
| `BROKER_BROKERS` | Список `host:port` через запятую из `.env` |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | `trip-service` |
| `BROKER_TIMEOUT` | `3s` для публикации, коммита оффсета и запроса лага |

## gRPC

`tripgo.trip.v1.TripService` предоставляет `CreateTrip`, `GetTrip`, `FinishTrip`,
`AddPosition`, `ListPositions` и поток `WatchTripPositions`. Для `ListPositions`
возвращается полный маршрут, как в HTTP. Номера полей фильтрации из заготовки
зарезервированы. Обработчики находятся вместе в `internal/grpc/trip`: они
преобразуют protobuf в доменные типы и делят один маппинг ошибок. Клиент
Push Service использует одно gRPC-соединение и прежний интерфейс воркера.
HTTP-реализация исходящего гейтвея заменена на gRPC. В локальном стенде gRPC
работает без TLS, включены стандартный health check и reflection.

| Ошибка | Код gRPC |
|---|---|
| Валидация | `INVALID_ARGUMENT` |
| Поездка отсутствует | `NOT_FOUND` |
| Поездка завершена | `FAILED_PRECONDITION` |
| Водитель занят | `ALREADY_EXISTS` |
| Техническая ошибка | `INTERNAL` |

```sh
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
grpcurl -plaintext -d '{"trip_id":"<UUID поездки>"}' localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

В поток идут точки, сохранённые после подписки. Для истории сначала вызовите
`ListPositions`. У каждого подписчика буфер на 16 точек. При переполнении
отключается только этот клиент с `RESOURCE_EXHAUSTED`. Сохранение координаты
продолжается, завершение поездки закрывает потоки, остановка сервиса закрывает
подписки перед `GracefulStop`. Отправка идёт в отдельной горутине потока, чтобы
обработчик мог закрыть RPC, даже если сеть задержала запись. При закрытии RPC
gRPC разблокирует отправку.

## Kafka и обработка ошибок

| Топик | Ключ | Заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | `event_type=trip.completed`, `event_id`, `content-type`, `traceparent` |
| `trip.commands.v1` | `driver_id` | `content-type`, опционально `traceparent` и `tracestate` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходные заголовки и `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Команды одного водителя с ключом `driver_id` идут в одну партицию. Консьюмер
берёт до 16 записей за чтение и обрабатывает до четырёх партиций параллельно.
Внутри каждой всё идёт по оффсету. Для успешной команды, дубля или принятой
брокером записи в DLQ коммитится оффсет следующего сообщения. При невозможности
записать в DLQ или подтвердить оффсет данные остаются на повторную доставку.
Перечитывание после сбоя возможно по модели at-least-once.

Таблица `processed_commands` защищает от дублей. Транзакция заранее получает
UUID будущей поездки, резервирует первичный ключ `command_id` через
`ON CONFLICT DO NOTHING`, затем сохраняет поездку и историю. Внешний ключ на
поездку проверяется при коммите, когда поездка уже есть. При конфликте
`command_id` вставка пропускается, а при ошибке создания вся транзакция
откатывается. Если команда новая, но водитель занят, это отдельный конфликт
и команда отправляется в DLQ.

Событие завершения публикуется **после** коммита поездки. `event_id` генерируется
один раз и совпадает в JSON и заголовке. При недоступности брокера публикация
может завершиться ошибкой, а при падении процесса между коммитом и отправкой
она может вообще не начаться. В обоих случаях поездка остаётся завершённой.
Ошибка отправки видна в логе и `tripgo.events.published{result="error"}`.

W3C TraceContext проходит в метаданных gRPC и заголовках Kafka. Спан
`publish` создаёт контекст для записи, а `consume` продолжает его. Метрики показывают
gRPC-коды, длительность публикации, результаты обработки и лаг группы.

Для ручной проверки откройте Redpanda Console из `tripgoctl connect`.
Пример валидной команды есть в [контракте событий](contracts/events/README.md).
Опубликуйте одну команду дважды с ключом `driver_id`, затем отправьте битое
сообщение и откройте DLQ. Для сдачи приложите
[скриншот DLQ](docs/screenshots/lab4-redpanda-dlq.png).

---

# TripGo — лабораторная работа 3

Сервис сохраняет координаты и отдаёт маршрут поездки через
`POST /api/v1/trips/{tripId}/positions` и `GET /api/v1/trips/{tripId}/positions`.
Запись разрешена во время активной поездки. Маршрут доступен и после завершения,
точки идут по `recorded_at`, при равенстве по `id`.

Если локальный кластер ещё не запущен, сначала выполните `tripgoctl cluster start`.
Команда `make generate` обновляет OpenAPI-код и моки.

## Опрос устаревших поездок

```text
PostgreSQL → сканер по тикеру → приоритетная очередь → фиксированный пул → Push Service
                       сохранение координаты или завершение → отмена задачи
```

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | Период выборки и повторной постановки, если устройство молчит |
| `POSITION_STALE_AFTER` | `60s` | Через сколько поездка считается устаревшей |
| `POSITION_SCAN_BATCH_SIZE` | `100` | Максимум строк в одной порции PostgreSQL |
| `POSITION_WORKERS` | `4` | Число горутин, которые отправляют пуши |
| `POSITION_QUEUE_SIZE` | `100` | Максимум задач, которые ждут в очереди |
| `PUSH_HTTP_URL` | Из `.env` после `tripgoctl connect` | Базовый URL заглушки |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут одного HTTP-вызова |
| `SHUTDOWN_TIMEOUT` | `10s` | Общий бюджет остановки сервиса |

- PostgreSQL отбирает активные поездки по `COALESCE(last_position_at, started_at)`.
  Если координат ещё не было, берётся время старта. Частичный индекс хранит
  это выражение и `id` только для активных поездок. Сканер продолжает выборку
  с пары `(время последней активности, id)` последней прочитанной строки.
  Пара позволяет обработать поездки с одинаковым временем на границе порций.
- Очередь хранит задачи в срезе по возрастанию времени последней активности.
  Воркер берёт первую задачу, даже если она пришла на более позднем тике.
  Вставка или удаление сдвигает до `O(n)` элементов. При стандартном лимите
  в 100 задач срез упрощает и очередь, и удаление по запросу. В пустой очереди
  воркеры ждут сигнал через `sync.Cond`.
- При переполнении более старая поездка вытесняет самую свежую из ожидающих.
  Если новая поездка молчит столько же или меньше, отбрасывается она сама.
  Любое отбрасывание учитывается как `dropped` и завершает текущий обход.
  Если координат по-прежнему нет, на следующем тике поиск снова начинается
  с первой порции.
- Запись координаты и обновление `last_position_at` идут одной транзакцией.
  `SELECT ... FOR UPDATE` сериализует запись с завершением поездки.
  PostgreSQL в `GREATEST(NULL, время)` возвращает время, а при двух временах —
  более позднее. Поэтому старая точка сохраняется в маршруте, но не сдвигает
  `last_position_at` назад.
- После коммита ожидающая задача удаляется из очереди и сразу освобождает
  место. `map` под тем же `sync.Mutex` хранит ожидающие и выполняемые задачи,
  защищая от повторной постановки. Сканер запоминает отмену до конца тика,
  чтобы не поставить задачу по уже устаревшему результату SQL.
  Если воркер успел взять задачу, он завершает вызов в пределах его таймаута.
- При остановке сначала завершается HTTP, затем останавливается сканер. Он
  сообщает всем воркерам о закрытии очереди. Воркеры забирают оставшиеся
  задачи и выходят, когда она опустеет. Затем закрываются
  HTTP-клиент, телеметрия и пул БД. По истечении общего бюджета отменяются
  оставшиеся вызовы.

Повторы происходят через следующие тики, отдельное время последнего пуша
не хранится.

## Проверка телеметрии

Импортируйте [дашборд пула](deploy/grafana-lab3-dashboard.json) в Grafana из
`tripgoctl connect`. На графиках видны размер очереди, занятые воркеры,
`queued` / `duplicate` / `dropped`, исходы вызовов Push Service и среднее число
прочитанных строк за тик из гистограммы `tripgo.stale_checks.rows_read`.
В Jaeger у задачи свой трейс со ссылкой на спан сканера. Внутри задачи виден
вложенный HTTP-спан Push Service. Вызовы заглушки также видны в
`tripgoctl environment logs push-service`.

Для PR подготовлены [скриншот метрик под нагрузкой](docs/screenshots/lab3-worker-pool.png)
и [план запроса второй порции на 12 000 поездок](docs/lab3-stale-query-plan.txt).

---

# TripGo — лабораторная работа 2

Архитектура, тесты, линтер и OpenTelemetry для сервиса поездок.

## Архитектура

Зависимости направлены внутрь: HTTP → usecase → домен. Домен не импортирует
HTTP, SQL и OTel; содержит модель поездки, валидацию, ошибки и переход `Finish`.
Usecase выполняет сценарий через интерфейсы, реализации передаются в конструктор.

| Слой | Пакет | Назначение |
|---|---|---|
| Домен | `internal/domain/trip` | Модель и бизнес-правила |
| Usecase | `internal/usecase/trip/{create,get,finish}` | Сценарии операций |
| HTTP | `internal/http` | Обработчики, преобразование DTO, middleware и ответы |
| Репозитории | `internal/repository/trip` | SQL поездок |
| Инфраструктура | `internal/infra/{postgres,telemetry}` | Пул, транзакции, OTel и slog |
| Контейнер | `internal/container` | Сборка зависимостей и жизненный цикл |

Узкие неэкспортируемые интерфейсы объявлены в `contract.go` пакетов-потребителей:
HTTP задаёт контракт usecase, usecase — контракты репозитория, транзакций и событий.
Так потребитель определяет нужные ему методы и не зависит от конкретной реализации.
Моки генерируются в `mocks_test.go`.

Generated DTO преобразуются в доменные модели на границе HTTP. Доменные ошибки
переводятся в `Problem` в одном месте — `internal/http/domainerror`.
`container.New` создаёт и связывает зависимости; `main` читает конфигурацию,
готовит отмену по сигналам и запускает приложение. Границы импортов проверяет
`depguard` из `.golangci.yml`.

Пути `api/` и `cmd/trip-service/` сохранены с ЛР1 для совместимости.

## Проверки

Дополнительно нужен `golangci-lint 2.15.0`:

```sh
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
```

```sh
make generate
make test
make test-integration
make lint
```

`make generate` обновляет OpenAPI-код и моки. `make test` запускает unit-тесты
с `-race -count=2` и печатает суммарное покрытие `internal/domain` и
`internal/usecase`; требование — не ниже 50%. Проверяются домен, usecase
с gomock, маппинг ошибок и HTTP-обработчики через `httptest`.

`make test-integration` запускает тесты с тегом `integration`, `-race -count=2`
и использует PostgreSQL из `DATABASE_URL`: создаёт отдельную схему, применяет
миграции и удаляет данные после проверки. Проверяются репозиторий и атомарный откат.

## Окружение и телеметрия

Базовые требования и установка `tripgoctl` описаны в разделе ЛР1 ниже.
`environment.toml` выбирает окружение ЛР2 с PostgreSQL и observability:

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
docker exec -i tripgo-local-control-plane kubectl --kubeconfig=/etc/kubernetes/admin.conf apply -f - < deploy/prometheus-config.yaml
docker exec tripgo-local-control-plane kubectl --kubeconfig=/etc/kubernetes/admin.conf -n tripgo-lab-02 rollout restart deployment/prometheus
make migrate
make run
```

Дополнительные переменные для телеметрии:

| Переменная | Значение примера |
|---|---|
| `OTEL_SERVICE_NAME` | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Адрес коллектора из `.env`, выдаваемого `tripgoctl connect` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf`; также поддерживается `grpc` |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace=tripgo,deployment.environment=local` |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` |
| `OTEL_METRIC_EXPORT_INTERVAL` | `1000` мс |

Экспорт метрик и трейсов — по OTLP. HTTP-инструментирование использует OTel SDK,
SQL — `otelpgx` на уровне пула. Логи `slog` выводятся в stdout как JSON
с `trace_id` и `span_id`.

В Jaeger выберите `trip-service` и откройте HTTP-трейс с дочерними SQL-спанами.
В Grafana импортируйте [дашборд TripGo](deploy/grafana-dashboard.json).
Панели API показывают RPS, latency p95/p99, долю ответов 2xx и долю ответов 2xx
не дольше 800 мс за последние 5 секунд.
Сбор Prometheus и экспорт сервиса настроены на 1 секунду.

Скриншоты проверки: [метрики Grafana](docs/screenshots/lab2-grafana.png)
и [HTTP-трейс с SQL-спанами в Jaeger](docs/screenshots/lab2-jaeger.png).

---

# TripGo — лабораторная работа 1

HTTP-сервис поездок. Реализована основная часть и оба бонуса

## Требования и запуск

Нужны Go **1.27.1**, Make, Docker и `tripgoctl`.

Установка утилиты курса:

```sh
curl --proto '=https' --proto-redir '=https' --tlsv1.2 -fsSL \
  https://github.com/course-go-autumn-2026/course-infra/releases/latest/download/install-tripgoctl \
  -o /tmp/install-tripgoctl
sh /tmp/install-tripgoctl --install-dir "$HOME/.local/bin" v0.1.2
export PATH="$HOME/.local/bin:$PATH"
tripgoctl doctor
```

В корне клонированного репозитория:

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

запуск `make run`
запуск с переопределением параметров .env `make run HTTP_ADDR=127.0.0.1:8081`.


### Docker

```sh
docker network create --driver bridge \
  --opt com.docker.network.bridge.enable_ip_masquerade=true \
  --opt com.docker.network.driver.mtu=1500 \
  --ipv6 --subnet 172.30.250.0/24 --subnet fc00:f853:ccd:e793::/64 kind
```

## Конфигурация

Все настройки читаются из генерируемого .env

| Переменная | Значение примера | Назначение |
|---|---|---|
| `HTTP_ADDR` | `:8080` | Адрес HTTP-сервера |
| `HTTP_READ_TIMEOUT` | `5s` | Чтение запроса |
| `HTTP_READ_HEADER_TIMEOUT` | `2s` | Чтение заголовков |
| `HTTP_WRITE_TIMEOUT` | `10s` | Запись ответа |
| `HTTP_IDLE_TIMEOUT` | `60s` | Ожидание следующего запроса keep-alive |
| `HTTP_MAX_BODY_BYTES` | `1048576` | Максимальный размер тела запроса |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `SHUTDOWN_TIMEOUT` | `10s` | Общий таймаут HTTP + БД |
| `DATABASE_URL` | из `.env` | Строка подключения PostgreSQL |
| `DATABASE_MAX_CONNS` | `10` | Максимальный размер пула |
| `DATABASE_MIN_CONNS` | `2` | Минимальный размер пула, от 0 до максимума |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` | Время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | `5s` | Таймаут первоначального соединения |
| `DATABASE_QUERY_TIMEOUT` | `3s` | Таймаут запроса в БД |
| `IDEMPOTENCY_TTL` | `24h` | Срок действия ключа создания поездки |

## API и проверка вручную

Возьмите адрес из `HTTP_ADDR`: для `:8080` это `http://localhost:8080`.
При переопределении порта измените `BASE_URL` соответственно.

```sh
export BASE_URL=http://localhost:8080
curl -i "$BASE_URL/health"
curl -i "$BASE_URL/ready"

TRIP=$(curl -fsS "$BASE_URL/api/v1/trips" \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},
       "price":1450}')
printf '%s\n' "$TRIP" | jq
TRIP_ID=$(printf '%s' "$TRIP" | jq -r .id)
curl -i "$BASE_URL/api/v1/trips/$TRIP_ID"
curl -i -X POST "$BASE_URL/api/v1/trips/$TRIP_ID/finish"
curl -i -X POST "$BASE_URL/api/v1/trips/$TRIP_ID/finish"
```

Создание возвращает `201` и `Location`, получение и первое завершение — `200`,
повторное завершение — `409 trip_completed`. Повторное создание на занятого
водителя возвращает `409 driver_busy`; после завершения водитель свободен.
Невалидный запрос — `400 invalid_request`, отсутствующая поездка —
`404 trip_not_found`, внутренняя ошибка — `500 internal_error`.
Ошибки API имеют формат RFC 9457 (`application/problem+json`) с `type`,
`title`, `status`, `detail`, `instance`, `code`. Внутренние ошибки доступны
только в логах.

`/health` всегда возвращает `200 {"status":"ok"}` без запроса в БД.
`/ready` делает Ping и возвращает `200 {"status":"ok"}` либо
`503 {"status":"unavailable"}`; оба ответа имеют `application/json`.
Это можно проверить, остановив и снова запустив окружение при работающем сервисе.

## Команды разработки

```sh
make generate
make build
make test
go vet ./...
make migrate-status
make migrate-down
make migrate
```

Для полного отката трёх миграций в пустом тестовом окружении вызовите
`make migrate-down` трижды: сначала удалится таблица ключей, затем история и поездки.
Миграции применяются отдельной командой;
запуск сервиса схему не меняет.

Набор unit-тестов и линтер по программе курса добавляются в ЛР2.
В ЛР1 цель `make test` проверяет сборку пакетов с `-race`.
При приёмке также проверяются реальные HTTP-запросы, 20 конкурентных созданий
(один `201`, остальные `409`), конкурентное завершение (один `200`),
атомарность истории, откат при ошибке и панике, вложенные транзакции,
readiness при остановке БД и graceful shutdown с активным запросом.

## Бонус: идемпотентность создания

Передайте UUID в заголовке `Idempotency-Key`. Ключ выбирает клиент:

```sh
curl -i "$BASE_URL/api/v1/trips" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 7f1c2a54-6d0e-4a3b-9f21-0c8e5b3a77d1' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},
       "price":1450}'
```

Ключи хранятся в PostgreSQL, в `trip_idempotency_keys` (третья миграция).
Ключ, поездка, история и сохранённый ответ фиксируются одной транзакцией.
Конкурентные запросы синхронизируются уникальным ключом таблицы; несколько
экземпляров сервиса используют одну и ту же защиту. Ошибка создания откатывает
также захват ключа: неуспешный запрос не мешает следующей попытке.

Тело сравнивается по SHA-256 от JSON проверенного DTO. Порядок полей и пробелы
не меняют команду, а изменение пассажира, водителя, координат или цены создаёт
конфликт. Сохраняется снимок успешного ответа создания, поэтому повтор после
завершения поездки возвращает исходный снимок

## Бонус: Docker-образ

`Dockerfile` использует многостадийную сборку: Go 1.27.1 компилирует статический
бинарник с `CGO_ENABLED=0`, затем бинарник и CA-сертификаты копируются в `scratch`.

Измеренный размер итогового образа около 14 Мб.

После `tripgoctl connect` и `make migrate`:

```sh
make docker-build
make docker-run
curl -i "$BASE_URL/ready"
docker stop tripgo-lab1
```

`make docker-run` сначала обновляет образ, затем передаёт настройки из окружения
Make. `.env.example`, `.env` и аргументы `make` имеют тот же приоритет, что при
локальном запуске. Например, для параллельного запуска с локальным сервисом:
`make docker-run HTTP_ADDR=127.0.0.1:8081`.

## Структура

```text
cmd/trip-service/main.go          сборка зависимостей, запуск и остановка
internal/
  config/config.go               чтение и проверка env
  database/
    pool.go                      настройка pgxpool
    db.go                        общий DBTX
    transaction_manager.go       BEGIN / COMMIT / ROLLBACK, транзакция в context
  httpapi/handler.go             HTTP, валидация, JSON
  trip/
    service.go                   создание и завершение поездки
    repository.go                SQL-запросы поездок и истории через Squirrel
    idempotency_repository.go     захват ключа и сохранённый ответ создания
    errors.go                    ошибки операций поездок
api/                             сгенерированные типы и chi-сервер
contracts/                       контракты курса
migrations/                      SQL-миграции goose
Dockerfile                       сборка докер
```

## Решения

- **Простая структура.** `cmd/trip-service` собирает зависимости и управляет
  жизненным циклом; `internal/config` читает env; `internal/database` управляет
  пулом и транзакциями; `internal/httpapi` отвечает за HTTP;
  `internal/trip` содержит операции поездок и их репозиторий.
  Сгенерированные типы используются напрямую. Разделение на доменные модели
  и транспортные DTO предусмотрено рефакторингом следующей лабораторной.
- **Контракт первичен.** `contracts/` — неизменённая копия материалов курса.
  `api/oapi-codegen.yaml` выбирает только пять операций ЛР1. Nullable-типы
  сохраняют явные `null` для `finished_at` и `last_position_at`. Колонка
  `last_position_at` появляется по заданию в ЛР3. Входные запросы проверяются
  по встроенному OpenAPI; декодирование в generated-типы дополнительно
  проверяет точный `int64`, UUID и отсутствие второго JSON-значения.
- **Изоляция `READ COMMITTED`.** Для этих операций достаточно уникального
  индекса и блокировки конкретной поездки. Этот уровень не требует повторять
  транзакции после ошибок сериализации.
- **Менеджер `Do(ctx, fn)`.** Начинает транзакцию с явным уровнем изоляции,
  сохраняет её в контексте. Репозиторий выбирает транзакцию из контекста либо
  пул. Бизнес-код не импортирует `pgx`. Успешный callback ведёт к COMMIT;
  ошибка — к ROLLBACK, затем ошибка выходит наружу.
  Rollback получает отдельный ограниченный контекст без отмены исходного
  запроса. Вложенный `Do` использует ту же транзакцию, без savepoint;
  вызывающий код должен возвращать его ошибку наружу.
- **Атомарность.** Создание поездки и запись `NULL → active` выполняются в
  одном `Do`. Завершение и история `active → completed` также объединены в
  одну транзакцию. Ошибка записи истории откатывает изменение поездки.
- **Один активный заказ.** Частичный уникальный индекс
  `trips_active_driver_uniq` на `driver_id WHERE status = 'active'`
  защищает от конкурентных созданий. `23505` именно этого индекса
  преобразуется в `driver_busy`.
- **Конкурентное завершение.** `SELECT ... FOR UPDATE` держит блокировку до
  фиксации статуса и истории. Второй запрос читает уже завершённую поездку
  и получает `409`; `finished_at` не перезаписывается. Время задаёт сервис
  в UTC с точностью PostgreSQL до микросекунд.
- **Остановка.** SIGINT/SIGTERM прекращает приём новых соединений, HTTP
  дожидается текущих запросов, затем закрывается пул. Контексты запросов
  отменяются после ожидания. Если общий `SHUTDOWN_TIMEOUT` исчерпан,
  соединения закрываются принудительно, причина логируется, процесс
  завершается с кодом 1.
- **Бонусы.** Идемпотентность хранится в PostgreSQL, чтобы переживать перезапуск
  процесса и работать между экземплярами. Scratch выбран потому, что сервис
  собирается статически и не требует shell или динамических системных библиотек.

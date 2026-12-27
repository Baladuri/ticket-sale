# ticket-sale

A learning project for system design: a flash-sale seat ticketing system. It is built with .NET 10, Postgres, Kafka (KRaft) and Angular. Three services (reservation, orders, payment) each own their own database and communicate only through Kafka events. The Angular web app talks to the services over HTTP.

## Architecture

| Service | Port | Database | Kafka |
|---|---|---|---|
| `reservation` | 5101 | `reservation` | not used yet |
| `orders` | 5102 | `orders` | produces to `payment.commands` |
| `payment` | 5103 | `payment` | consumes `payment.commands` (group `payment`) |

Each service is a separate project with no shared code. `ticket-sale.slnx` only builds them together.

## How to run

Requires Docker and the .NET 10 SDK. `docker-compose.yml` runs Kafka and Postgres.

First time only, create your `.env` and replace every `change-me`:

```sh
cp -n .env.example .env
```

```sh
docker compose up -d --wait   # start
docker compose logs -f        # follow logs
docker compose down           # stop; data is kept
docker compose down -v        # stop and DELETE all Kafka and Postgres data
```

| Service | From apps on the host | From containers |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:29092` |
| Postgres | `localhost:5434` | `postgres:5432` |

Topics are created by the one-off `kafka-init` job in `docker-compose.yml`, with 3 partitions each: `payment.commands`, `payment.events`, `reservation.commands` and `reservation.events`. Kafka does not create topics by itself, so add new ones there and run `docker compose up -d --wait` again.

Postgres has one database per service, each with a user of the same name. A user cannot connect to the other two databases.

| Database and user | Password variable in `.env` |
|---|---|
| `reservation` | `RESERVATION_DB_PASSWORD` |
| `orders` | `ORDERS_DB_PASSWORD` |
| `payment` | `PAYMENT_DB_PASSWORD` |

The script in `db/init/` and the passwords in `.env` are applied only when the Postgres volume is empty. To apply changes, run `docker compose down -v` (deletes all data) and start again.

Open a database shell (no password is asked inside the container):

```sh
docker compose exec postgres psql -U reservation -d reservation
```

Kafka smoke test (uses the container listener):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic smoke-test
echo hello | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic smoke-test
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic smoke-test --from-beginning --max-messages 1
```

### Services

First time only, store each service's connection string in user-secrets (run from the repo root, after creating `.env`):

```sh
set -a; . ./.env; set +a
dotnet user-secrets set ConnectionStrings:Db "Host=localhost;Port=5434;Database=reservation;Username=reservation;Password=$RESERVATION_DB_PASSWORD" --project reservation
dotnet user-secrets set ConnectionStrings:Db "Host=localhost;Port=5434;Database=orders;Username=orders;Password=$ORDERS_DB_PASSWORD" --project orders
dotnet user-secrets set ConnectionStrings:Db "Host=localhost;Port=5434;Database=payment;Username=payment;Password=$PAYMENT_DB_PASSWORD" --project payment
```

User-secrets are read only in the `Development` environment. Elsewhere, set the `ConnectionStrings__Db` environment variable.

**VS Code:** install the C# extension (`ms-dotnettools.csharp`), choose **All services** in Run and Debug, then press F5.

**Terminal:** one per service.

```sh
dotnet run --project reservation
dotnet run --project orders
dotnet run --project payment
```

Check them, then send a test message from Orders. It appears in Payment's log.

```sh
curl localhost:5101/health
curl localhost:5102/health
curl localhost:5103/health
curl -X POST localhost:5102/debug/ping   # Development only
```

### Seats and holds (reservation)

In Development the service creates the `seats` table at startup and seeds event 1 with seats `A1` to `J10` (`reservation/db/`).

| Request | Result |
|---|---|
| `GET /events/1/seats` | each seat as `available` or `held` |
| `POST /events/1/holds` with `{"seatIds":["A1","A2"]}` | `201` with `holdId` and `expiresAt`, `409` if not all are available, `400` for an empty list or duplicates |
| `DELETE /holds/{holdId}` | `204`, or `404` if there is no live hold with that id |

A hold lasts 5 minutes.

### Orders

In Development the service creates the `orders` and `outbox` tables at startup (`orders/db/`).

| Request | Result |
|---|---|
| `POST /orders` with `{"holdId":"...","eventId":1,"seatIds":["A1","A2"],"paymentMethod":"succeeds"}` | `202` with `orderId`, `status` and `amountCents` (50 EUR per seat); `200` with the first order if the hold was already ordered; `400` if something is missing |
| `GET /orders/{orderId}` | the order, or `404` |

The order and its `ChargePayment` message are saved in one transaction. A background loop then sends the message to `payment.commands`, and tries again if Kafka is down.

### Tests

Needs Postgres and Kafka (`docker compose up -d --wait`) and the user-secrets. The tests start the services in-process. Stop your own running services before `checkout.tests`, because they would handle its messages. It leaves its orders in the development database.

```sh
dotnet test --project reservation.tests
dotnet test --project checkout.tests
```


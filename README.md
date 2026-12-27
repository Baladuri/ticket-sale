# ticket-sale

A learning project for system design: a flash-sale seat ticketing system. It is built with .NET 10, Postgres, Kafka (KRaft) and Angular. Three services (reservation, orders, payment) each own their own database and communicate only through Kafka events. The Angular web app talks to the services over HTTP.

## Architecture

_TODO_

## How to run

Requires Docker. `docker-compose.yml` runs Kafka and Postgres.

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

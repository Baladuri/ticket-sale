# ticket-sale

A learning project for system design: a flash-sale seat ticketing system. It is built with .NET 10, Postgres, Kafka (KRaft) and Angular. Three services (reservation, orders, payment) each own their own database and communicate only through Kafka events. The Angular web app talks to the services over HTTP.

## Architecture

_TODO_

## How to run

Requires Docker. Kafka runs from `docker-compose.yml`. Apps on the host connect to `localhost:9092`, containers on the compose network to `kafka:29092`. Postgres is not part of the compose file.

```sh
docker compose up -d      # start Kafka
docker compose logs -f kafka
docker compose down       # stop it (topics and messages are deleted)
```

Smoke test (uses the container listener):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic smoke-test
echo hello | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic smoke-test
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic smoke-test --from-beginning --max-messages 1
```

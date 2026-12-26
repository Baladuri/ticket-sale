# ticket-sale
Learning project for system design. Stack: .NET 10, Postgres, Kafka (KRaft), Angular.
Services: reservation, orders, payment. Each owns its own database and talks to the others only through Kafka. HTTP is only from the browser to a service.

Rules
- No shared domain classes between services. Event contracts only.
- No cross-database queries.
- Seat correctness lives in Postgres: one conditional UPDATE for holds, UNIQUE(event_id, seat_id) for sold tickets.
- Tests before features. Each week ends with a passing test.
- No secrets in git. Use environment variables or user-secrets.
- Keep it simple. No extra libraries unless asked. No MassTransit, MediatR or AutoMapper (licensing).
- I am learning: for core logic (hold query, outbox, saga), explain first and let me write it. Review my code instead of writing it, unless I ask.

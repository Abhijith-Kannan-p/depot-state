# depot-state (Condense transform)

Reads raw depot events from Kafka, checks every one, tracks each bus, and writes
three streams: **state** (what we believe about each bus and the depot),
**alerts** (battery warnings, only when a level changes) and **dead letters**
(messages refused, with the reason). Python 3.12, one dependency
(confluent-kafka). Entry point: `python main.py`.

## Settings (ENVs)

| ENV | Required | Example | Meaning |
|---|---|---|---|
| BOOTSTRAP_SERVERS | yes | 20.219.168.118:9093 | Where the Kafka broker is |
| SECURITY_PROTOCOL | no | SASL_PLAINTEXT | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL |
| SASL_MECHANISM | with SASL | SCRAM-SHA-512 | Login method |
| SASL_USERNAME | with SASL | chameleon | Kafka user |
| SASL_PASSWORD | with SASL | (secret) | Kafka password. Mark as masked |
| INPUT_TOPIC | yes | chameleon_bsafe_in | Raw events to read |
| STATE_TOPIC | yes | chameleon_bsafe_state | Bus, charger and grid state out |
| ALERTS_TOPIC | yes | chameleon_bsafe_alerts | Battery warnings out |
| DEAD_TOPIC | yes | chameleon_bsafe_dead | Refused messages out |
| GROUP_ID | no | chameleon_depot_state | Reader name Kafka remembers progress under (must start with chameleon_ on the sandbox) |
| OFFSET_RESET | no | earliest | Where to start on the very first run: earliest or latest |
| ALLOWED_LATENESS_S | no | 30 | How far out of order an event may be before it is refused |
| SWEEP_EVERY_S | no | 60 | How often (event time) quiet buses get a refreshed state |
| STATS_EVERY_S | no | 15 | How often a progress line is logged |
| MAX_MESSAGES | no | 0 | Stop after N messages (0 = run forever; for tests) |

The password is never logged. A wrong setting stops the app at once with a
message listing every problem.

## What you should see in the logs

    starting: in=chameleon_bsafe_in state=chameleon_bsafe_state alerts=... group=chameleon_depot_state ...
    stats: read=1200 accepted=1200 dup=0 dead=0 states=1090 alerts=2 buses=40

Delivery is at-least-once: after a restart a few recent events may be read again,
which only repeats a full state snapshot and is harmless.

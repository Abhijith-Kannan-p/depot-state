"""depot-state: the Condense transform that turns raw depot events into state,
alerts and dead letters.

In plain terms:
  1. Reads its settings from environment variables (ENVs).
  2. Consumes events from INPUT_TOPIC (a consumer = something that reads a topic;
     its GROUP_ID is the name Kafka uses to remember how far it has read).
  3. Feeds each event to core.state.StateEngine, which validates it, tracks every
     bus, and returns state / alert / dead-letter messages.
  4. Publishes those to STATE_TOPIC, ALERTS_TOPIC and DEAD_TOPIC.

Delivery guarantee: at-least-once. If the app restarts it may re-read a few
recent events; duplicates are dropped by the engine's duplicate memory only for
events seen since the restart, so a state document can repeat. That is harmless
because each state document is a full snapshot, not an increment.

Secrets (SASL_PASSWORD) come from masked ENVs and are never logged.
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional, Protocol

from core.state import ALERTS, DEADLETTER, STATE, StateEngine

log = logging.getLogger("depot-state")


class ConfigError(ValueError):
    """Raised with a list of every problem, so one deploy attempt finds them all."""


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str
    input_topic: str
    state_topic: str
    alerts_topic: str
    dead_topic: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = ""
    group_id: str = "chameleon_depot_state"
    offset_reset: str = "earliest"        # first start: read what the topic still holds
    allowed_lateness_s: float = 30.0
    sweep_every_s: float = 60.0
    stats_every_s: float = 15.0
    max_messages: int = 0                 # 0 = run until stopped (tests use a number)

    @staticmethod
    def from_env(env: Mapping[str, str]) -> "Config":
        problems: List[str] = []

        def get(name: str, default: str = "") -> str:
            return env.get(name, default).strip()

        def need(name: str) -> str:
            v = get(name)
            if not v:
                problems.append(f"{name} is required")
            return v

        def num(name: str, default: float, lo: float, hi: float, cast=float):
            raw = get(name)
            if raw == "":
                return cast(default)
            try:
                v = cast(raw)
            except ValueError:
                problems.append(f"{name}={raw!r} is not a number")
                return cast(default)
            if not (lo <= v <= hi):
                problems.append(f"{name}={v} outside [{lo}, {hi}]")
            return v

        bootstrap = need("BOOTSTRAP_SERVERS")
        topics = [need(n) for n in ("INPUT_TOPIC", "STATE_TOPIC", "ALERTS_TOPIC", "DEAD_TOPIC")]
        proto = get("SECURITY_PROTOCOL", "PLAINTEXT").upper()
        if proto not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
            problems.append(f"SECURITY_PROTOCOL={proto!r} not one of PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL")
        mech = get("SASL_MECHANISM")
        if proto.startswith("SASL") and not (mech and get("SASL_USERNAME") and get("SASL_PASSWORD")):
            problems.append("SASL_MECHANISM, SASL_USERNAME and SASL_PASSWORD are required with a SASL protocol")
        reset = get("OFFSET_RESET", "earliest").lower()
        if reset not in ("earliest", "latest"):
            problems.append(f"OFFSET_RESET={reset!r} must be earliest or latest")
        cfg = Config(
            bootstrap_servers=bootstrap, input_topic=topics[0], state_topic=topics[1],
            alerts_topic=topics[2], dead_topic=topics[3], security_protocol=proto,
            sasl_mechanism=mech, sasl_username=get("SASL_USERNAME"),
            sasl_password=get("SASL_PASSWORD"),
            group_id=get("GROUP_ID", "chameleon_depot_state"), offset_reset=reset,
            allowed_lateness_s=num("ALLOWED_LATENESS_S", 30.0, 0.0, 86400.0),
            sweep_every_s=num("SWEEP_EVERY_S", 60.0, 1.0, 86400.0),
            stats_every_s=num("STATS_EVERY_S", 15.0, 1.0, 86400.0),
            max_messages=num("MAX_MESSAGES", 0, 0, 10**12, int))
        if problems:
            raise ConfigError("; ".join(problems))
        return cfg

    def kafka_conf(self) -> Dict[str, object]:
        conf: Dict[str, object] = {"bootstrap.servers": self.bootstrap_servers,
                                   "security.protocol": self.security_protocol,
                                   "client.id": "depot-state"}
        if self.security_protocol.startswith("SASL"):
            conf.update({"sasl.mechanism": self.sasl_mechanism,
                         "sasl.username": self.sasl_username,
                         "sasl.password": self.sasl_password})
        return conf

    def safe_summary(self) -> str:
        return (f"in={self.input_topic} state={self.state_topic} alerts={self.alerts_topic} "
                f"dead={self.dead_topic} group={self.group_id} reset={self.offset_reset} "
                f"lateness={self.allowed_lateness_s}s protocol={self.security_protocol}")


# ---------------------------------------------------------------- transport
class Source(Protocol):
    def poll(self, timeout: float) -> Optional[bytes]: ...
    def close(self) -> None: ...


class Sink(Protocol):
    def send(self, topic: str, key: str, value: bytes) -> None: ...
    def flush(self) -> None: ...


class KafkaSource:
    def __init__(self, cfg: Config):
        from confluent_kafka import Consumer          # lazy: tests need no Kafka
        conf = cfg.kafka_conf()
        conf.update({"group.id": cfg.group_id, "auto.offset.reset": cfg.offset_reset,
                     "enable.auto.commit": True, "auto.commit.interval.ms": 3000})
        self._c = Consumer(conf)
        self._c.subscribe([cfg.input_topic])

    def poll(self, timeout: float) -> Optional[bytes]:
        msg = self._c.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            log.warning("consumer error: %s", msg.error())
            return None
        return msg.value()

    def close(self) -> None:
        self._c.close()


class KafkaSink:
    def __init__(self, cfg: Config):
        from confluent_kafka import Producer
        conf = cfg.kafka_conf()
        conf.update({"acks": "all", "linger.ms": 20, "compression.type": "lz4"})
        self._p = Producer(conf)
        self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            log.warning("delivery failed: %s", err)

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._p.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                break
            except BufferError:
                self._p.poll(0.2)
        self._p.poll(0)

    def flush(self) -> None:
        self._p.flush(10)


# ---------------------------------------------------------------- the loop
def run(cfg: Config, source: Source, sink: Sink, engine: Optional[StateEngine] = None,
        should_stop: Callable[[], bool] = lambda: False,
        clock: Callable[[], float] = time.monotonic) -> StateEngine:
    engine = engine or StateEngine(allowed_lateness_s=cfg.allowed_lateness_s,
                                   sweep_every_s=cfg.sweep_every_s)
    topics = {STATE: cfg.state_topic, ALERTS: cfg.alerts_topic, DEADLETTER: cfg.dead_topic}
    log.info("starting: %s", cfg.safe_summary())
    seen, last_stats = 0, clock()
    while not should_stop():
        raw = source.poll(1.0)
        if raw is not None:
            seen += 1
            try:
                outs = engine.process(raw)
            except Exception:                       # one bad event must never stop the stream
                log.exception("engine failed on one message; sent to dead letters")
                outs = [(DEADLETTER, "engine-error", b'{"reason":"engine error"}')]
            for kind, key, value in outs:
                sink.send(topics[kind], key, value)
        now = clock()
        if now - last_stats >= cfg.stats_every_s:
            last_stats = now
            c = engine.count
            log.info("stats: read=%d accepted=%d dup=%d dead=%d states=%d alerts=%d buses=%d",
                     seen, c.accepted, c.duplicates, c.dead, c.states, c.alerts, len(engine.vehicles))
        if cfg.max_messages and seen >= cfg.max_messages:
            break
    sink.flush()
    source.close()
    c = engine.count
    log.info("stopped: read=%d accepted=%d dup=%d dead=%d states=%d alerts=%d",
             seen, c.accepted, c.duplicates, c.dead, c.states, c.alerts)
    return engine


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    try:
        cfg = Config.from_env(os.environ)
    except ConfigError as e:
        log.error("bad configuration: %s", e)
        return 2
    stop = {"flag": False}

    def _stop(*_a):
        stop["flag"] = True
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    run(cfg, KafkaSource(cfg), KafkaSink(cfg), should_stop=lambda: stop["flag"])
    return 0


if __name__ == "__main__":
    sys.exit(main())

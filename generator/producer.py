"""
Producer Kafka - Générateur de données patients simulées
Simule les arrivées aux urgences hospitalières en temps réel
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ── Configuration ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC             = os.environ.get("KAFKA_TOPIC", "urgences-events")
EVENTS_PER_MINUTE       = int(os.environ.get("EVENTS_PER_MINUTE", "10"))

# ── Données simulées ────────────────────────────────────────────────────────────
SERVICES = [
    "Cardiologie",
    "Traumatologie",
    "Pédiatrie",
    "Neurologie",
    "Pneumologie",
    "Urgences Générales",
]

STATUSES = ["waiting", "in_treatment"]

# Poids pour simuler des pics naturels (heures de pointe)
RUSH_HOURS = {7, 8, 9, 17, 18, 19, 20}  # Heures de pointe habituelles


def get_event_multiplier() -> float:
    """Retourne un multiplicateur selon l'heure (simulation des pics)."""
    current_hour = datetime.now().hour
    if current_hour in RUSH_HOURS:
        return random.uniform(2.0, 3.5)
    return random.uniform(0.5, 1.2)


def generate_patient_event() -> dict:
    """Génère un événement patient aléatoire réaliste."""
    service  = random.choice(SERVICES)
    severity = random.choices(
        population=[1, 2, 3, 4, 5],
        weights=[10, 25, 35, 20, 10],  # Gravité 3 la plus fréquente
    )[0]

    # Temps d'attente inversement proportionnel à la gravité
    base_wait = max(0, int(random.gauss(30, 15)))
    wait_time = max(0, base_wait - (severity - 1) * 8)

    return {
        "patient_id":    str(uuid.uuid4()),
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "service":       service,
        "severity":      severity,
        "age":           int(random.gauss(45, 20)),  # Âge moyen 45 ans
        "wait_time_min": wait_time,
        "status":        random.choices(STATUSES, weights=[70, 30])[0],
    }


def create_producer(retries: int = 15, delay: int = 5) -> KafkaProducer:
    """Crée un producer Kafka avec retry automatique au démarrage."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
                max_block_ms=10_000,
            )
            logger.info(" Connecté à Kafka : %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            logger.warning(
                "⏳ Kafka non disponible (tentative %d/%d). Retry dans %ds…",
                attempt, retries, delay,
            )
            time.sleep(delay)

    raise RuntimeError(" Impossible de se connecter à Kafka après %d tentatives." % retries)


def on_send_error(exc):
    logger.error(" Erreur envoi Kafka : %s", exc)


def run():
    """Boucle principale du producer."""
    producer = create_producer()

    interval_sec = 60.0 / EVENTS_PER_MINUTE
    sent_count = 0

    logger.info(" Démarrage — %d événements/min → topic '%s'", EVENTS_PER_MINUTE, KAFKA_TOPIC)

    try:
        while True:
            multiplier = get_event_multiplier()
            # Durant un pic, envoie plusieurs événements d'affilée
            batch_size = max(1, int(multiplier * random.uniform(0.8, 1.2)))

            for _ in range(batch_size):
                event = generate_patient_event()
                producer.send(
                    KAFKA_TOPIC,
                    key=event["service"],
                    value=event,
                ).add_errback(on_send_error)
                sent_count += 1

            producer.flush()

            if sent_count % 50 == 0:
                logger.info(" %d événements envoyés (multiplier=%.2f)", sent_count, multiplier)

            time.sleep(interval_sec)

    except KeyboardInterrupt:
        logger.info(" Arrêt du générateur.")
    finally:
        producer.close()
        logger.info(" Producer fermé proprement.")


if __name__ == "__main__":
    run()

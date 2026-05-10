#  Surveillance en temps réel des urgences hospitalières

## Stack technique
| Composant | Rôle |
|-----------|------|
| **Kafka** | Bus de messages — réception des événements patients |
| **Spark Streaming** | Agrégation + détection de pics (+50 % vs moyenne glissante) |
| **PostgreSQL** | Stockage des agrégats, événements bruts et alertes |
| **MinIO** | Archivage des données brutes en Parquet |
| **Flask** | Dashboard web temps réel |

---

## Lancement du projet

### Pré-requis
- Docker Desktop ≥ 24
- Docker Compose v2 (`docker compose version`)
- 4 Go de RAM minimum disponibles pour Docker

### Démarrage complet

```bash
# Cloner / se placer dans le dossier
cd hospital_monitoring

# Construire et démarrer tous les services
docker compose up --build

# En arrière-plan :
docker compose up --build -d
```

### Accès aux interfaces
| Service | URL |
|---------|-----|
| **Dashboard Flask** | http://localhost:5000 |
| **MinIO Console** | http://localhost:9001 (minioadmin / minioadmin123) |
| **PostgreSQL** | localhost:5432 (hospital_user / hospital_pass / hospital_db) |

---

## Arrêt et nettoyage

```bash
# Arrêter les services (conserve les données)
docker compose down

# Arrêter ET supprimer les volumes (repart à zéro)
docker compose down -v
```

---

## Vérification

```bash
# Voir les logs d'un service spécifique
docker compose logs -f generator
docker compose logs -f spark
docker compose logs -f flask

# Voir tous les logs
docker compose logs -f
```

---

## Structure du projet

```
hospital_monitoring/
├── docker-compose.yml
├── postgres/
│   └── init.sql              # Schéma de la base de données
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py           # Générateur de données Kafka
├── spark/
│   ├── Dockerfile
│   └── streaming_job.py      # Job Spark Streaming
└── flask_app/
    ├── Dockerfile
    ├── requirements.txt
    ├── app.py                # Application Flask (API + serveur)
    └── templates/
        └── index.html        # Dashboard web
```

---

## Variables d'environnement configurables

Dans `docker-compose.yml` :

| Variable | Défaut | Description |
|----------|--------|-------------|
| `EVENTS_PER_MINUTE` | `10` | Fréquence de génération des patients |
| `WINDOW_DURATION_SEC` | `60` | Durée d'une fenêtre Spark (secondes) |
| `SPIKE_THRESHOLD_RATIO` | `1.5` | Seuil de détection de pic (+50 %) |
| `REFRESH_INTERVAL_MS` | `5000` | Rafraîchissement du dashboard (ms) |
pour le lancement de la plateforme
http://localhost:5000
Page de connexion: admin , password :admin123
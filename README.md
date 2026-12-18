# ⛽ Fuel Data Lake : « Faut-il faire le plein maintenant ? »

Projet Big Data : une architecture **Data Lake** complète (ingestion → formatage → combinaison →
exposition), orchestrée par **Airflow**, transformée avec **Spark**, stockée sur un **stockage S3
distribué (SeaweedFS)** et exposée dans **Elasticsearch / Kibana**.

On croise les prix quotidiens des ~9 800 stations-service françaises avec le cours du pétrole
Brent, le taux de change EUR/USD et le calendrier (vacances scolaires, jours fériés) pour
répondre à trois questions :

1. **Où faire le plein ?** Les stations les moins chères et celles qui sont anormalement chères par rapport à
   leur département (surcoût d'un plein de 50 L).
2. **Les prix à la pompe suivent-ils le pétrole ?** L'écart pompe − Brent en €/L met en évidence l'effet
   « fusée et plume » : les hausses se répercutent vite, les baisses lentement.
3. **Faut-il faire le plein maintenant ou attendre ?** Un modèle ML (Gradient-Boosted Trees, Spark MLlib)
   prévoit la variation du prix médian à **J+7** par département et par carburant. Il est évalué
   face à une baseline « le prix ne bouge pas ».

## Démarrage (une seule commande)

Prérequis : Docker Desktop avec au moins 6 Go de RAM alloués.

```bash
docker compose up -d
```

C'est tout : **aucune clé d'API n'est nécessaire**, toutes les sources sont ouvertes. Au premier
démarrage, l'image Airflow est construite (Java, PySpark, connecteur S3A), puis le DAG
`fuel_prices_datalake` démarre **automatiquement** et rattrape les `BACKFILL_DAYS` derniers jours
(30 par défaut, comptez environ 45 min) pour constituer l'historique du modèle. Ensuite, il tourne
tous les jours à 02:00 UTC.

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Kibana (dashboard) | http://localhost:5601/app/dashboards#/view/fuel-dashboard | aucun |
| Stockage S3 (SeaweedFS) | API http://localhost:8333 · navigateur http://localhost:8888/buckets/datalake/ | clés dans `seaweedfs/s3.json` |
| Elasticsearch | http://localhost:9200 | aucun |

### Configuration (facultative)

Copiez `.env.example` vers `.env` pour modifier :
- `BACKFILL_DAYS` : nombre de jours rattrapés au premier démarrage ;
- `ALERT_WEBHOOK_URL` : webhook Slack, Discord ou Teams qui reçoit les alertes d'échec ou de SLA ;
- les identifiants Airflow.

### Lancer, relancer ou backfiller le DAG

- Depuis l'UI Airflow : bouton ▶ « Trigger DAG » sur `fuel_prices_datalake`.
- En ligne de commande, pour backfiller une période passée (idempotent, sans doublon) :

```bash
docker compose exec airflow-scheduler airflow dags backfill -s 2026-10-01 -e 2026-10-31 --reset-dagruns fuel_prices_datalake
```

- Pour lancer un job seul, pour une date donnée :

```bash
docker compose exec airflow-scheduler python -m datalake.jobs.format_fuel_prices --date 2026-11-30
```

### Arrêter et repartir de zéro

```bash
docker compose down      # arrête (les données sont conservées dans les volumes)
docker compose down -v   # arrête et supprime toutes les données
```

## Architecture

```
            ┌──────────────── Airflow DAG fuel_prices_datalake (quotidien) ────────────────┐
 Internet   │   RAW (fichiers bruts)     FORMATTED (Parquet, UTC, DQ)      USAGE (Parquet)  │   Exposition
            │                                                                              │
 roulez-eco ├─▶ fuel_prices_daily .zip ─▶ fuel_prices ───────────┐                         │
 (prix/jour)│                                                     ├─▶ station_price ───────┼─▶ fuel-stations-latest
 FRED Brent ├─▶ brent_daily .csv ───────▶ brent_daily ──┐        │   market_daily ────────┼─▶ fuel-market-daily
 BCE EUR/USD├─▶ eur_usd_daily .csv ─────▶ eur_usd_daily ├─────────┤   daily_context ───────┼─▶ fuel-context-daily
 Jours fér. ├─▶ public_holidays .json ──▶ public_holidays│        │        │               │
 Vacances   ├─▶ school_holidays .json ──▶ school_holidays┘        │        ▼  Spark MLlib  │
            │                                                     │   price_forecast ──────┼─▶ fuel-forecast(-latest)
            │                                                     │   model_metrics ───────┼─▶ fuel-model-metrics
            └──────────────────────────── stockage : SeaweedFS (S3) ─────────────────────────┘   └─▶ Kibana
```

### Tâches du DAG

```
ingest_fuel_prices ──▶ format_fuel_prices ─┐
ingest_brent_eurusd ─┐                     ├─▶ combine_fuel_market ─▶ forecast_prices ─▶ index_elasticsearch ─▶ setup_kibana_dashboard
ingest_calendars ────┴▶ format_context ────┘
```

### Organisation du Data Lake

Bucket `datalake`, convention `<layer>/<group>/<dataEntity>/<dateVersion>/<fichier>` :

```
raw/roulez_eco/fuel_prices_daily/2026-11-30/PrixCarburants_quotidien_20261130.zip
raw/fred/brent_daily/2026-11-30/DCOILBRENTEU.csv
raw/ecb/eur_usd_daily/2026-11-30/eur_usd.csv
raw/gouv/public_holidays/2026-11-30/holidays_2026.json
raw/education/school_holidays/2026-11-30/school_holidays.json
formatted/roulez_eco/fuel_prices/2026-11-30/part-00000-….parquet
formatted/fred/brent_daily/2026-11-30/…
usage/fuel_market/station_price/2026-11-30/…
usage/fuel_market/market_daily/2026-11-30/…
usage/fuel_market/daily_context/2026-11-30/…
usage/fuel_market/price_forecast/2026-11-30/…
usage/fuel_market/model_metrics/2026-11-30/…
```

### Sources de données

| Source | Contenu | Fréquence | Licence |
|---|---|---|---|
| [donnees.roulez-eco.fr](https://www.prix-carburants.gouv.fr/rubrique/opendata/) | Prix de toutes les stations (XML zippé, environ 33 000 prix par jour) | quotidienne, avec historique | Licence Ouverte Etalab |
| [FRED, série DCOILBRENTEU](https://fred.stlouisfed.org/series/DCOILBRENTEU) | Brent spot en USD/baril (source : EIA) | quotidienne (jours ouvrés) | domaine public |
| [BCE Data API](https://data.ecb.europa.eu/) | Taux de référence EUR/USD | quotidienne (jours ouvrés) | réutilisation libre |
| [calendrier.api.gouv.fr](https://calendrier.api.gouv.fr/) | Jours fériés en métropole | annuelle | Licence Ouverte |
| [data.education.gouv.fr](https://data.education.gouv.fr/explore/dataset/fr-en-calendrier-scolaire/) | Vacances scolaires (zones A, B, C) | annuelle | Licence Ouverte |

**RGPD** : aucune donnée personnelle n'est collectée. Les stations sont des points de vente
identifiés par leur adresse commerciale.

## Qualité, idempotence et supervision

- **Contrôles qualité entre les couches** (`src/datalake/quality.py`) : non-vide, non-null, unicité des clés,
  plages de valeurs et ratios minimaux (par exemple ≥ 98 % de prix valides, ≥ 99 % de stations rattachées
  à un département). Au moindre échec, la tâche échoue avec un message `[DQ] KO …` explicite et la couche
  suivante n'est pas alimentée.
- **Idempotence** : chaque tâche écrit dans un chemin dérivé de `ds` en mode `overwrite`, et les documents
  Elasticsearch ont des `_id` déterministes. Relancer une date remplace ses données, sans jamais les dupliquer.
- **Backfill** : le fichier quotidien de roulez-eco existe pour les dates passées, et les sources macro
  sont requêtées par plage de dates. Une date sans fichier publié donne une tâche *skipped*, pas un échec.
- **Alerting** : un `on_failure_callback` et un `sla_miss_callback` (SLA de 2 h) écrivent dans les logs et,
  si `ALERT_WEBHOOK_URL` est défini, envoient l'alerte au webhook. Chaque tâche a aussi 2 retries.

## Arborescence

```
docker-compose.yml          services : postgres, s3 (SeaweedFS), elasticsearch, kibana, airflow
airflow/Dockerfile          Airflow 2.10 + Java + PySpark 3.5 + connecteur hadoop-aws
dags/fuel_prices_datalake.py
src/datalake/
  config.py                 sources, convention de nommage du lake
  storage.py, spark.py      accès S3 (boto3) et SparkSession s3a://
  quality.py                contrôles qualité
  alerting.py               callbacks d'alerte Airflow
  referential.py            départements → nom, région
  jobs/                     ingest_* | format_* | combine_fuel_market | forecast_prices | index_elasticsearch | setup_kibana
kibana/build_dashboard.py   génère kibana/dashboard.ndjson (visualisations, carte, dashboard)
seaweedfs/s3.json           identifiants du stockage S3
docs/                       rapport et script de la vidéo
```

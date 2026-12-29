# Projet Big Data : prix des carburants en France

Pipeline de données qui collecte chaque jour les prix des stations-service françaises, les croise avec le
cours du Brent, le taux EUR/USD et le calendrier, et prévoit l'évolution du prix à 7 jours par département
et par carburant.

Airflow, Spark, SeaweedFS (S3), Parquet, Elasticsearch, Kibana, Docker Compose. Le rapport est dans
[docs/rapport.pdf](docs/rapport.pdf).

![Tableau de bord Kibana](docs/dashboard.png)

## Lancement

Prérequis : Docker Desktop, avec au moins 6 Go de mémoire alloués (8 Go recommandés). Aucune clé d'API n'est
nécessaire.

```bash
git clone https://github.com/lhucynahsu/fuel-prices-datalake.git
cd fuel-prices-datalake
docker compose up -d
```

Le DAG `fuel_prices_datalake` démarre automatiquement et traite les 30 derniers jours (une à deux heures),
puis s'exécute chaque jour à 02:00 UTC.

| Service | Adresse | Identifiants |
|---|---|---|
| Tableau de bord Kibana | http://localhost:5601/app/dashboards#/view/fuel-dashboard | – |
| Airflow | http://localhost:8080 | admin / admin |
| Contenu du Data Lake | http://localhost:8888/buckets/data/ | – |

Lancer le DAG à la main : dans Airflow, ouvrir `fuel_prices_datalake` et cliquer sur « Trigger DAG » (bouton ▶), ou
`docker compose exec airflow-scheduler airflow dags trigger fuel_prices_datalake`

Rejouer une période passée (adapter les dates) :
`docker compose exec airflow-scheduler airflow dags backfill -s 2026-12-10 -e 2026-12-20 --reset-dagruns fuel_prices_datalake`

Le site des prix ne garde en ligne que les 31 derniers jours environ : les dates plus anciennes sont ignorées (tâches
« skipped »).

Configuration facultative (mot de passe Airflow, nombre de jours rattrapés, webhook d'alerte) : copier `.env.example`
en `.env` et modifier les valeurs avant le démarrage.

## Architecture

```
ingest_fuel_prices  ──> format_fuel_prices ─┐
ingest_brent_eurusd ─┐                      ├─> combine_fuel_market ─> forecast_prices ─> index_elasticsearch ─> setup_kibana_dashboard
ingest_calendars ────┴> format_context ─────┘
```

Les données sont rangées dans le bucket `data` en trois couches, selon la convention
`data/couche/groupe/entité/date/` (par exemple `data/raw/roulez_eco/fuel_prices_daily/2026-11-30/`) :
**raw** (fichiers d'origine), **formatted** (Parquet, dates en UTC) et **usage** (tables croisées et
prévisions, indexées dans Elasticsearch).

Le code de chaque tâche se trouve dans `src/datalake/jobs/`, et les contrôles qualité dans
`src/datalake/quality.py`.

## Auteurs

Lucas Huynh et Kiara Tarel (ISEP, 2026-2027)

# Projet Big Data : prix des carburants en France

Pipeline de données qui collecte chaque jour les prix des stations-service françaises, les croise avec le
cours du Brent, le taux EUR/USD et le calendrier (jours fériés, vacances scolaires), puis :

- compare chaque station aux autres stations de son département et signale celles qui sont anormalement chères ;
- mesure l'écart entre le prix à la pompe et le prix du pétrole ;
- prévoit l'évolution du prix médian à 7 jours par département et par carburant (modèle GBT de Spark MLlib,
  comparé à une prévision de persistance).

Technologies : Airflow, Spark (PySpark), SeaweedFS (stockage compatible S3), Parquet, Elasticsearch, Kibana,
Docker Compose.

Le rapport est dans [docs/rapport.pdf](docs/rapport.pdf).

![Tableau de bord Kibana](docs/dashboard.png)

## Lancement

Prérequis : Docker Desktop, avec au moins 6 Go de mémoire alloués (8 Go recommandés). Aucune clé d'API n'est
nécessaire.

```bash
git clone https://github.com/lhucynahsu/fuel-prices-datalake.git
cd fuel-prices-datalake
docker compose up -d
```

Au premier lancement, l'image Airflow est construite, puis le DAG `fuel_prices_datalake` démarre
automatiquement et traite les 30 derniers jours (variable `BACKFILL_DAYS`) afin de constituer l'historique
utilisé par le modèle. Cela prend entre une et deux heures sur un ordinateur portable ; le tableau de bord se
remplit au fur et à mesure. Le DAG s'exécute ensuite tous les jours à 02:00 UTC.

| Service | Adresse | Identifiants |
|---|---|---|
| Tableau de bord Kibana | http://localhost:5601/app/dashboards#/view/fuel-dashboard | – |
| Airflow | http://localhost:8080 | admin / admin |
| Contenu du Data Lake | http://localhost:8888/buckets/datalake/ | – |
| Elasticsearch | http://localhost:9200 | – |

Pour rejouer une période passée (les données d'une date sont remplacées, sans doublon) :

```bash
docker compose exec airflow-scheduler airflow dags backfill -s 2026-10-01 -e 2026-10-31 --reset-dagruns fuel_prices_datalake
```

Le fichier `.env.example` liste les paramètres facultatifs (nombre de jours rattrapés, webhook d'alerte,
identifiants Airflow). Pour arrêter : `docker compose down` (les données sont conservées) ou
`docker compose down -v` (les données sont supprimées).

## Architecture

```
ingest_fuel_prices  ──> format_fuel_prices ─┐
ingest_brent_eurusd ─┐                      ├─> combine_fuel_market ─> forecast_prices ─> index_elasticsearch ─> setup_kibana_dashboard
ingest_calendars ────┴> format_context ─────┘
```

- **raw** : fichiers téléchargés, conservés tels quels (zip, csv, json) ;
- **formatted** : tables Parquet typées, dates en UTC, contrôles qualité ;
- **usage** : tables croisées (prix par station, marché par département, contexte, prévisions, métriques du
  modèle), indexées dans Elasticsearch.

Les fichiers sont rangés dans le bucket `datalake` selon la convention `couche/groupe/entité/date/` :

```
raw/roulez_eco/fuel_prices_daily/2026-11-30/PrixCarburants_quotidien_20261130.zip
raw/fred/brent_daily/2026-11-30/DCOILBRENTEU.csv
raw/ecb/eur_usd_daily/2026-11-30/eur_usd.csv
raw/gouv/public_holidays/2026-11-30/holidays_2026.json
raw/education/school_holidays/2026-11-30/school_holidays.json
formatted/roulez_eco/fuel_prices/2026-11-30/*.parquet
usage/fuel_market/{station_price,market_daily,daily_context,price_forecast,model_metrics}/2026-11-30/*.parquet
```

Chaque job vérifie ses données avant de les écrire (`src/datalake/quality.py`) et s'arrête en cas
d'anomalie. Les écritures se font par date en mode écrasement et les documents Elasticsearch ont des
identifiants déterministes, ce qui rend les exécutions idempotentes. Les échecs et les dépassements de SLA sont
signalés dans les logs et, si `ALERT_WEBHOOK_URL` est renseignée, sur un webhook.

## Sources

| Source | Contenu | Fréquence | Licence |
|---|---|---|---|
| [donnees.roulez-eco.fr](https://www.prix-carburants.gouv.fr/rubrique/opendata/) | Prix de toutes les stations | quotidienne | Licence Ouverte |
| [FRED (DCOILBRENTEU)](https://fred.stlouisfed.org/series/DCOILBRENTEU) | Prix du Brent | quotidienne | domaine public |
| [BCE](https://data.ecb.europa.eu/) | Taux EUR/USD | quotidienne | réutilisation libre |
| [calendrier.api.gouv.fr](https://calendrier.api.gouv.fr/) | Jours fériés | annuelle | Licence Ouverte |
| [data.education.gouv.fr](https://data.education.gouv.fr/explore/dataset/fr-en-calendrier-scolaire/) | Vacances scolaires | annuelle | Licence Ouverte |

Les données ne contiennent aucune information personnelle.

## Résultats (30 jours, du 2 novembre au 1er décembre 2026)

| Indicateur | Valeur |
|---|---|
| Erreur absolue moyenne à 7 jours, modèle / persistance | 1,96 / 3,80 centimes par litre |
| Sens de variation correctement prévu | 92 % |
| Médiane du gazole, Loire-Atlantique / Paris | 1,959 / 2,213 euros par litre |
| Surcoût moyen du gazole sur autoroute | 16,5 centimes par litre |
| Stations signalées comme anormalement chères | 1 958 couples station-carburant |

Le détail et les limites de ces résultats sont présentés dans le rapport.

## Organisation du dépôt

```
docker-compose.yml            services : postgres, s3 (SeaweedFS), elasticsearch, kibana, airflow
airflow/                      image Airflow avec Java, PySpark et le connecteur hadoop-aws
dags/fuel_prices_datalake.py  DAG
src/datalake/                 configuration, accès au stockage, Spark, contrôles qualité, alertes
src/datalake/jobs/            un script par tâche du DAG
kibana/                       tableau de bord (généré par build_dashboard.py)
seaweedfs/s3.json             identifiants du stockage S3 local
docs/                         rapport et capture du tableau de bord
```

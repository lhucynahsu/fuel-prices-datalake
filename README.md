# ⛽ Faut-il faire le plein maintenant ?

**Projet Big Data** : un Data Lake de bout en bout qui croise les **prix quotidiens des ~9 800 stations-service
françaises** avec le **pétrole Brent**, le **taux EUR/USD** et les **vacances / jours fériés**. Il répond à trois questions :

1. **Où faire le plein ?** Il classe chaque station par rapport à son département et détecte les stations
   anormalement chères, avec le surcoût chiffré sur un plein de 50 L.
2. **La pompe suit-elle le pétrole ?** Il suit l'écart entre le prix à la pompe et le Brent en €/L (effet « fusée et plume »).
3. **Faut-il faire le plein maintenant ou attendre ?** Un modèle de machine learning (Gradient-Boosted Trees,
   Spark MLlib) prévoit le prix à **J+7** par département et par carburant. Il est évalué face à une baseline.

`Airflow` · `Spark (PySpark)` · `S3 distribué (SeaweedFS)` · `Parquet` · `Elasticsearch` · `Kibana` · `Docker Compose`

![Dashboard Kibana](docs/dashboard.png)

| Résultats sur 30 jours (2 nov. → 1<sup>er</sup> déc. 2026) | |
|---|---|
| Erreur moyenne à J+7 du modèle | **1,96 ct/L**, contre 3,80 ct/L pour la baseline (**−48 %**) |
| Variations prévues dans le bon sens | **92 %** |
| Écart de prix du gazole entre départements | **+25 ct/L** (Loire-Atlantique 1,959 € → Paris 2,213 €) |
| Surcoût du gazole sur autoroute | **+16,5 ct/L** |
| Stations anormalement chères détectées | **1 958**, soit 10 € de surcoût moyen par plein |

<img src="docs/carte.png" alt="Carte des prix du gazole" width="420" align="right">

📄 **Rapport : [docs/rapport.pdf](docs/rapport.pdf)**

La carte ci-contre montre le prix du gazole dans les ~9 800 stations
(vert = moins cher, rouge = plus cher) : on y voit un Ouest moins cher,
et un Est, Paris et la Corse plus chers.

<br clear="right">


---

## Lancer le projet

Prérequis : **Docker Desktop**, avec au moins 6 Go de RAM alloués (8 Go recommandés). **Aucune clé d'API n'est nécessaire** : toutes les sources sont ouvertes.

```bash
git clone https://github.com/lhucynahsu/fuel-prices-datalake.git
cd fuel-prices-datalake
docker compose up -d
```

C'est tout. Le premier lancement construit l'image Airflow (Java, PySpark, connecteur S3), puis le DAG
`fuel_prices_datalake` **démarre tout seul** et rattrape les 30 derniers jours pour constituer
l'historique du modèle. Comptez 1 à 2 h sur un PC portable ; la progression est visible dans Airflow, et le dashboard se remplit au fur et à mesure. Ensuite, le DAG tourne chaque jour à 02:00 UTC.

| Service | URL | Identifiants |
|---|---|---|
| **Dashboard Kibana** | http://localhost:5601/app/dashboards#/view/fuel-dashboard | aucun |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Navigateur du Data Lake | http://localhost:8888/buckets/datalake/ | aucun |
| Elasticsearch | http://localhost:9200 | aucun |

**Relancer ou backfiller** : le bouton ▶ *Trigger DAG* dans Airflow, ou pour une période passée (idempotent, sans doublon) :

```bash
docker compose exec airflow-scheduler airflow dags backfill -s 2026-10-01 -e 2026-10-31 --reset-dagruns fuel_prices_datalake
```

**Configuration facultative** : copiez `.env.example` vers `.env` pour changer le nombre de jours rattrapés
(`BACKFILL_DAYS`), ajouter un webhook d'alerte Slack/Discord (`ALERT_WEBHOOK_URL`) ou modifier les identifiants.

**Arrêter** : `docker compose down` (les données sont conservées) · `docker compose down -v` (tout supprimer).

---

## Architecture

```mermaid
flowchart LR
  subgraph SRC[Sources ouvertes]
    A[roulez-eco<br/>prix des stations<br/>quotidien]
    B[FRED<br/>Brent]
    C[BCE<br/>EUR/USD]
    D[calendrier.api.gouv<br/>jours fériés]
    E[data.education<br/>vacances scolaires]
  end
  subgraph LAKE[Data Lake · SeaweedFS S3 · orchestré par Airflow]
    R[(RAW<br/>zip · csv · json)]
    F[(FORMATTED<br/>Parquet · UTC)]
    U[(USAGE<br/>KPI · anomalies<br/>prévisions J+7)]
  end
  A & B & C & D & E --> R -->|Spark + contrôles qualité| F -->|Spark + MLlib| U --> ES[Elasticsearch] --> K[Kibana]
```

**DAG Airflow** (un run par jour, idempotent) :

```
ingest_fuel_prices  ──▶ format_fuel_prices ─┐
ingest_brent_eurusd ─┐                      ├─▶ combine_fuel_market ─▶ forecast_prices ─▶ index_elasticsearch ─▶ setup_kibana_dashboard
ingest_calendars ────┴▶ format_context ─────┘
```

**Organisation du Data Lake** (bucket `datalake`, convention `<layer>/<group>/<dataEntity>/<date>/`) :

```
raw/roulez_eco/fuel_prices_daily/2026-11-30/PrixCarburants_quotidien_20261130.zip
raw/fred/brent_daily/2026-11-30/DCOILBRENTEU.csv
raw/ecb/eur_usd_daily/2026-11-30/eur_usd.csv
raw/gouv/public_holidays/2026-11-30/holidays_2026.json
raw/education/school_holidays/2026-11-30/school_holidays.json
formatted/roulez_eco/fuel_prices/2026-11-30/*.parquet        (+ brent_daily, eur_usd_daily, holidays…)
usage/fuel_market/station_price/2026-11-30/*.parquet         prix de chaque station vs son département
usage/fuel_market/market_daily/2026-11-30/*.parquet          médianes par département + France
usage/fuel_market/daily_context/2026-11-30/*.parquet         Brent €/L, EUR/USD, calendrier
usage/fuel_market/price_forecast/2026-11-30/*.parquet        prévision J+7 + recommandation
usage/fuel_market/model_metrics/2026-11-30/*.parquet         modèle vs baseline
```

## Sources de données

| Source | Contenu | Fréquence | Licence |
|---|---|---|---|
| [donnees.roulez-eco.fr](https://www.prix-carburants.gouv.fr/rubrique/opendata/) | Prix de toutes les stations (XML zippé, ≈ 33 000 prix par jour) | **quotidienne**, avec historique | Licence Ouverte Etalab |
| [FRED, série DCOILBRENTEU](https://fred.stlouisfed.org/series/DCOILBRENTEU) | Brent spot en USD/baril (source : EIA) | quotidienne | domaine public |
| [BCE Data API](https://data.ecb.europa.eu/) | Taux de référence EUR/USD | quotidienne | réutilisation libre |
| [calendrier.api.gouv.fr](https://calendrier.api.gouv.fr/) | Jours fériés en métropole | annuelle | Licence Ouverte |
| [data.education.gouv.fr](https://data.education.gouv.fr/explore/dataset/fr-en-calendrier-scolaire/) | Vacances scolaires (zones A, B, C) | annuelle | Licence Ouverte |

**RGPD** : aucune donnée personnelle n'est collectée, seulement des points de vente commerciaux.
Les appels HTTP utilisent des retries avec back-off, ce qui respecte les limites de débit des API.

## Qualité, idempotence, supervision

- **Contrôles qualité entre les couches** ([`quality.py`](src/datalake/quality.py)) : volume minimal, absence de nulls, unicité
  des clés, plages de valeurs et ratios minimaux. Au moindre échec, la tâche échoue avec un message `[DQ] KO …` explicite.
- **Idempotence et backfill** : chaque tâche écrit dans un chemin dérivé de la date logique en mode `overwrite`,
  et les documents Elasticsearch ont des `_id` déterministes. Rejouer une date ne crée jamais de doublon.
- **Alerting** : 2 retries par tâche, un callback d'échec et un callback de SLA (2 h), avec envoi optionnel à un webhook.

## Correspondance avec la grille

| Critère | Où le trouver |
|---|---|
| Ingestion de N sources (≥ 1 quotidienne) | `src/datalake/jobs/ingest_*.py` : 5 sources, couche raw |
| Formatage en Parquet avec Spark · dates UTC | [`format_fuel_prices.py`](src/datalake/jobs/format_fuel_prices.py), [`format_context.py`](src/datalake/jobs/format_context.py) |
| Combinaison qui crée de la valeur | [`combine_fuel_market.py`](src/datalake/jobs/combine_fuel_market.py) |
| Indexation Elasticsearch et dashboard | [`index_elasticsearch.py`](src/datalake/jobs/index_elasticsearch.py), [`kibana/`](kibana/) |
| Stockage distribué (S3) | SeaweedFS dans [`docker-compose.yml`](docker-compose.yml), accès Spark en `s3a://` |
| Machine learning avec métrique et baseline | [`forecast_prices.py`](src/datalake/jobs/forecast_prices.py) : GBT vs persistance, MAE, split temporel |
| Nommage du lake · une seule commande | [`config.py`](src/datalake/config.py) · `docker compose up -d` |
| Contrôles qualité · idempotence et backfill · alerting | [`quality.py`](src/datalake/quality.py) · [DAG](dags/fuel_prices_datalake.py) · [`alerting.py`](src/datalake/alerting.py) |

## Structure du dépôt

```
docker-compose.yml            postgres · s3 (SeaweedFS) · elasticsearch · kibana · airflow
airflow/                      image Airflow 2.10 + Java + PySpark 3.5 + connecteur hadoop-aws
dags/fuel_prices_datalake.py  le DAG
src/datalake/                 code du pipeline (config, stockage, Spark, qualité, alertes)
  jobs/                       un fichier par tâche du DAG
kibana/                       dashboard (généré par build_dashboard.py, importé automatiquement)
seaweedfs/s3.json             identifiants du stockage S3 local
docs/                         rapport PDF et captures (dashboard, carte)
```

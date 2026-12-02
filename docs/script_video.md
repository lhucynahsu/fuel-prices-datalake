# Script de la vidéo (≈ 9 min 30)

> À préparer avant d'enregistrer : la stack tourne déjà (`docker compose up -d`) et le backfill est
> terminé. Ouvrez 4 onglets : Airflow (8080), Kibana dashboard (5601), le navigateur du lake
> (http://localhost:8888/buckets/datalake/), et VS Code sur le repo.

---

## 0:00 – 0:45 · Introduction et question métier

**À l'écran** : le titre du dashboard Kibana.

« Le carburant représente environ 1 500 € par an pour un ménage. Les prix changent tous les jours et
diffèrent fortement d'une station à l'autre. Notre projet répond à une question concrète :
**faut-il faire le plein maintenant ou attendre, et où ?** Pour y répondre, on croise les prix de toutes les
stations françaises avec le cours du pétrole, le taux de change et le calendrier des vacances. »

## 0:45 – 2:00 · Sources de données

**À l'écran** : le tableau des sources du README.

- Prix quotidiens des ~9 800 stations (roulez-eco.fr, ministère de l'Économie) : la source rafraîchie chaque jour,
  avec un historique qui permet le backfill.
- Brent (FRED / EIA) et EUR/USD (BCE) : le prix du pétrole en €/litre, principal moteur du prix à la pompe.
- Jours fériés et vacances scolaires : les départs en vacances font monter la demande.
- Points à souligner : aucune clé d'API, des licences ouvertes, pas de donnée personnelle (RGPD), et
  des retries avec back-off pour respecter les limites de débit.

## 2:00 – 3:30 · Architecture

**À l'écran** : le schéma du README, puis `docker-compose.yml`.

- Une seule commande, `docker compose up -d`, lance 6 services : Postgres, SeaweedFS (stockage S3 distribué),
  Elasticsearch, Kibana, ainsi que le webserver et le scheduler Airflow.
- Data Lake à 3 couches : **raw** (fichiers d'origine : zip, csv, json), **formatted** (Parquet, colonnes
  normalisées, dates en UTC) et **usage** (données croisées, KPI, prévisions).
- Montrer la convention de nommage `layer/group/entity/date/` dans le stockage.

## 3:30 – 5:00 · Le DAG Airflow

**À l'écran** : la vue *Graph* du DAG `fuel_prices_datalake`, puis la vue *Grid* avec les 30 jours rattrapés.

- Parcourir les tâches : ingest ×3 → format ×2 → combine → forecast → index → dashboard.
- **Idempotence** : chaque tâche écrit dans un chemin dérivé de la date logique, en mode overwrite, et les `_id`
  Elasticsearch sont déterministes. Démo : relancer (*Clear*) une date et montrer que le nombre de
  documents ne change pas.
- **Qualité** : ouvrir le log de `format_fuel_prices` et montrer les lignes `[DQ] OK`. Expliquer qu'un `KO` fait
  échouer la tâche. Anecdote utile : le contrôle a détecté des couples département/carburant sans aucun prix récent.
- **Alerting** : callbacks d'échec et de SLA, avec un webhook Slack/Discord optionnel.

## 5:00 – 6:30 · Transformations Spark

**À l'écran** : `format_fuel_prices.py`, puis `combine_fuel_market.py`.

- Formatage : XML en ISO-8859-1 → Parquet ; heure de Paris → UTC ; coordonnées converties ; département
  et région déduits du code postal.
- Combinaison : médiane du département, rang de la station, détection des stations anormalement chères
  (≥ 10 ct et 3 écarts robustes, MAD), surcoût d'un plein de 50 L, Brent converti en €/L, écart pompe − pétrole.

## 6:30 – 8:30 · Résultats dans Kibana (le cœur de la démo)

**À l'écran** : le dashboard.

1. Le tableau « France : faut-il faire le plein ? » : lire la recommandation du jour pour le gazole et le SP95.
2. La courbe du prix national à côté de la courbe du Brent en €/L : la pompe suit le pétrole avec un retard.
3. La courbe de l'écart pompe − Brent : l'effet « fusée et plume ».
4. La carte : zoomer sur Paris ou sur une autoroute. Les stations d'autoroute sont nettement plus chères
   (graphique autoroute vs route).
5. La table des anomalies : le surcoût moyen d'un plein dans une station anormalement chère.
6. Les métriques du modèle : MAE du GBT vs baseline, et part de prévisions dans le bon sens. Expliquer
   pourquoi on compare à une baseline.

## 8:30 – 9:30 · Conclusion

- Ce qui fonctionne : pipeline de bout en bout, reproductible, idempotent, avec contrôles qualité et prévisions actionnables.
- Limites : historique encore court pour le ML, un seul cours du pétrole (pas les cotations du gazole raffiné),
  stations sans nom d'enseigne dans la source.
- Pistes : ajouter les cotations ARA du diesel, entraîner par région, envoyer une alerte « faites le plein » par webhook.

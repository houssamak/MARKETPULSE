# Validation des intégrations de Zakaria

Ce journal conserve l'état de l'intégration initiale. Le [contrôle temps réel du 29 décembre](REALTIME_VALIDATION.md) complète les réserves ci-dessous concernant le transport, Bronze streaming et le listener alimenté par un rejeu réel.

Cette intervention complète l'audit initial sur `feature/orchestration-viz-governance`. Aucune collecte Alpaca, campagne de réentraînement ni réécriture des tables métier n'a été déclenchée. Aucun push n'est autorisé ni effectué. Les résultats ci-dessous distinguent tests simulés et intégrations locales réelles.

## Changements livrés

| Bloc | Fichiers principaux | Résultat |
| --- | --- | --- |
| Observabilité | `monitoring/exporter.py`, `snapshots.py`, `quality_job.py`, `spark_metrics.py`, configuration Prometheus et Grafana | Collecte SQL read-only ; adaptateur qualité ; hooks Spark/Kafka ; dashboard de 15 panneaux |
| Catalogue | `docker/hive/metastore.py`, `config/spark.py`, `scripts/register_catalog.py`, `compose.yaml` | Hive partagé persistant ; inscription des Delta existants sans réécriture |
| Restitution | `docker/superset/provision_marketpulse_enriched.py`, `init.sh`, `provision_marketpulse_demo.py` | Dashboard enrichi reproductible, trois vues métier, filtres et rôle lecteur limité |
| Orchestration | `dags/marketpulse_pipeline.py`, `monitoring/freshness.py` | Signal de fraîcheur, inscription finale au catalogue, cadence selon fin d'intervalle |
| Gouvernance | `GOVERNANCE_CATALOG.md`, `INFRASTRUCTURE_ZAKARIA.md`, `.env.example`, `.gitattributes`, `README.md` | Inventaire, responsabilités, limites d'accès, note fournisseur et scripts LF |
| Vérifications | `tests/test_operations.py`, `tests/test_catalog_registration.py`, `scripts/validate_superset.py`, `scripts/validate_superset_fresh.ps1` | Contrôles unitaires et validations réelles reproductibles |

Le mot de passe du nouveau lecteur est généré localement dans `.env` ignoré ; il n'est ni affiché ni versionné. Le compte est `marketpulse_reader` par défaut. Ne pas recopier son secret dans les captures ou ce journal.

## Commandes et preuves réelles

| Contrôle | Commande / méthode | Résultat |
| --- | --- | --- |
| Compose | `docker compose config --quiet` | Succès |
| Prometheus | `docker compose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml` | Configuration valide |
| Cibles | API locale `/api/v1/targets` après redémarrage Prometheus | `prometheus` et `marketpulse_pipeline` sont `up` |
| Grafana | API authentifiée `/api/dashboards/uid/marketpulse-pipeline` après redémarrage | Dashboard provisionné automatiquement, 15 panneaux |
| Qualité | `docker compose exec -T spark python -m monitoring.quality_job --snapshot-only` | Quarantaine réellement relue : zéro rejet, instantané publié et lisible par l'exporteur |
| Exporteur | Lecture de ses métriques et de Prometheus | États Airflow, 25 000 lignes quotidiennes, 50 prévisions, fraîcheur et relevé qualité exposés |
| Catalogue | `docker compose exec -T spark python -m scripts.register_catalog` | Six tables enregistrées ; deux tables source absentes déclarées explicitement |
| Persistance Hive | Redémarrage du seul metastore puis nouvelle session Spark | Six noms retrouvés ; `gold.daily` = 25 000, `gold.predictions` = 50 |
| Listener Spark | Source `rate` temporaire, sink mémoire, fichier sous `/tmp` | Une progression réelle fournit durée et débit ; aucun fichier canonique ni table métier écrit |
| DAG | Chargement par `DagBag`, sans déclenchement | Zéro erreur d'import ; nouvelles dépendances publication → fraîcheur → catalogue |
| Fraîcheur | Appel read-only du contrôle sur PostgreSQL | `MARKET_DATA_STALE` ; marché au 18 décembre, publication au 28 décembre |
| Cadence | Intervalle vendredi 25 → lundi 28 décembre | Branche `train_real` sélectionnée sans lancer l'entraînement |
| Superset idempotent | Appel de `provision()` deux fois | Quatre dashboards gérés, huit graphiques dans l'enrichi, un lecteur, cinq datasets autorisés |
| Superset API | `docker compose --profile visualization run --rm -T --no-deps --entrypoint python superset-init /opt/marketpulse/scripts/validate_superset.py` | Dix graphiques interrogés, accès aux quatre dashboards, refus d'écriture et de datasets démo ; trois tableaux vérifiés avec filtres Symbole/Période |
| Superset neuf | `./scripts/validate_superset_fresh.ps1` | Initialisation complète sur base de métadonnées neuve, requêtes/permissions/filtres validés, base temporaire supprimée |

Les tables présentes sont `bronze.raw_history`, `silver.market_bars`, `silver.quarantine`, `gold.daily`, `gold.features`, `gold.predictions`. Les objets manquants sont `bronze.raw_stream` et `silver.instruments`, dont la production reste dans le périmètre de Hiba. Le script ne fabrique aucune table pour les masquer.

La comparaison Superset laisse le réalisé et l'erreur à NULL pour les prévisions dont la séance cible n'a pas été publiée. Le mot « source » décrit les métadonnées du pipeline ; l'audit n'a pas authentifié de nouveau toute la campagne auprès d'Alpaca.

## Tests unitaires simulés

Les tests utilisent l'environnement Python 3.11 de `marketpulse-airflow:local`, dépôt monté en lecture seule, réseau désactivé et répertoire temporaire propre au conteneur : l'interpréteur Windows par défaut n'est pas exploitable dans cette session. Aucun environnement virtuel ni secret n'est inclus dans le commit.

```text
python -m pytest --ignore=tests/integration -p no:cacheprovider --basetemp=/tmp/marketpulse-operations-verified -vv -o faulthandler_timeout=30
```

Le passage final donne **148 tests réussis en 75,25 secondes**, zéro échec : les 134 existants, inchangés, et 14 nouveaux. Un premier passage intermédiaire avait donné 146 réussites. Les tests d'adaptateur qualité simulent le module qualité et ne démarrent ni Spark ni Great Expectations.

Un passage intermédiaire a été interrompu après 24 tests réussis et un blocage dans une attente asynchrone d'un contrôle WebSocket simulé existant. Seul le conteneur de tests jetable a été interrompu. La relance complète avec diagnostic `faulthandler_timeout=30` a ensuite passé les 148 tests sans modification du collecteur ni des tests WebSocket.

Les contrôles nouveaux couvrent fraîcheur et fuseaux horaires, republication d'un historique ancien, instantanés atomiques lisibles entre processus, échec qualité sans faux rapport de succès, sérialisation Prometheus, extraction sûre des progressions Spark, absence de Delta et conflit d'emplacement de catalogue.

## Limites et validations différées

- **Flux réel Kafka/Spark :** transport non actif, aucune progression du consommateur Bronze réel pendant ces contrôles. Le débit et le lag restent « non observés ». Les hooks/configurations sont livrés ; une mesure effective exige le transport et le consommateur de Hiba. Le test `rate` n'est pas une bougie Alpaca.
- **Campagne historique complète :** non relancée pour préserver les données et éviter de réexécuter les traitements longs. La non-régression repose sur les tests unitaires, le chargement du DAG, les relectures Delta et les comptages PostgreSQL inchangés.
- **Droits fournisseur :** note documentée, mais validation des accords du compte à consigner par l'équipe. Aucun droit général de redistribution n'est affirmé.
- **Sauvegarde et production :** persistance du catalogue vérifiée, sans certification d'une restauration complète de tous les services ni d'une sécurisation multi-utilisateur du metastore.
- **Interfaces communes :** noms de tables cataloguées et chemins de métriques à présenter à l'équipe. Les contrats métier de Hiba et Houssam ne sont pas modifiés.

Le test de reconstruction Superset écrit uniquement ses métadonnées dans une base jetable dédiée ; les tables de marché actives sont lues. Le test de listener écrit uniquement dans `/tmp`. Les autres validations d'intégration sont en lecture seule, sauf les opérations de provisionnement de dashboards, compte lecteur et catalogue explicitement demandées.

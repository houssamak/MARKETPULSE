# Infrastructure et exploitation - Zakaria

Ce guide décrit les intégrations réalisées après l'audit initial du 28 décembre 2026. La chaîne historique reste celle de Hiba et Houssam ; les ajouts portent sur l'exploitation, le catalogue et la restitution. Le rapport d'audit conserve sa valeur de photographie initiale.

## Configuration et services

Créer `.env` depuis `.env.example` uniquement s'il n'existe pas, puis renseigner les secrets. **Ne pas écraser un `.env` existant.** Le lecteur dispose d'un mot de passe distinct, `SUPERSET_READER_PASSWORD`, sans valeur par défaut. `.gitattributes` conserve les scripts Linux en LF, y compris sous Windows.

```powershell
docker compose config --quiet
docker compose --profile catalog up -d --build hive-metastore
docker compose --profile orchestration up -d --build
docker compose --profile analytics up -d --build
docker compose --profile visualization up -d --build
docker compose --profile observability up -d --build
docker compose ps
```

| Service | Profil | Adresse depuis Windows |
| --- | --- | --- |
| Kafka / NiFi | transport | `localhost:29092` / `https://localhost:18444/nifi` |
| PostgreSQL | orchestration, visualization, observability | `localhost:15432` |
| Airflow | orchestration | `http://localhost:18080` |
| MLflow | analytics, orchestration | `http://localhost:15000` |
| Superset | visualization | `http://localhost:18088` |
| Prometheus / Grafana | observability | `http://localhost:19090` / `http://localhost:13000` |
| Hive Metastore | catalog, analytics, orchestration | Interne : `thrift://hive-metastore:9083` |
| Exporteur pipeline | observability | Interne : `http://pipeline-exporter:9108/metrics` |

Tous les ports publiés restent sur `127.0.0.1`. L'observabilité ne démarre pas le transport ; aucune collecte Alpaca n'est lancée par ces ajouts. L'UI Spark reste désactivée même si le port 14040 est réservé.

## Stockage, ressources et état des données

`MARKETPULSE_DATA_PATH` est monté sur `/mnt/marketpulse`. Bronze historique, Silver et Gold sont présents sur la machine auditée. Spark lit la racine en lecture seule ; Gold, le warehouse, `monitoring`, les checkpoints et Bronze streaming ont des montages modifiables distincts. Le scheduler a besoin de la racine modifiable pour les traitements Bronze/Silver/Gold. L'exporteur ne monte que les métriques, en lecture seule.

Les volumes nommés persistent PostgreSQL, Kafka/NiFi, journaux Airflow, MLflow, Superset, Prometheus, Grafana et `hive_metadata`. Un `down` sans `-v` les conserve. La persistance locale ne constitue pas une sauvegarde indépendante testée.

Les plafonds mémoire des services durables totalisent **21,5 Gio** avec tous les profils : Kafka 0,75 ; NiFi 1,5 ; PostgreSQL 0,5 ; Airflow web 1 ; scheduler 8 ; MLflow 1 ; Spark 6 ; Superset 1 ; Prometheus 0,25 ; Grafana 0,25 ; Hive 1 ; exporteur 0,25. Hors transport, le total est 19,25 Gio. Ce sont des plafonds, pas des consommations mesurées ; les initialisations temporaires ajoutent leurs propres limites. Adapter la capacité Docker ou démarrer par groupes. Aucun nettoyage automatique de données ou d'images n'est prévu.

Le socle conserve Python 3.11 dans les images, PySpark 4.0.5, Delta 4.0.1 et Java 17. Le premier lancement Delta peut nécessiter Maven. MLflow utilise SQLite et `mlflow_data`, pas PostgreSQL. Les paramètres et métriques sont suivis ; les artefacts MLlib restent dans Gold sous la responsabilité de Houssam.

Le run `manual__2026-12-28T18:38:31+00:00` observé lors de l'audit était réussi jusqu'à la publication. PostgreSQL contient 25 000 lignes quotidiennes pour 50 symboles et 50 prévisions. Les données s'arrêtent au 18 décembre 2026 ; les prévisions ciblent le 21 décembre. Ce travail ne les présente pas comme des prévisions actuelles et n'a pas relancé la campagne complète.

## Catalogue Hive partagé

Le metastore léger utilise **Hive 2.3.10 déjà fourni dans l'image Spark**, un Derby embarqué persistant dans `hive_metadata` et le protocole Thrift. Un seul processus metastore ouvre Derby ; plusieurs sessions Spark le consultent. Le service reste interne, sans ACL par table ni authentification forte : il s'agit d'un catalogue local, pas d'un dispositif de sécurité multi-utilisateur.

Dans Compose, `MP_HIVE_METASTORE_URI` active `enableHiveSupport()` et `spark.hadoop.hive.metastore.uris`. Hors Compose, ce paramètre reste optionnel pour préserver les exécutions locales par chemin et les tests existants. Les clients partagent les mêmes chemins internes du warehouse et des données.

```powershell
docker compose exec -T spark python -m scripts.register_catalog
```

Le script enregistre les tables existantes par `CREATE TABLE ... USING DELTA LOCATION`. Il ne crée ni ne réécrit de données ; une divergence de chemin est refusée. Les absences sont listées dans `unavailable`. Les six tables initiales sont `bronze.raw_history`, `silver.market_bars`, `silver.quarantine`, `gold.daily`, `gold.features`, `gold.predictions`. L'intégration du 29 décembre ajoute `bronze.raw_stream`, soit sept tables disponibles. `silver.instruments` reste absente localement ; sa production relève de Hiba.

Le redémarrage du metastore et une relecture depuis une nouvelle session ont confirmé la persistance : `spark.table("gold.daily").count()` renvoie 25 000 et `gold.predictions` renvoie 50. Les avertissements SerDe indiquent un enregistrement au format Spark ; HiveQL seul ne lit pas automatiquement Delta.

## Airflow, qualité et fraîcheur

La chaîne historique existante est conservée. La qualité passe par `monitoring.quality_job`, qui délègue à `quality.validate.run` et enregistre son rapport après succès, sans modifier le module métier de Hiba. Deux tâches suivent la publication : `check_publication_freshness`, puis `register_delta_catalog`.

La fraîcheur compare la fin de séance métier, la publication et l'heure courante. Le diagnostic est retourné en XCom et journalisé sous `MARKET_DATA_STALE` si nécessaire. `MP_FRESHNESS_MAX_AGE_HOURS=96` est un seuil civil configurable, pas un calendrier boursier. Par défaut, l'avertissement conserve l'exploitation d'un historique volontaire ; `MP_FRESHNESS_STRICT=true` fait échouer la tâche si les données sont absentes/anciennes. Une republication ne rajeunit pas la date métier.

La cadence hebdomadaire utilise `data_interval_end`, avec repli sur `logical_date`, pour traiter l'intervalle vendredi-lundi. Le DAG reste à 07:00 UTC les jours de semaine, sans rattrapage et avec un seul run actif. Le contrôle Kafka reste un contrôle TCP indépendant, sans garantie de fonctionnement du consommateur.

## Prometheus et Grafana

L'exporteur lit les bases Airflow et métier en sessions SQL read-only avec timeout. Il expose états/nombres des runs et tâches, durées moyennes des tâches sur sept jours, quantités publiées, fraîcheur, rapports qualité et progression Spark. Il réutilise les comptes de service locaux ; une session read-only ne remplace pas un futur rôle SQL de supervision à privilèges minimaux.

| Famille | Métriques | Sens |
| --- | --- | --- |
| Airflow | `marketpulse_airflow_runs`, `marketpulse_airflow_tasks` | Jauges des lignes conservées par état, pas compteurs cumulés de tentatives |
| Durées | `marketpulse_airflow_task_duration_seconds` | Moyenne par tâche sur sept jours |
| Fraîcheur | `marketpulse_data_age_seconds`, `marketpulse_publication_gap_seconds` | Âge métier et écart avec la publication |
| Qualité | `marketpulse_quality_rejected_records`, `marketpulse_quality_rejections_by_reason` | Instantané courant ou dernier run selon `scope` ; plusieurs motifs possibles par rejet |
| Spark | `marketpulse_stream_input_rows_per_second`, `marketpulse_stream_batch_duration_seconds` | Dernière progression réelle observée |
| Kafka | `marketpulse_kafka_high_watermark`, `marketpulse_kafka_spark_lag` | Offsets de fin du broker moins offsets traités par Spark |
| Disponibilité | `marketpulse_source_up`, `marketpulse_exporter_collection_success` | Absence d'observation distincte d'un échec de collecte |

```powershell
docker compose exec -T spark python -m monitoring.quality_job --snapshot-only
```

Cette commande relit uniquement la quarantaine et crée `data/monitoring/quality.json`, sans relancer le nettoyage. Les futurs traitements qualité remplacent le rapport. Les fichiers sont atomiques et lisibles entre les utilisateurs Spark et exporteur ; ils ne contiennent ni clés ni payloads.

`MP_STREAM_METRICS_PATH` active le listener Spark. Compose le définit pour le service Spark sur `data/monitoring/stream.json`. Un consommateur lancé ailleurs doit recevoir ce paramètre, le module `monitoring` et un montage modifiable. Une requête suivie utilise un fichier distinct ; le hook actuel vise une requête Bronze par déploiement.

Pour relever les offsets Kafka, démarrer le transport autorisé, définir `MP_METRICS_KAFKA_BROKERS=kafka:9092` et recréer l'exporteur. Celui-ci ne souscrit pas aux données, ne valide pas d'offsets et ne crée pas de topics. Spark suit ses offsets dans ses checkpoints : le lag affiché est celui de sa progression, pas un lag de groupe supposé. Sans progression, il reste **non observé**, jamais forcé à zéro.

Prometheus collecte deux cibles, lui-même et `pipeline-exporter:9108`. Grafana charge automatiquement le dashboard UID `marketpulse-pipeline`, ses 15 panneaux et la datasource UID `marketpulse-prometheus`. Les panneaux streaming restent indisponibles jusqu'à une observation réelle. Un listener a été testé sur une source Spark `rate` temporaire ; ce test n'est pas une réception Alpaca.

## Superset : reconstruction, vues et lecteur

Le [dashboard opérationnel Replay/Live](REALTIME_SUPERSET.md) complète les vues batch : `marketpulse.realtime_bars`, refresh 10 secondes, conservation des dernières observations et publication intégrée à `Drain`/`Follow`. URL : http://localhost:18088/superset/dashboard/marketpulse-realtime/ . Il possède son dataset autorisé au lecteur en plus des cinq datasets batch ci-dessous.

`provision_marketpulse_enriched.py` reconstruit le dashboard enrichi à huit graphiques (quatre KPI, Top 10, évolution et deux tableaux), plus les trois dashboards Marché, Risque et Prévisions. Les identifiants de datasets/graphiques et les filtres Période/Symbole sont résolus à chaque initialisation. Les objets minimaux existants sont conservés.

Les datasets virtuels `market_view`, `risk_view`, `prediction_comparison` utilisent seulement des SELECT sur les deux tables réelles. La variation porte sur les clôtures disponibles ; la courbe de risque est une moyenne de volatilités par action, pas celle d'un portefeuille. Le seuil 0,03 est pédagogique. La comparaison joint la **date cible** et une séance terminée ; observation et erreur restent NULL si la cible manque. Source, mode, provenance et dates métier/publication sont visibles dans les tableaux.

`MarketPulseReader` n'a pas d'écriture Chart/Dashboard/Dataset/Database, ni SQL Lab, ni accès aux datasets synthétiques. Il lit les cinq datasets réels autorisés : deux physiques et trois virtuels. Seuls des états temporaires de filtres/liens restent modifiables pour naviguer. Le script refuse un nom lecteur correspondant à un administrateur existant ; les autres comptes sont préservés. Le secret `SUPERSET_READER_PASSWORD` est local et n'est pas affiché ; une réinitialisation ne change pas le mot de passe d'un lecteur existant.

La démo synthétique reste séparée ; son provisionnement est ignoré si ses tables sont absentes sur une installation neuve.

```powershell
docker compose --profile visualization run --rm -T --no-deps superset-init
docker compose --profile visualization run --rm -T --no-deps --entrypoint python superset-init /opt/marketpulse/scripts/validate_superset.py
./scripts/validate_superset_fresh.ps1
```

La dernière commande crée une base de métadonnées éphémère, initialise et valide les objets, puis supprime uniquement cette base. Les tables métier et la base Superset active sont préservées.

## Validation et interfaces communes

Voir [ZAKARIA_IMPLEMENTATION_VALIDATION.md](ZAKARIA_IMPLEMENTATION_VALIDATION.md) pour les commandes, résultats et validations différées ; [GOVERNANCE_CATALOG.md](GOVERNANCE_CATALOG.md) pour les propriétaires, accès et données personnelles. Les nouvelles conventions de noms catalogués et de fichiers de métriques sont à partager avec l'équipe. Aucun contrat de bougie, schéma ou calcul métier n'est changé.

Le [correctif temps réel du 29 décembre](REALTIME_VALIDATION.md) valide désormais NiFi/Kafka et 1 341 événements de rejeu jusqu'à Bronze streaming. Il ne remplace pas la réception d'une bougie WebSocket en séance ni un nouveau calcul complet de campagne. Le référentiel Delta `silver.instruments` reste absent localement.

Références : [Spark et Hive Metastore](https://spark.apache.org/docs/4.0.1/sql-data-sources-hive-tables.html#interacting-with-different-versions-of-hive-metastore), [métriques Airflow 2.10.5](https://airflow.apache.org/docs/apache-airflow/2.10.5/administration-and-deployment/logging-monitoring/metrics.html), [permissions Superset 4.1.1](https://github.com/apache/superset/blob/4.1.1/superset/security/manager.py). Ici les états Airflow sont exposés par lectures SQL plutôt que par une nouvelle pile StatsD.

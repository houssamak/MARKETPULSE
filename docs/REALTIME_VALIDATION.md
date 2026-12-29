# Validation du pipeline de rejeu - 29 décembre 2026

Intervention sur le Compose principal `marketpulse`, branche `feature/orchestration-viz-governance`. Le fichier Compose comportait déjà deux modifications locales : chemin absolu du healthcheck Kafka et variable d'écoute NiFi placée par erreur dans l'exporteur. La première est conservée ; la seconde est déplacée dans le bon service. Aucun push n'est effectué.

## Résultats réels

| Contrôle | Résultat |
| --- | --- |
| `docker compose config --quiet` | Succès |
| NiFi après recréation, volume `nifi_conf` conservé | `healthy`, `nifi.web.https.host=0.0.0.0` appliqué par l'entrypoint |
| `https://localhost:18444/nifi` | HTTP 200 |
| Groupe NiFi | Cinq processeurs RUNNING, zéro erreur de validation, sept connexions, zéro FlowFile restant |
| Outbox / rejets | Zéro fichier restant dans l'outbox, zéro fichier rejeté |
| Topic `marketpulse.bars.v1` | Existe, partition 0, offset final 1 341, offset initial 0 |
| Console consumer Kafka | **1 341 messages JSON valides**, clés conformes, mode `replay`, coordonnées uniques |
| Rapprochement du lot initial | Les **1 329 identifiants** archivés sont tous présents ; payloads inchangés dans Kafka et Bronze |
| Rejeu par script de soutenance | **12 nouveaux événements** depuis un échantillon réel de deux minutes |
| Structured Streaming | Plusieurs `--available-now` réussis, sorties de processus à zéro |
| Delta Bronze streaming | **1 341 lignes, 1 341 coordonnées uniques**, `_delta_log` présent, mode `replay` |
| Checkpoint canonique | `data/checkpoints/bronze-stream`, offset Kafka 1 341 |
| Relance sans nouveaux messages | Version Delta **2 avant / 2 après**, aucun nouveau commit ni doublement |
| Catalogue Hive | `bronze.raw_stream` enregistrée ; sept tables disponibles, seul `silver.instruments` absent |
| Commande `Setup` | Testée, reprise du même groupe NiFi sans duplication de processeurs |
| Protocole WebSocket Alpaca réel | Connexion, authentification et souscription confirmées ; **zéro bougie en dix secondes** |

L'archive de l'outbox et le manifeste sont dans `data/validation/realtime-d1150a247eb7/`. Ils restent locaux, ignorés par Git. La vérification compare les payloads d'origine aux messages lus par l'outil officiel Kafka, puis à `raw_payload` dans Delta. La reprise utilise toujours le même checkpoint ; aucune réinitialisation n'a été utilisée pour obtenir ces résultats.

Les avertissements Spark sur la bibliothèque native, le plan tronqué ou l'adaptation SQL désactivée en streaming ne constituent pas des échecs d'ingestion. Le premier lancement a téléchargé les connecteurs Spark/Kafka nécessaires depuis Maven.

## Commandes réellement exécutées

```powershell
docker compose config --quiet
docker compose --profile transport up -d --no-build --force-recreate nifi
docker compose --profile analytics up -d --no-build --no-deps spark
.\.venv\Scripts\python.exe -X utf8 -m ingestion.nifi_flow
docker exec marketpulse-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec marketpulse-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic marketpulse.bars.v1 --time latest
.\.venv\Scripts\python.exe -X utf8 -m scripts.verify_realtime kafka --manifest data/validation/realtime-d1150a247eb7/manifest.json
.\scripts\demo_realtime.ps1 -Mode Replay
.\scripts\demo_realtime.ps1 -Mode Drain
docker compose exec -T spark python -m scripts.verify_realtime bronze --manifest /mnt/marketpulse/validation/realtime-d1150a247eb7/manifest.json
.\scripts\demo_realtime.ps1 -Mode Setup
.\.venv\Scripts\python.exe -X utf8 -m ingestion.check_stream --duration 10
```

Le vérificateur Kafka appelle `kafka-console-consumer.sh --from-beginning --max-messages <nombre-retenu> --timeout-ms 20000`, avec impression de la partition, de l'offset et de la clé. Il capture les messages pour les valider et ne journalise ni jeton NiFi ni secret. Un premier contrôle console direct a également confirmé trois messages et leurs clés.

## Tests simulés

La suite complète est exécutée dans l'image Python 3.11 `marketpulse-airflow:local`, sans réseau, dépôt monté en lecture seule et répertoire temporaire isolé :

```text
python -m pytest --ignore=tests/integration -p no:cacheprovider --basetemp=/tmp/marketpulse-realtime-validation -vv -o faulthandler_timeout=30
```

**155 tests réussis en 83,10 secondes**, zéro échec. Les 148 tests précédents sont conservés ; sept cas supplémentaires couvrent les identifiants `.env`, le port Compose, la restriction du certificat local, la reprise d'un groupe complet et le parsing des messages/coordonnées Kafka. Les huit contrôles ciblés NiFi/vérificateur réussissent aussi sur le `.venv` Windows.

## État des services et limites

NiFi, Kafka, Airflow webserver et scheduler, PostgreSQL, MLflow, Superset, Prometheus, Grafana, Hive Metastore et l'exporteur pipeline sont `running/healthy`. Spark est `running`, sans healthcheck déclaré ; ses exécutions réelles et sa relecture Delta sont les preuves de fonctionnement. Les conteneurs d'initialisation terminés ne sont pas des services en panne.

La preuve de bout en bout couvre **rejeu → outbox → NiFi → Kafka → Spark → Bronze Delta**. La réception d'une bougie `live` reste à vérifier durant une activité IEX réelle ; le contrôle d'authentification ne la remplace pas. Les instructions de démonstration continue/directe sont dans [REALTIME_DEMO.md](REALTIME_DEMO.md).

La qualité Silver, les calculs Gold, l'entraînement et la publication Superset ne sont pas relancés par ce correctif. Les tables métier historiques et les changements des autres membres sont préservés. Superset continue à lire les résultats publiés via PostgreSQL ; il ne lit pas directement les payloads Bronze.

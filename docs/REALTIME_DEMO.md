# Temps réel et rejeu : procédure de soutenance

Les corrections portent sur le transport existant et ses montages. Elles conservent les volumes NiFi/Kafka, les checkpoints et les tables historiques. Aucun téléchargement de campagne ni entraînement n'est déclenché par cette procédure. Le rejeu garde les horodatages des observations, avec `acquisition_mode=replay` et de nouveaux identifiants d'événements.

## Corrections appliquées

- `compose.yaml` : `NIFI_WEB_HTTPS_HOST="0.0.0.0"` est dans le service **nifi**. L'entrypoint 1.28.1 applique ce paramètre à chaque démarrage, y compris avec `nifi_conf` conservé. Aucune commande `sed` après démarrage n'est nécessaire. Le healthcheck local HTTPS est conservé. La correction locale préexistante du chemin absolu du healthcheck Kafka est préservée.
- Spark conserve la racine `/mnt/marketpulse` en lecture seule et dispose de montages supplémentaires modifiables pour `/mnt/marketpulse/checkpoints` et `/mnt/marketpulse/lakehouse/bronze/raw_stream`. Silver et Bronze historique ne deviennent pas modifiables par cette correction. Le broker interne est explicitement `kafka:9092`.
- `ingestion/nifi_flow.py` charge `.env`, avec priorité à l'environnement du processus. `MP_NIFI_USERNAME` / `MP_NIFI_PASSWORD` sont acceptés ; lorsqu'ils sont vides, les variables `NIFI_USERNAME` / `NIFI_PASSWORD` de Compose sont utilisées. Le port API par défaut est corrigé en **18444**.
- Le groupe NiFi complet peut être relancé sans créer un second groupe. Une cible Kafka différente ou un groupe incomplet est refusé sans supprimer de files. Les processeurs intermédiaires utilisent une cadence `0 sec`, avec scrutation GetFile à `1 sec` : l'ancienne cadence à une seconde par processeur plafonnait le flux à environ un événement par seconde. La mise à jour d'une cadence arrête temporairement les processeurs concernés, attend la fin de leurs tâches et conserve les files.
- `scripts/verify_realtime.py` utilise réellement `kafka-console-consumer.sh`, valide JSON, clé, mode et coordonnées Kafka, puis peut rapprocher les événements et payloads d'un manifeste avec Bronze.
- `scripts/demo_realtime.ps1` fournit les commandes reproductibles `Setup`, `Replay`, `Live`, `Drain`, `Follow`, `Publish`, `Verify`. Depuis l'ajout de la [publication Superset](REALTIME_SUPERSET.md), `Drain` et `Follow` publient aussi PostgreSQL, et `Verify` contrôle son compteur.

## Préparation

Depuis `E:\Ecosystem BigData\MARKETPULSE`, dans PowerShell :

```powershell
.\scripts\demo_realtime.ps1 -Mode Setup
docker compose ps
```

Cette commande valide Compose, prépare PostgreSQL et sa table dédiée, attend Kafka/NiFi, démarre Spark et Superset, crée le topic s'il manque et déploie/reprend le groupe NiFi. Elle ne réinitialise ni le topic ni ses partitions. Dashboard : http://localhost:18088/superset/dashboard/marketpulse-realtime/

L'interface NiFi est `https://localhost:18444/nifi`. Les identifiants restent dans `.env`. Pour le certificat auto-signé local, `MP_NIFI_TEST_SELF_SIGNED=1` est autorisé uniquement avec une API loopback (`localhost` ou `127.0.0.1`). Un certificat approuvé peut être fourni via `MP_NIFI_CA`. Ne pas copier le jeton API ni les secrets dans les captures.

Le `.venv` local fonctionne ici avec Python 3.13 ; Spark continue à utiliser Python 3.11 dans son image. Les tests généraux utilisent l'image Python 3.11 du projet. Les premiers téléchargements des JAR Spark/Kafka peuvent nécessiter Maven : préparer le conteneur avant la soutenance plutôt que de découvrir cette étape en séance.

## Démonstration en rejeu

Le fichier local `data/replay/soutenance-window.jsonl` contient douze observations réellement présentes dans l'outbox initiale, triées chronologiquement du 19 décembre 2024 à 14:30 UTC à 14:32 UTC. Il est ignoré par Git, comme les autres données de marché. Préserver ce fichier sur la machine de démonstration ou passer un autre JSONL historique existant avec `-ReplayFile`.

Pour une démonstration en continu, ouvrir **deux terminaux**.

Terminal 1, consommateur Spark continu :

```powershell
.\scripts\demo_realtime.ps1 -Mode Follow
```

Terminal 2, émission des événements historiques :

```powershell
.\scripts\demo_realtime.ps1 -Mode Replay -Speed 120
```

Les horodatages métier restent historiques ; le temps d'émission est accéléré. NiFi lit `data/nifi/outbox`, publie dans Kafka, puis Spark ajoute les coordonnées inédites dans Bronze. Ne pas lancer `Drain` pendant qu'un `Follow` utilise déjà le même checkpoint. Arrêter le consommateur avant de basculer de mode ; ne jamais supprimer le checkpoint pour préparer une démonstration.

Pour un passage borné, sans consommateur continu :

```powershell
.\scripts\demo_realtime.ps1 -Mode Replay -Speed 120
# Attendre que l'outbox et les files du groupe NiFi soient vides.
.\scripts\demo_realtime.ps1 -Mode Drain
.\scripts\demo_realtime.ps1 -Mode Verify
```

`--available-now` prend en compte les offsets disponibles au début du run. Un événement publié ensuite sera lu au passage suivant avec le même checkpoint. `Verify` peut donc montrer plus de messages Kafka que de lignes Bronze si la publication n'était pas terminée au début du run ; refaire `Drain` après vidage des files, sans effacer les offsets.

Les commandes équivalentes sans script sont :

```powershell
.\.venv\Scripts\python.exe -X utf8 -m ingestion.nifi_flow
.\.venv\Scripts\python.exe -X utf8 -m ingestion.realtime --spool data/nifi/outbox replay data/replay/soutenance-window.jsonl --speed 120
docker compose exec -T -e MP_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 spark python -m scripts.realtime_dashboard --available-now
.\.venv\Scripts\python.exe -X utf8 -m scripts.verify_realtime kafka
docker compose exec -T spark python -m scripts.verify_realtime bronze
```

## Démonstration en direct

Conserver le consommateur `Follow` du terminal 1 et démarrer dans le terminal 2 :

```powershell
.\scripts\demo_realtime.ps1 -Mode Live -Symbols AAPL,MSFT,NVDA
```

Commande équivalente :

```powershell
.\.venv\Scripts\python.exe -X utf8 -m ingestion.realtime --spool data/nifi/outbox live --symbols AAPL MSFT NVDA
```

Le SDK s'authentifie avec les clés Alpaca locales ; aucune clé n'est demandée dans la ligne de commande. Les bougies et corrections sont étiquetées `live`. Pour une vérification bornée du protocole avant la démonstration :

```powershell
.\.venv\Scripts\python.exe -X utf8 -m ingestion.check_stream --duration 120
```

La réception d'une bougie dépend d'une séance et d'une activité IEX effectives. Une authentification et une souscription réussies ne prouvent pas la réception d'une bougie. Ne pas présenter un rejeu comme une réception en direct. Utiliser le rejeu pour une soutenance hors séance.

## Preuves de validation du 29 décembre 2026

L'outbox initiale comportait **1 329 événements `replay`**. Elle a été archivée avant consommation sous `data/validation/realtime-d1150a247eb7/`, avec manifeste des identifiants et JSONL d'origine. Le consommateur console a retrouvé les 1 329 identifiants et leurs payloads inchangés ; toutes les clés correspondent au symbole.

Le script de rejeu court a ensuite émis **12 événements supplémentaires**, soit **1 341 messages Kafka**, tous en mode `replay`, avec 1 341 coordonnées uniques. Les commandes Spark `--available-now` utilisent le même checkpoint ; leurs sorties et la relecture Delta sont consignées dans le journal de validation.

Le contrôle WebSocket réel de dix secondes a confirmé connexion, authentification et souscription AAPL/MSFT/NVDA, avec **zéro bougie reçue** pendant cette observation. La branche de rejeu est démontrée ; la réception d'une bougie live reste à vérifier en séance. Aucun échec d'authentification n'a été observé.

Les résultats finaux des tests, de Bronze et des services sont consignés dans [REALTIME_VALIDATION.md](REALTIME_VALIDATION.md). Les fichiers bruts, manifestes et checkpoints locaux sont ignorés par Git et conservés.

## Catalogue et Superset

Après création de Bronze streaming, l'enregistrer dans le catalogue si nécessaire :

```powershell
docker compose exec -T spark python -m scripts.register_catalog
```

Superset ne lit pas directement les payloads Bronze. Il affiche les tables Gold publiées dans PostgreSQL, après le passage par la qualité/Silver et les traitements Gold du DAG existant. Les corrections de transport ne déclenchent pas automatiquement une collecte, un entraînement ni une republication de toute la campagne. Le rejeu d'une minute déjà historique ne doit pas doubler les volumes après réconciliation.

Le guide [INFRASTRUCTURE_ZAKARIA.md](INFRASTRUCTURE_ZAKARIA.md) décrit la publication batch et les droits lecteur. La preuve initiale de transport se terminait à Bronze. La [publication opérationnelle ajoutée ensuite](REALTIME_SUPERSET.md) affiche désormais les événements Replay/Live dans un dashboard dédié sans relancer le modèle ni les agrégats batch.

Références : [image Docker Apache NiFi](https://hub.docker.com/r/apache/nifi), [sémantique des messages PublishKafka 1.28](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.28.0/org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6/additionalDetails.html).

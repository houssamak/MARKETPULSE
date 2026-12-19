# Phase 2 · Contrats de données et environnement Big Data

## De l’événement à la bougie

Un contrat de données est un accord sur les noms, les types et le sens des champs échangés. À grande échelle, une ambiguïté d’unité ou de fuseau horaire se répète sur des millions de lignes. Par exemple, une action cotée à 09:30 à New York en janvier et la même action observée à 14:30 UTC peuvent désigner exactement la même minute. Un lecteur qui prend les deux heures pour de l’UTC peut créer un doublon ou fausser une jointure.

Prenons deux événements synthétiques. Le premier annonce une bougie de TEST à 14:30 UTC, le second corrige son volume. Les deux UUID `event_id` permettent de retracer les deux messages. La clé métier `(TEST, 14:30 UTC à la date considérée, iex)` permet de reconnaître une seule bougie. Le replay ou l’historique peuvent apporter d’autres observations de cette même minute. L’heure de réception `received_at` mesure quand l’application les a reçues.

Une énumération borne le vocabulaire admissible. Ici `alpaca` désigne le fournisseur, `iex` le flux, `live` le mode d’acquisition et `updated_bar` la nature d’une correction. La [référence commune](../DATA_CONTRACTS.md) détaille tous les champs et contient quatre exemples JSON.

## Contrôles et stockage

Pydantic transforme les données Python ou JSON en objets typés et signale les valeurs qui enfreignent les règles. Un prix d’ouverture supérieur au maximum de la minute déclenche une erreur. Un grand mouvement de prix qui respecte l’intervalle reste valide.

Un `StructType` Spark décrit la disposition d’un tableau distribué. Un `DoubleType` peut stocker un prix négatif. La règle de positivité est donc à vérifier explicitement. `spark_row` conserve les objets datetime conscients de leur fuseau, convertit les UUID et énumérations en chaînes et évite de transformer les dates en texte lors de la construction du DataFrame.

Bronze conserve le texte brut et sa provenance, y compris les données à examiner. Silver expose des observations normalisées et un référentiel d’instruments. En cas de rejet, le contrat de quarantaine garde le contenu initial et les motifs pour permettre le diagnostic. Les transformations entre ces zones sont prévues dans les phases suivantes.

La sérialisation produit une représentation JSON transportable. À la désérialisation, Pydantic reconstitue les UUID, instants et énumérations. Voici une démonstration locale avec un payload incomplet.

```python
from uuid import uuid4
from contracts.envelope import MarketEventEnvelope

event = MarketEventEnvelope.model_validate({
    "event_id": uuid4(), "event_type": "bar", "schema_version": "1.0.0",
    "provider": "alpaca", "feed": "iex", "acquisition_mode": "live",
    "received_at": "2026-01-05T14:31:02Z", "payload": {"S": "test", "o": -1}
})
wire = event.model_dump_json().encode("utf-8")
restored = MarketEventEnvelope.model_validate_json(wire)
assert restored == event and restored.kafka_key == b"TEST"
```

La clé Kafka favorise le regroupement d’un symbole dans une même partition. Le triplet topic, partition, offset permet de retrouver la position du message. L’horodatage Kafka renseigne sur son passage dans le système de transport. L’ordre des offsets peut différer de l’ordre des minutes de marché. [Sérialisation Pydantic](https://docs.pydantic.dev/latest/concepts/serialization/) et [principes Kafka](https://kafka.apache.org/documentation/)

## Fichiers et points d’entrée

| Fichier | Fonction pédagogique et technique |
| --- | --- |
| `contracts/__init__.py` | Déclare le package partagé. Les modèles s’importent indépendamment de la JVM. |
| `contracts/enums.py` | Définit fournisseur, flux, mode, événement, statut qualité et classe d’actif. |
| `contracts/common.py` | `Contract` règle la validation, `SourceMetadata` mutualise la provenance. `check_datetime_input` contrôle le format et la précision, `as_utc` normalise l’instant. |
| `contracts/market_bar.py` | `require_minute_start` refuse les minutes décalées, `validate_range` contrôle les bornes OHLC, `business_key` donne l’identité métier. |
| `contracts/instrument.py` | `Instrument` représente une action en USD avec des attributs inconnus possibles. |
| `contracts/envelope.py` | `MarketEventEnvelope` valide les métadonnées. `kafka_key` renvoie les octets UTF-8 du symbole. |
| `contracts/quarantine.py` | `QuarantineRecord.match_errors` vérifie l’association entre codes et messages. |
| `contracts/spark_schemas.py` | Déclare cinq schémas Spark et la fonction `spark_row`. |
| `config/paths.py` | `settings` lit les paramètres de configuration et `LakehousePaths.from_env` calcule les chemins. |
| `config/spark.py` | `create_spark_session` construit la session avec les extensions Delta, UTC et les paramètres locaux. |
| `requirements-bigdata.txt` | Reprend les dépendances de la phase 1 et fixe les bibliothèques supplémentaires. |
| `tests/test_contracts.py` | Vérifie les modèles, les cas limites, les clés et le transport JSON. |
| `tests/test_spark_schemas.py` | Compare colonnes, types, nullabilité, configuration et chemins sans lancer la JVM. |
| `tests/integration/test_spark_delta.py` | `test_delta_round_trip` réalise une écriture et une lecture Delta locales. |
| `docs/DATA_CONTRACTS.md` | Décrit les interfaces communes, les exemples de messages et le versionnement. |

Le modèle `.env.example` indique les paramètres disponibles. `.gitignore` exclut les sorties locales. `AGENTS.md` encadre les changements, `docs/ROADMAP_HIBA.md` situe la phase et `docs/PROGRESS_HIBA.md` consigne les preuves et les limites.

## Environnement retenu

| Composants testés | Choix |
| --- | --- |
| Python 3.11.0, Temurin OpenJDK 21.0.13.1, PySpark 4.0.5, Py4J 0.10.9.9 | Python existant et JDK 21 compatible avec Spark 4.0. Py4J relie Python et la JVM. |
| delta-spark 4.0.1, Scala 2.13 | Couple compatible avec Spark 4.0.x. Le premier démarrage résout les JAR Delta, Delta Storage et ANTLR via Maven. |
| Pydantic 2.14.4, pytest 9.2.0 | Versions déjà installées, validation des modèles et exécution des tests. |
| confluent-kafka 2.12.2 | Client Kafka importé localement, disponible pour une phase ultérieure. |
| great-expectations[spark] 1.25.0 | L’extra Spark de cette version requiert PySpark ≥ 2.3.2 et < 4.2. Son import et les dépendances ont été vérifiés. |
| alpaca-py 0.45.0, pandas 3.1.2, python-dotenv 1.2.4 | Versions conservées des contrôles Alpaca de phase 1. |

Sources des choix de compatibilité — [Spark 4.0](https://spark.apache.org/docs/4.0.1/), [matrice Delta](https://docs.delta.io/releases/), [installation Delta](https://docs.delta.io/quick-start/), [métadonnées Great Expectations 1.25.0](https://pypi.org/pypi/great-expectations/1.25.0/json) et [client Kafka](https://docs.confluent.io/kafka-clients/python/current/overview.html).

### Configuration et future intégration Docker

`LakehousePaths.from_env()` donne priorité aux variables du processus, puis aux valeurs de `.env`. Les chemins relatifs partent de la racine Git. Une surcharge vide reprend la valeur dérivée. Lire les chemins ne crée aucun dossier.

| Paramètre | Valeur par défaut ou dérivée |
| --- | --- |
| `MP_DATA_ROOT` | `data` |
| `MP_LAKEHOUSE_ROOT` | `<data>/lakehouse` |
| `MP_RAW_HISTORY`, `MP_REPLAY` | `<data>/raw/history`, `<data>/replay` |
| `MP_BRONZE_HISTORY`, `MP_BRONZE_STREAM` | `<lakehouse>/bronze/raw_history`, `<lakehouse>/bronze/raw_stream` |
| `MP_MARKET_BARS`, `MP_INSTRUMENTS` | `<lakehouse>/silver/market_bars`, `<lakehouse>/silver/instruments` |
| `MP_QUARANTINE`, `MP_CHECKPOINTS` | `<lakehouse>/quarantine`, `<data>/checkpoints` |
| `MP_SPARK_WAREHOUSE` | `<data>/spark-warehouse` |

Pour Zakaria, proposer un volume partagé accessible en écriture monté sous `/mnt/marketpulse` et définir `MP_DATA_ROOT` sur ce point de montage. Prévoir Java 21 et Python 3.11 avec les mêmes versions Spark et Delta sur les composants concernés. Permettre l’accès initial à Maven ou préparer le cache des JAR. Les paramètres Kafka sont proposés pour plus tard. Dans un conteneur, l’adresse du broker sera celle du service sur le réseau Docker. Le client Docker 29.8.2 était disponible sur Windows et son moteur Linux était arrêté.

### Reproduire avec PowerShell

Depuis la racine du dépôt avec le `.venv` Python 3.11. Vérifier que `java.exe` sur le PATH correspond au JDK 21 et que `HADOOP_HOME` désigne le dossier Windows contenant `bin/winutils.exe` et `bin/hadoop.dll`. Les affectations ci-dessous sont limitées au processus PowerShell. Sur la machine testée, `JAVA_HOME` pointait initialement vers le JDK 25.

```powershell
java -version
$env:JAVA_HOME = Split-Path -Parent (Split-Path -Parent (Get-Command java.exe).Source)
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
& $env:PYSPARK_PYTHON -m pip install -r requirements-bigdata.txt
& $env:PYSPARK_PYTHON -m pip check
$unitTemp = Join-Path '.pytest_cache' ([Guid]::NewGuid().ToString('N'))
& $env:PYSPARK_PYTHON -m pytest -q --ignore=tests/integration --basetemp $unitTemp
$sparkTemp = Join-Path '.pytest_cache' ([Guid]::NewGuid().ToString('N'))
& $env:PYSPARK_PYTHON -m pytest -q -s tests/integration --basetemp $sparkTemp
```

Chaque chemin de test est neuf car pytest prend en charge tout le contenu de son répertoire temporaire. Pour exécuter uniquement les 22 tests de phase 1 dans cet environnement, cibler les fichiers `tests/test_alpaca_config.py`, `tests/test_check_historical.py` et `tests/test_check_stream.py`.

## Comprendre le test Spark et Delta

La `SparkSession` fournit l’entrée pour créer un DataFrame, lancer des opérations et accéder aux formats de stockage. `local[2]` utilise deux threads locaux. Le nombre de partitions de shuffle règle le découpage lors de redistributions. Le constructeur accepte le nom d’application, le master, les partitions et l’entrepôt en arguments prioritaires sur les paramètres de `.env.example`.

Le test crée deux bougies artificielles TEST0 et TEST1 et affiche le schéma de leur DataFrame. Delta enregistre les données et décrit les fichiers qui appartiennent à chaque version dans `_delta_log`. Une lecture Delta reconstitue une version cohérente de la table à partir du journal. Le contrôle recherche un commit JSON du journal, vérifie le nombre de lignes, les types et toutes les valeurs relues. La comparaison des instants en microsecondes depuis l’époque Unix évite les décalages liés au fuseau d’affichage de Windows. Le bloc `finally` arrête Spark, puis le répertoire temporaire de la table est supprimé. [Démarrage Delta Lake](https://docs.delta.io/quick-start/)

## Résultats de la validation locale

Les 74 tests ont réussi, dont 22 tests Alpaca simulés, 45 tests des contrats, 6 tests des schémas et de la configuration et 1 intégration Spark et Delta. Les deux lignes synthétiques ont été relues avec les valeurs et les types attendus, y compris le champ de réception à la microseconde. Le contrôle du journal Delta et `pip check` ont réussi. Les quatre exemples du dictionnaire ont également été validés avec Pydantic.

Sous Windows, la JVM a verrouillé des copies de JAR durant sa fermeture. Les répertoires concernés ont été nettoyés après sa sortie. Le [suivi de phase](../PROGRESS_HIBA.md) consigne aussi la réception réelle d’une bougie WebSocket, encore en attente en phase 1.

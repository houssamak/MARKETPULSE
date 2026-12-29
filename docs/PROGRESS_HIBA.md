# Suivi du périmètre de Hiba Sabri

## Publication opérationnelle Superset · 29 décembre 2026

- Suite explicitement demandée par Zakaria : les 1 353 événements Bronze présents sont publiés dans `marketpulse.realtime_bars`, avec upsert par coordonnées Kafka et conservation des dernières données. Le callback de publication du consommateur est optionnel ; le parcours Bronze seul reste disponible.
- `demo_realtime.ps1 -Mode Drain` et `-Mode Follow` intègrent la publication. Le dashboard dédié affiche 1 353 lignes et 1 353 événements, avec refresh 10 secondes, sans changement des tables batch. Une seconde publication rapporte zéro ligne modifiée. Les dix nouveaux tests portent le total à 165 réussites.
- [Procédure et preuves Superset](REALTIME_SUPERSET.md). Cette vue d'événements n'est pas une nouvelle validation de Silver/Great Expectations ; le critère de réception d'une bougie live reste en attente d'une activité IEX réelle.

## Intégration Compose principal · 29 décembre 2026

- Intervention explicitement demandée sur la branche `feature/orchestration-viz-governance` : correction de l'écoute HTTPS NiFi dans Compose, des montages Spark checkpoints/Bronze streaming et du chargement des identifiants NiFi depuis `.env`. Le Compose isolé `marketpulse-hiba` et les validations antérieures ci-dessous sont conservés.
- NiFi est sain, l'interface locale répond HTTP 200, les cinq processeurs du groupe sont RUNNING, sans erreur de validation ni FlowFile en attente. Les 1 329 événements replay présents ont été archivés avant consommation, puis rapprochés par identifiant et payload avec Kafka et Bronze. Un rejeu court supplémentaire a produit 12 événements : **1 341 messages Kafka et 1 341 lignes Bronze**, avec coordonnées Kafka uniques.
- Spark `--available-now` a terminé avec le checkpoint canonique à l'offset 1 341. Une nouvelle exécution sans publication ne crée pas de commit Delta supplémentaire : version 2 inchangée. Aucun checkpoint ni volume n'a été supprimé.
- **155 tests unitaires réussis**, zéro échec. Les tests simulés sont distincts des contrôles Docker/Kafka/Spark réels. Procédure : [REALTIME_DEMO.md](REALTIME_DEMO.md), résultats : [REALTIME_VALIDATION.md](REALTIME_VALIDATION.md).
- Le contrôle WebSocket réel de dix secondes confirme connexion, authentification et souscription AAPL/MSFT/NVDA, mais zéro bougie reçue. La réception live en séance reste un critère obligatoire en attente ; cette intervention ne clôture pas ce point et ne revendique pas une nouvelle validation Gold/ML ou Superset.

## Reprise autonome · Phase 10

- Phases 3 à 9 fusionnées via les PR #3 à #9. NiFi 1.28.1 et Kafka 3.9.1 sont actifs dans le Compose isolé `marketpulse-hiba`. Douze événements Replay reçus avec leurs clés, partition 0 et offsets 30 à 41.
- Validation finale locale. 130 tests réussis, aucun échec. La démonstration historique et Replay a traité 6 096 événements, dont 6 094 valides et deux messages synthétiques mal formés conservés en quarantaine. Silver contient 6 024 bougies distinctes et 50 instruments. Les versions divergentes restent dans Bronze. Le redémarrage Kafka reprend les offsets sans doublon technique.
- Phase 10 fusionnée via la PR #10 au commit `1faf516`. Entrée de démonstration `scripts/demo_hiba.ps1`, avec `-Streaming` et `MP_NIFI_SPOOL` réglé sur `data/hiba-integration/outbox` pour le parcours NiFi. Les cinq tables Delta de la démonstration sont sous `data/hiba-demo/lakehouse`. Prochaine action liée au marché. Confirmer une réception IEX live en séance active avec `python -m ingestion.check_stream --duration 120`.
- Campagne longue terminée le 19 décembre 2026 à 20:59 UTC. **8 246 624 bougies IEX**, 50 actions, 1 050 lots terminés, 1 050 appels HTTP, zéro échec et zéro relance. Fenêtre du 18 décembre 2024 inclus au 18 décembre 2026 exclu. Chaque checkpoint contient l’empreinte vérifiée par le collecteur. Le contrôle de clôture a rapproché les tailles et les comptages des 1 050 fichiers. Les JSONL occupent 2 806 211 902 octets dans `data/campaigns/iex-2024-2026/raw`. Le rapport est sous `data/campaigns/iex-2024-2026/checkpoints/report.json`.

## Reprise autonome · Phase 5

- Phase 4 fusionnée via la PR #4 au commit `3d6be84`.
- Branche `feature/live-collector-replay`. `python -m ingestion.realtime` écrit les événements live et replay dans une boîte d’envoi atomique. Le SDK gère les reconnexions IEX et les souscriptions aux bougies et corrections. Le replay trie les timestamps originaux sur disque.
- Cinq observations réelles rejouées localement. 124 tests unitaires réussis, dont le rejeu et les callbacks live et correction simulés. Le test live en séance reste en attente, le 19 décembre 2026 étant un samedi.
- Action suivante. Provisionner le flow `GetFile → EvaluateJsonPath → PublishKafka` de l’environnement isolé et contrôler les offsets Kafka.

## Reprise autonome · Phase 4

- Phase 3 fusionnée via la PR #3 au commit `ea95cb6`. La campagne IEX 50 actions du 18 décembre 2024 au 18 décembre 2026 exclu a démarré avec des checkpoints sous `data/campaigns/iex-2024-2026/checkpoints` et des JSONL sous `data/campaigns/iex-2024-2026/raw`. Les deux répertoires sont locaux et ignorés.
- Branche `feature/spark-batch-bronze`. `python -m lakehouse.historical` lit les lots terminés du plan courant, contrôle les empreintes et écrit Bronze Delta par date UTC de réception. La relance insère seulement les identifiants absents.
- Non-régression de phase 3 confirmée avec 123 tests. L’intégration Bronze réelle a réussi sur les 6 024 lignes avec deux chargements, schéma, métadonnées, UTC et `_delta_log` vérifiés. Le premier essai a identifié l’encodage des signes égal dans les chemins Hadoop sous Windows, corrigé par le passage de chemins absolus natifs à Spark.
- Action suivante après publication et fusion de la phase 4. Valider les collecteurs live et replay sur `feature/live-collector-replay`. La réception WebSocket en séance reste à vérifier.

## Phase 3 · Collecteur historique Python

**Validation technique locale réussie le 19 décembre 2026** sur `feature/historical-data-collector`, créée depuis `develop` au commit de fusion `83243b9`. La phase 2 a été validée et fusionnée dans la PR #2. La réception WebSocket réelle de phase 1 reste à confirmer.

### Livrables et tests

- `ingestion/historical/` fournit la CLI, les lots, la pagination via le SDK, les temporisations par page, les écritures JSONL atomiques, les manifestes persistants et le référentiel. Les contrats de phase 2 sont réutilisés. Le fichier `config/symbols.yaml` propose 50 symboles distincts. Les paramètres figurent dans `.env.example` et le lecteur YAML déjà installé est fixé dans `requirements-ingestion.txt`.
- [Guide technique](HISTORICAL_INGESTION.md) et [support de soutenance](learning/03_HISTORICAL_COLLECTOR.md). Le futur lecteur Spark devra sélectionner les fichiers intègres du plan voulu. Le mois du répertoire identifie le début de la fenêtre.
- `tests/test_historical_collector.py` couvre 49 scénarios simulés. Les 74 tests précédents, dont l’intégration locale Spark et Delta, ont réussi. Au total, 122 tests unitaires et une intégration réussis, zéro échec. `pip check` a réussi.

### Validation réelle limitée

Du 11 décembre 2026 à 00:00 UTC au 18 décembre à 00:00 UTC exclu, Alpaca IEX a fourni **6 024 bougies** sur cinq dates de cotation. La première observation est datée du 11 à 13:09 UTC, la dernière du 17 à 21:49 UTC.

| Mesure | Résultat |
| --- | --- |
| Symboles | AAPL 2 015, MSFT 1 994, NVDA 2 015 |
| Première exécution | Une page HTTP, aucune relance, limite annoncée 200, durée de collecte 1,516 s |
| Fichier local | Un JSONL de 2 076 846 octets, checkpoint COMPLETED avec une tentative et empreinte vérifiée |
| Relecture | 6 024 enveloppes et UUID distincts, 6 024 observations compatibles avec MarketBar après correspondance des champs |
| Relance identique puis reprise explicite | Un lot ignoré et zéro requête HTTP à chaque fois |
| Actifs Alpaca paper | 50 actifs sur 50, secteur null pour tous, instantané de 11 069 octets au 19 décembre 2026 à 00:23:34 UTC |

### Collecte massive en attente d’autorisation

Le dry-run du 19 décembre 2026 projette 105 fenêtres et 1 050 lots du 18 décembre 2024 au 18 décembre 2026 exclu. Le scénario de dimensionnement donne environ 9,82 millions de lignes, 4,42 Go de JSONL, 1 050 à 2 100 appels selon les hypothèses de pagination et environ deux heures pour le second scénario. Ces estimations restent sensibles aux volumes IEX, aux pages courtes et aux relances. Seule la collecte sur trois symboles a été exécutée. Le démarrage de la phase 4 demande une autorisation séparée.

## Phase 2 · Contrats et environnement Big Data

**Validation technique réussie** sur `feature/data-contracts-environment`, créée depuis `develop` au commit `dbfd166` après fusion de la PR #1. Les conventions des [contrats](DATA_CONTRACTS.md) sont proposées à la revue de l’équipe. La phase 2 a été autorisée avec la réception WebSocket réelle de phase 1 encore en attente.

### Livrables et décisions

- `contracts/` regroupe les énumérations, les contraintes communes, les quatre modèles Pydantic et cinq schémas Spark. La clé métier associe symbole, minute UTC et flux. L’UUID identifie l’événement. Une enveloppe peut porter un payload invalide et la quarantaine conserve son texte et plusieurs motifs.
- `config/paths.py`, `config/spark.py`, `.env.example` et `.gitignore` définissent la session Delta UTC, les emplacements configurables et les exclusions locales.
- `requirements-bigdata.txt` complète le socle Alpaca dans le même environnement. Les versions ont été vérifiées avec Python 3.11.0, Temurin 21.0.13.1, PySpark 4.0.5, Delta 4.0.1, Pydantic 2.14.4, confluent-kafka 2.12.2 et Great Expectations 1.25.0. La version Spark respecte à la fois la matrice Delta et la contrainte de l’extra Spark de Great Expectations.
- `tests/test_contracts.py`, `tests/test_spark_schemas.py` et `tests/integration/test_spark_delta.py` couvrent modèles, configuration et stockage. Le [guide de reproduction](learning/02_DATA_CONTRACTS_ENVIRONMENT.md) accompagne le dictionnaire de données. Le suivi, la feuille de route et `AGENTS.md` incluent les consignes Git et les règles de validation.

### Vérifications effectuées

| Contrôle | Résultat |
| --- | --- |
| Non-régression Alpaca | 22 tests simulés réussis, aucun nouvel appel à Alpaca |
| Contrats et configuration | 45 tests des modèles et 6 tests des schémas et paramètres réussis |
| Spark et Delta locaux | 1 test réussi, 2 bougies synthétiques écrites et relues, schéma affiché, valeurs et instants UTC vérifiés, commit JSON dans `_delta_log` |
| Suite complète | 74 réussites, 0 échec en 59,47 secondes |
| Contrôles complémentaires | `pip check` réussi, imports Kafka et Great Expectations réussis, quatre exemples JSON validés avec aller-retour |

Le processus de test a utilisé le JDK 21 présent dans le PATH en remplacement du JDK 25 indiqué par `JAVA_HOME` pour ce processus uniquement. Spark a signalé des copies temporaires de JAR verrouillées à l’arrêt sous Windows. Les deux dossiers temporaires concernés ont été nettoyés après la sortie de Java. Les tables de test ont été supprimées automatiquement. Le moteur Docker local était arrêté. Les essais ont utilisé directement Spark et Delta sous Windows.

Houssam doit pouvoir examiner la jointure sur le symbole et les secteurs inconnus. Avec Zakaria, valider les volumes, les chemins de checkpoints et le nom du futur topic.

## Phase 1 · Historique des validations

**Phase 1 · Initialisation et validation de la source Alpaca — PARTIELLEMENT VALIDÉE le 18 décembre 2026.**

Le dépôt local `MARKETPULSE` utilise `https://github.com/houssamak/MARKETPULSE.git` comme `origin`. Les branches locales `develop` et `feature/alpaca-source-validation` existaient déjà au commit `b57965b`, chacune avec sa branche de suivi `origin`. La branche active était déjà la branche de travail. Au départ, `README.md` était le seul fichier suivi. L’arborescence, ses fichiers `.gitkeep`, la configuration locale, le modèle `.env.example`, les règles d’ignorance et la liste de dépendances existaient.

## Tâches réalisées

- Vérification de Python 3.11.0 dans le `.venv` existant. Versions vérifiées et fixées dans `requirements-ingestion.txt` avec alpaca-py 0.45.0, python-dotenv 1.2.4, pandas 3.1.2 et pytest 9.2.0. `pip check` a confirmé la cohérence de l’installation.
- Vérification de la présence des trois variables Alpaca sans afficher leurs valeurs. Plusieurs règles d’ignorance couvrent les secrets, les données locales et les artefacts de développement. Git ignore `.env` et le CSV et permet d’ajouter `.env.example`.
- Deux scripts de contrôle utilisant les mêmes symboles et le même flux IEX. L’historique utilise sept jours calendaires UTC complets qui se terminent avant les dernières 24 heures. Le streaming observe une connexion pendant 120 secondes par défaut et vérifie le message de confirmation d’Alpaca.
- Suite pytest avec configuration isolée, client REST simulé et trames WebSocket simulées injectées dans le SDK.

## Fichiers

| Fichier | État et rôle |
| --- | --- |
| `config/alpaca.py` | Créé. Charge les identifiants et sélectionne IEX. |
| `ingestion/check_historical.py` | Créé. Interroge Alpaca, valide les bougies historiques et enregistre l’échantillon. |
| `ingestion/check_stream.py` | Créé. Observe l’authentification, la confirmation de souscription et les bougies du flux. |
| `tests/test_alpaca_config.py`, `tests/test_check_historical.py`, `tests/test_check_stream.py` | Créés. Couvre la configuration, les résultats historiques et les états WebSocket. |
| `.gitignore`, `requirements-ingestion.txt` | Complétés. Règles d’ignorance et versions utilisées. |
| `AGENTS.md`, `docs/ROADMAP_HIBA.md`, `docs/PROGRESS_HIBA.md`, `docs/learning/01_SOURCE_VALIDATION.md` | Créés. Consignes, feuille de route, suivi et explications pédagogiques. |
| `data/samples/historical_sample.csv` | Généré localement par Alpaca REST et ignoré par Git. |

## Résultats

| Contrôle | Résultat observé |
| --- | --- |
| Tests unitaires | 22 exécutés, 22 réussis, 0 échec ou erreur. Les appels réseau sont simulés. |
| Alpaca REST IEX réel | 6 090 bougies à la minute. AAPL 2 052, MSFT 2 011, NVDA 2 027. |
| Fenêtre historique demandée | Du 10 décembre 2026 à 00:00:00 UTC au 16 décembre 2026 à 23:59:59 UTC, bornes incluses. |
| Horodatages observés | Du 10 décembre 2026 à 13:19 UTC au 16 décembre 2026 à 21:26 UTC. |
| CSV historique | 6 090 lignes de données et un en-tête. `trade_count` et `vwap` sont présents. |
| WebSocket IEX réel | Connexion, authentification et souscription aux trois symboles confirmées. Essai lancé vers 22:25 UTC après la clôture de la séance prolongée IEX. 0 bougie pendant 120 secondes, code de sortie 2. |

## Aide au diagnostic

- Le bac à sable refusait l’accès à l’interpréteur de base référencé par le `.venv`. L’exécution autorisée hors du bac à sable a permis de réutiliser cet environnement et de joindre Alpaca.
- Le premier passage pytest a rencontré un dossier temporaire Windows inaccessible et une bougie simulée dépourvue de `n` et `vw`. La relance a utilisé un répertoire de test local unique et une trame conforme au modèle `Bar` du SDK.
- Les appels privés de `StockDataStream` utilisés pour observer les confirmations sont liés à la version 0.45.0. Le test WebSocket simulé exerce ces appels et le décodage du modèle `Bar`.

## Reste à valider

Relancer `python -m ingestion.check_stream --duration 120` depuis le `.venv` durant une séance de marché active. Une bougie IEX réelle doit parvenir au callback pour achever la validation du streaming. Aucune erreur de connexion ou d’autorisation Alpaca n’a été observée lors du premier essai.

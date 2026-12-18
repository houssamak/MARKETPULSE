# Phase 1 · Validation de la source Alpaca

## La source de données de MarketPulse

Alpaca Market Data fournit les observations boursières que les futurs traitements MarketPulse utiliseront. Le test historique demande des observations déjà disponibles. Le test en direct écoute les nouvelles observations. Les deux utilisent le même ensemble de symboles (`AAPL`, `MSFT`, `NVDA`) et des bougies à la minute. [Présentation de l’API Market Data](https://docs.alpaca.markets/us/docs/about-market-data-api)

| Approche | Fonctionnement | Application dans MarketPulse |
| --- | --- | --- |
| REST | Le client envoie une requête HTTP avec des paramètres. Le serveur renvoie une réponse, éventuellement paginée. | Demander les bougies historiques d’une période précise via `get_stock_bars`. |
| WebSocket | Le client ouvre une connexion bidirectionnelle persistante, s’authentifie et demande une souscription. Le serveur pousse ensuite les nouveaux messages sur cette connexion. | Recevoir les nouvelles bougies minute dès que le flux IEX les publie. |
| Batch | Un traitement traite un ensemble borné de données en une exécution. | À terme, charger des lots historiques dans Bronze. Le test REST récupère déjà un lot borné. |
| Streaming | Un traitement reçoit et traite les événements au fil du temps. | À terme, acheminer les observations vers Kafka et Spark. Le test WebSocket observe le flux pendant une courte durée. |

REST et WebSocket sont des moyens d’échanger des données. Batch et streaming décrivent comment les données arrivent au traitement et y sont prises en charge. [API historique](https://docs.alpaca.markets/us/docs/historical-api), [protocole WebSocket](https://docs.alpaca.markets/us/docs/streaming-market-data)

### Ce que couvre IEX

IEX est l’Investors Exchange, une place boursière américaine. Les prix, volumes et minutes disponibles reflètent les échanges observés sur cette place. Le flux consolidé SIP agrège les transactions de plusieurs places américaines. Une minute sans échange admissible sur IEX peut manquer dans le CSV. Les week-ends, jours fériés et horaires de séance influencent aussi la disponibilité des bougies. [FAQ Alpaca sur IEX et SIP](https://docs.alpaca.markets/us/docs/market-data-faq), [flux d’actions Alpaca](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data)

La proposition pour la suite du projet associe le symbole, le début de minute UTC et le flux fournisseur pour identifier une observation. Le mode d’acquisition indique comment cette observation est arrivée, par historique, direct ou replay. Une même bougie IEX peut ainsi être rapprochée à partir de deux modes d’acquisition.

### Lecture d’une bougie OHLCV

| Champ | Signification |
| --- | --- |
| `symbol` | Identifiant de l’action. |
| `timestamp` | Début de la minute agrégée, exprimé en UTC. |
| `open` | Premier prix admissible de la minute. |
| `high` | Prix admissible le plus élevé. |
| `low` | Prix admissible le plus bas. |
| `close` | Dernier prix admissible de la minute. |
| `volume` | Quantité de titres échangés prise en compte dans l’agrégat. |
| `trade_count` | Nombre de transactions, lorsque le SDK fournit ce champ. |
| `vwap` | Prix moyen pondéré par le volume, lorsqu’il est disponible. |

Alpaca applique des règles d’inclusion selon les conditions associées aux transactions. Les bougies minute sont émises après la fin de la minute agrégée. [Documentation des bougies minute](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data#bars)

## Configuration locale et SDK

Une variable d’environnement est une valeur de configuration lue par le processus Python. Le fichier local `.env` fournit `ALPACA_API_KEY`, `ALPACA_SECRET_KEY` et `ALPACA_DATA_FEED`. `python-dotenv` charge les valeurs du fichier à la racine du dépôt. Les valeurs déjà injectées dans l’environnement ont priorité, ce qui permet d’utiliser le même code en conteneur. Le modèle `.env.example` montre les noms attendus avec les deux champs secrets vides.

`.gitignore` écarte des ajouts ordinaires à Git le fichier local `.env`, le CSV téléchargé, l’environnement virtuel et d’autres artefacts de développement. Une règle d’ignorance s’applique aux fichiers non suivis. La commande `git ls-files -- .env` sert à vérifier séparément si Git suit déjà ce fichier.

Le SDK officiel `alpaca-py` prépare les requêtes, gère le protocole et convertit les réponses dans ses modèles. Le client `StockHistoricalDataClient` récupère les bougies historiques et fournit un `BarSet` convertible en tableau pandas avec `.df`. `StockDataStream` authentifie le WebSocket et appelle une coroutine pour chaque bougie à laquelle le client est abonné. [SDK historique](https://alpaca.markets/sdks/python/api_reference/data/stock/historical.html), [SDK temps réel](https://alpaca.markets/sdks/python/api_reference/data/stock/live.html)

## Rôle des fichiers et des fonctions

### `config/alpaca.py`

`load_settings` charge la configuration, indique par leur nom les clés absentes ou vides et retourne un objet `AlpacaSettings` avec le flux `DataFeed.IEX`. IEX est la valeur par défaut de `ALPACA_DATA_FEED`. Une autre valeur est signalée comme une erreur de configuration. Les deux champs de clés sont exclus de la représentation textuelle de l’objet.

### `ingestion/check_historical.py`

1. `build_request` construit une `StockBarsRequest` avec `TimeFrame.Minute`. Après avoir reculé de 24 heures par rapport à l’instant de référence UTC, le script prend le dernier minuit UTC à cette date et sélectionne les sept jours complets qui le précèdent. La fin envoyée vaut 23:59:59 du dernier jour retenu, car les deux bornes Alpaca sont inclusives. [Référence de l’API des bougies historiques](https://docs.alpaca.markets/us/reference/stockbars)
2. `main` initialise le client et exécute `get_stock_bars`. Le SDK gère la pagination de la requête. Le script donne des messages spécifiques pour l’authentification, les permissions, les limites d’API et les erreurs réseau.
3. `validate_bars` vérifie que le tableau contient des données et remet le symbole et l’horodatage, placés dans l’index par le SDK, dans des colonnes. Elle vérifie les colonnes essentielles, les valeurs manquantes, la présence des trois symboles et convertit les horodatages en UTC. Elle conserve les colonnes supplémentaires du SDK.
4. `save_sample` écrit `data/samples/historical_sample.csv` sans index pandas. `print_summary` affiche cinq lignes, les comptages par symbole et les dates extrêmes.

### `ingestion/check_stream.py`

1. `ValidationStream` étend `StockDataStream`, choisit IEX et enregistre `on_bar` via `subscribe_bars` pour les trois symboles.
2. `observe` attend le message d’ouverture, puis la réponse d’authentification du serveur. Elle envoie ensuite la demande de souscription. `_dispatch` reconnaît la confirmation du serveur et vérifie les trois symboles avant d’annoncer la souscription.
3. `on_bar` est une fonction déclarée avec `async def`. Le SDK l’attend avec `await` après avoir décodé un message de bougie. La boucle d’événements peut attendre le réseau entre deux messages. Le callback incrémente le compteur et affiche les champs OHLCV et l’horodatage UTC.
4. `run_check` fixe le délai total d’observation et ferme le WebSocket dans un bloc `finally`, y compris après une erreur ou une interruption. `main` lit `--duration` et lance la boucle asyncio. Le code de sortie vaut `0` après réception de bougies, `1` en cas d’échec, `2` après une souscription confirmée sans bougie et `130` après Ctrl+C.

Le SDK fournit plusieurs étapes internes pour l’ouverture, l’authentification, l’envoi des souscriptions et la lecture des trames. Le diagnostic utilise ces étapes de la version 0.45.0 pour restituer séparément chaque confirmation. La mise à jour du SDK doit passer par les tests de trames simulées et un nouvel essai réel.

### Fichiers de test et de suivi

- `tests/test_alpaca_config.py` vérifie les variables locales, l’absence de clés, la priorité de l’environnement et la sélection d’IEX.
- `tests/test_check_historical.py` construit des tableaux fictifs et simule le client REST. Il vérifie la fenêtre UTC, les colonnes, le CSV, les symboles et les erreurs.
- `tests/test_check_stream.py` simule le transport WebSocket avec des trames MessagePack que le SDK décode. Les scénarios couvrent les confirmations, une bougie, l’absence d’événement et les erreurs réseau ou de droits.
- `requirements-ingestion.txt` fixe les versions. `AGENTS.md` consigne les pratiques du dépôt. La feuille de route et le suivi décrivent les livrables, les dépendances et les résultats réels.

Un test unitaire remplace les services externes par des données ou des objets contrôlés. Il s’exécute sans identifiants réels et quelle que soit l’heure. Les deux scripts d’intégration joignent Alpaca avec la configuration locale. Pour le streaming, la réception effective d’une bougie complète le test d’intégration.

## Reproduire depuis la racine du dépôt dans PowerShell

Réutiliser le `.venv` s’il fonctionne. Pour une première installation, vérifier Python avec `py -3.11 --version`, puis créer l’environnement avec `py -3.11 -m venv .venv`. Lors d’une première configuration, copier `.env.example` vers `.env` si ce dernier est absent et renseigner les clés localement.

```powershell
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip install -r requirements-ingestion.txt
.\.venv\Scripts\python.exe -m pip check
git check-ignore -- .env data/samples/historical_sample.csv
git ls-files -- .env
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ingestion.check_historical
.\.venv\Scripts\python.exe -m ingestion.check_stream --duration 120
```

Si le répertoire temporaire Windows de pytest est inaccessible, donner un chemin local neuf à pytest.

```powershell
$marketpulseTestDir = Join-Path '.pytest_cache' ([Guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe -m pytest -q --basetemp $marketpulseTestDir
```

## Résultats obtenus le 18 décembre 2026

- Environnement réel. Python 3.11.0, alpaca-py 0.45.0, python-dotenv 1.2.4, pandas 3.1.2 et pytest 9.2.0.
- Tests unitaires. 22 réussites, 0 échec ni erreur. Les identifiants et les bougies de ces tests sont fictifs.
- REST réel. 6 090 lignes dans le CSV, dont 2 052 pour AAPL, 2 011 pour MSFT et 2 027 pour NVDA. Les observations vont du 10 décembre à 13:19 UTC au 16 décembre à 21:26 UTC. Le CSV contient aussi `trade_count` et `vwap`.
- WebSocket réel. Connexion, authentification et souscriptions confirmées. Le contrôle a commencé vers 22:25 UTC, après la fin de la séance prolongée IEX à 17:00 heure de New York. Aucune bougie reçue. La réception reste à confirmer pendant une séance active, de préférence pendant la séance régulière de 09:30 à 16:00 heure de New York, en tenant compte du calendrier de la place. [Horaires de séance IEX](https://storage.googleapis.com/assets-bucket/exchange/assets/IEX_FIX_Specification.pdf#page=3), [calendrier des jours fériés](https://www.nyse.com/trade/hours-calendars)

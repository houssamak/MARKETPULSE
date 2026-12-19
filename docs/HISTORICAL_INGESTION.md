# Collecte historique Alpaca IEX

Le collecteur écrit des événements JSONL sur le stockage local de MarketPulse. La phase 3 valide l’outil sur trois actions. La collecte des deux années pour les 50 actions nécessite une autorisation distincte.

## Périmètre et paramètres

[config/symbols.yaml](../config/symbols.yaml) contient les 50 symboles proposés par Hiba. Le lecteur normalise la casse, trie les symboles et refuse les doublons. Les commandes acceptent également une liste explicite. Un titre absent du référentiel est signalé dans `missing` et un titre inactif dans `inactive`. Les symboles restent ceux de la configuration.

Choisir aujourd’hui des entreprises encore cotées expose l’étude à un **biais de survivance**. Les entreprises disparues pendant la période ont moins de chances de figurer dans la liste. Une analyse représentative de l’univers historique demanderait un référentiel daté et des règles d’entrée et de sortie. Le statut actif actuel ne garantit aucune couverture passée.

### Configuration locale

Lancer les commandes depuis la racine du dépôt dans PowerShell. Python 3.11 et les dépendances de `requirements-ingestion.txt` suffisent pour ces commandes. Le lecteur YAML utilise `ruamel.yaml` 0.19.1 déjà présent dans l’environnement Big Data. Les paramètres du processus priment sur `.env`. Conserver les deux clés Alpaca dans la configuration locale, avec `ALPACA_DATA_FEED=iex`.

| Paramètre | Option CLI | Défaut |
| --- | --- | --- |
| `MP_HISTORICAL_BATCH_SIZE` | `--batch-size` | 5 symboles |
| `MP_HISTORICAL_WINDOW_DAYS` | `--window-days` | 7 jours calendaires |
| `MP_HISTORICAL_MAX_RETRIES` | `--max-retries` | 3 relances, soit 4 essais au total par page |
| `MP_HISTORICAL_REQUEST_INTERVAL` | `--request-interval` | 0,4 seconde entre départs de requêtes |
| `MP_RAW_HISTORY` | — | `data/raw/history` via `LakehousePaths` |
| `MP_HISTORICAL_CHECKPOINT_PATH` | — | `<MP_CHECKPOINTS>/historical`, soit `data/checkpoints/historical` |
| `MP_HISTORICAL_INSTRUMENTS_PATH` | `--output` de `instruments` | `<MP_RAW_HISTORY>/_instruments.json` |

Utiliser des répertoires dédiés et exclus de Git pour les surcharges. Le modèle [des paramètres](../.env.example) décrit les racines configurables.

## Commandes

```powershell
$python = '.\.venv\Scripts\python.exe'
& $python -m ingestion.historical.cli --help
& $python -m ingestion.historical.cli collect --symbols AAPL MSFT NVDA --start 2026-12-11 --end 2026-12-18
& $python -m ingestion.historical.cli collect --symbols AAPL MSFT NVDA --start 2026-12-11 --end 2026-12-18 --resume
& $python -m ingestion.historical.cli status
& $python -m ingestion.historical.cli instruments --universe config/symbols.yaml
& $python -m ingestion.historical.cli collect --universe config/symbols.yaml --years 2 --dry-run
```

La simulation calcule le plan hors ligne, sans écrire de manifeste. Pour une nouvelle collecte relative, la fin exclusive est le début UTC de la veille. On réserve ainsi au moins 24 heures avant la collecte. La date de début est son anniversaire deux ans plus tôt, avec rabattement du 29 au 28 février si nécessaire. La première exécution réelle enregistre ces dates dans `periods/` pour la combinaison univers, années et découpage. Une relance, même un autre jour, les réutilise. Avec `--years`, `--resume` exige la présence de cet enregistrement. Pour une autre période, fournir des dates absolues.

### Campagne complète après autorisation

Vérifier l’espace libre et le plan, puis lancer la première commande. En cas d’interruption, garder les mêmes chemins, symboles, tailles de lot et fenêtres. La deuxième commande reprend le travail. Pour reproduire exactement les dates du dry-run du 19 décembre 2026, remplacer `--years 2` par `--start 2024-12-18 --end 2026-12-18`.

```powershell
.\.venv\Scripts\python.exe -m ingestion.historical.cli collect --universe config/symbols.yaml --years 2
.\.venv\Scripts\python.exe -m ingestion.historical.cli collect --universe config/symbols.yaml --years 2 --resume
```

Les diagnostics vont sur stderr. Le résumé JSON va sur stdout. Le code de sortie est 0 pour une exécution réussie, 1 pour une erreur de collecte, une reprise indisponible, un état incomplet ou un instrument manquant, 2 pour une erreur de syntaxe CLI et 130 pour une interruption clavier. Un lot valide vide est compté dans `empty`. Les compteurs par symbole incluent les zéros. Il est important d’examiner les absences, même lorsque toutes les pages ont été obtenues.

## Architecture et protocole

1. `cli.py` choisit le plan, les chemins et le mode. Le verrou système exclusif sur les répertoires de données et de checkpoints protège les écritures locales et se libère à la fermeture du processus. Le fichier de verrou peut rester vide sur disque.
2. `batching.py` forme les groupes et les fenêtres UTC jointives `[start, end)`. Chaque fenêtre recommence exactement à la fin exclusive de la précédente. La dernière et le dernier groupe peuvent être plus petits.
3. `client.py` utilise `StockHistoricalDataClient`, `StockBarsRequest`, `TimeFrame.Minute`, `DataFeed.IEX` et `Adjustment.RAW`. Les bornes Alpaca sont inclusives. Une seconde est soustraite à la borne de fin pour couvrir les débuts de minutes de la fenêtre. Les prix bruts préservent l’observation du fournisseur. Un split ou un détachement de dividende peut introduire une rupture de prix mécanique. Houssam devra choisir et documenter le traitement des opérations sur titres avant le calcul des rendements et de la volatilité. [Barres historiques Alpaca](https://docs.alpaca.markets/us/reference/stockbars)
4. Avec alpaca-py 0.45.0, `get_stock_bars` appelle `_get_marketdata` avec des pages de 10 000 observations au maximum, tous symboles confondus. Le SDK suit `next_page_token` jusqu’à épuisement, même si une page est courte. La requête laisse la limite totale libre. `HistoricalClient.get` vérifie chaque page et refuse les curseurs répétés. Une page en erreur empêche la publication du lot. La mémoire utilisée pour les bougies est limitée à un lot SDK. [Client historique](https://alpaca.markets/sdks/python/api_reference/data/stock/historical.html)
5. `retry.py` place une session HTTP temporisée dans le SDK pour couvrir chaque page. Les réponses non 200 sont traitées avant la boucle de réessai native, ce qui évite deux budgets concurrents. Tester à nouveau cette intégration privée lors d’un changement de SDK. Les délais de connexion et de lecture sont respectivement 10 et 60 secondes. Les erreurs réseau temporaires, 429, 500, 502, 503 et 504 déclenchent une attente de 1, 2, 4 secondes et ainsi de suite, plafonnée à 64 secondes avant un jitter de 0 à 0,5 seconde. `Retry-After` en secondes ou date HTTP impose une attente minimale. Les codes 401 et 403 interrompent la campagne. Une erreur permanente comme 400 ou 422 échoue sans relance automatique. La reprise d’un lot incomplet repart de sa première page.
6. `collector.py` coordonne les lots et consolide les statistiques. `instruments.py` lit séparément les actifs US equity avec `TradingClient.get_all_assets` en mode paper, dans une session limitée aux GET. L’instantané JSON contient la source, la date UTC, les absences et le tableau `instruments` conforme au modèle `Instrument`. Le secteur reste null quand Alpaca ne le fournit pas. Une nomenclature sectorielle externe demanderait un choix collectif de source, de licence et de date de validité. [Référentiel Alpaca](https://docs.alpaca.markets/us/reference/get-v2-assets-1)

### Limites de la source

Alpaca documente pour Basic un historique actions depuis 2016, 200 appels historiques par minute et une restriction sur les 15 minutes les plus récentes, notamment pour SIP. L’en-tête de la requête IEX réelle indique 200. Le nom commercial du forfait reste inconnu. Le réglage de 0,4 seconde vise au plus environ 150 départs par minute dans ce processus. Le client tient aussi compte de la limite annoncée et de l’heure de réinitialisation si le quota restant atteint zéro. Les autres processus utilisant le compte peuvent consommer le même quota. [Offres de données](https://docs.alpaca.markets/us/docs/about-market-data-api)

IEX représente une place américaine. Les minutes sans transaction admissible, les jours de fermeture et les dates de disponibilité des actions modifient la couverture. Les observations hors séance régulière restent dans les fichiers. Une absence de bougie ne signifie pas forcément une erreur réseau. [FAQ IEX et SIP](https://docs.alpaca.markets/us/docs/market-data-faq)

## Stockage et reprise

```text
data/raw/history/
  window_year=2026/window_month=12/batch_<sha256>.jsonl
  _instruments.json
data/checkpoints/historical/
  periods/<empreinte>.json
  batches/<empreinte>.json
  latest.json
  report.json
```

Le partitionnement correspond à la **date de début de fenêtre**. Une fenêtre à cheval sur deux mois reste dans un fichier. Pour filtrer les bougies d’un mois, examiner toutes les fenêtres qui le recouvrent. La propriété `payload.bar.t` donne la minute de chaque observation.

Le lot est identifié par le SHA-256 de sa description canonique, avec symboles triés, bornes UTC, fournisseur, flux, granularité et ajustement. Les manifestes JSON individuels permettent une réécriture atomique de taille limitée et une inspection directe. Ce choix vise un écrivain local. Pour plusieurs machines, réexaminer la coordination des écritures et les garanties du stockage partagé.

| État | Signification et reprise |
| --- | --- |
| PENDING | Le lot figure dans `latest.json` et attend son premier manifeste individuel. |
| RUNNING | Le traitement a commencé. Le manifeste enregistre ensuite la taille, les comptages et l’empreinte calculée pendant l’écriture du temporaire. |
| COMPLETED | Le fichier a été vidé sur disque, renommé atomiquement puis contrôlé par taille et SHA-256. Une réponse vide réussie possède un fichier de 0 octet et son empreinte. |
| FAILED | Un échec est enregistré avec son diagnostic. La prochaine exécution reprend le lot. |

Si une interruption arrive après le renommage, un fichier conforme au manifeste RUNNING passe à COMPLETED sans appel HTTP. Un fichier absent ou corrompu entraîne une nouvelle acquisition. Le compteur `attempts` compte les démarrages du lot. `http_calls` et `retries` détaillent sa dernière tentative. Les dates, les chemins relatifs et le dernier diagnostic permettent l’audit. La commande `status` lit les états du dernier plan. La relance effectue la vérification physique.

`report.json` résume la dernière exécution achevée. `rows` inclut les lots réutilisés, `downloaded` les observations récupérées pendant ce lancement. Un rapport ultérieur remplace le précédent. Un arrêt brutal peut laisser un temporaire caché qui ne correspond pas au motif des fichiers publiés.

## Interface avec le futur Spark Batch

Chaque ligne UTF-8 est une [MarketEventEnvelope](DATA_CONTRACTS.md) v1.0.0. Les métadonnées portent `provider=alpaca`, `feed=iex`, `event_type=bar`, `acquisition_mode=historical` et l’instant UTC de réception du lot complet. Le dictionnaire `payload` regroupe le symbole et la réponse SDK désérialisée sous `bar`. Les octets HTTP d’origine ne sont pas archivés.

| Source | Signification |
| --- | --- |
| `payload.symbol` | Symbole issu du regroupement Alpaca |
| `payload.bar.t` | Début de minute |
| `payload.bar.o/h/l/c` | Ouverture, maximum, minimum, clôture |
| `payload.bar.v/n/vw` | Volume, nombre de transactions, prix pondéré |

Les champs fournisseur supplémentaires et les valeurs métier invalides restent conservés. Le futur lecteur devra prendre les chemins des manifestes COMPLETED du plan sélectionné et conserver la représentation JSON de `payload` dans `raw_payload`. Une lecture globale de toutes les campagnes pourrait recouvrir plusieurs fois certaines périodes. Le référentiel et les manifestes sont exclus de la lecture des bougies.

L’UUID v5 de l’événement combine l’identité du lot, le symbole, la position dans sa liste et l’empreinte du contenu brut. À ordre et contenu identiques, une relance retrouve l’identifiant initial. Deux versions d’une minute reçues ensemble restent distinctes. Une modification du découpage ou de l’ordre peut changer les UUID. Une relance ordinaire réutilise les lots intègres. Pour examiner ultérieurement des corrections publiées après collecte, conserver la première campagne et choisir d’autres racines de données **et** de checkpoints. Le rapprochement métier ultérieur utilisera `(symbol, timestamp, feed)`.

## Mesures et projection

Le 19 décembre 2026, une fenêtre de sept jours sur AAPL, MSFT et NVDA a produit 6 024 lignes sur une page HTTP pour 2 076 846 octets. La relance a ignoré le lot, sans appel réseau. Les 50 instruments étaient actifs et aucun secteur n’était fourni.

Le dry-run du 19 décembre porte sur le 18 décembre 2024 inclus au 18 décembre 2026 exclu. Il donne 105 fenêtres de 7 jours au maximum, 10 groupes et **1 050 lots**. La projection de 9 821 273 lignes utilise 730 / 365,25 × 252 séances × 390 minutes × 50 actions. Le volume au ratio observé de 345 octets par ligne serait proche de 3,39 Go. Le plan réserve 450 octets par ligne, soit 4,42 Go décimaux de JSONL. Prévoir environ 5 Go disponibles pour cette étape, puis dimensionner séparément les tables futures.

Une semaine de cinq séances régulières et cinq symboles représente 9 750 minutes théoriques. Le scénario à une page complète par lot donne 1 050 appels. Avec une page supplémentaire par lot, il donne 2 100 appels. À trois secondes de traitement et 0,4 seconde de temporisation par requête, ce second scénario représente 7 140 secondes, soit environ deux heures. Les pages courtes, les heures étendues, les retries et les limites du compte peuvent augmenter la durée et le nombre d’appels. Ces chiffres sont des estimations. La campagne complète attend l’autorisation de Hiba.

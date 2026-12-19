# Phase 3 · Comprendre le collecteur historique

## Du marché au fichier local

Un collecteur historique récupère les observations d’une période passée, conserve leur provenance et mémorise ce qu’il a déjà sauvegardé. Dans MarketPulse, il fournit des fichiers que le futur traitement Spark Batch pourra relire indépendamment du réseau.

Alpaca expose une API REST. Le SDK transmet une requête HTTP GET contenant les symboles, les dates, la granularité et le flux. Le serveur vérifie les identifiants puis renvoie des valeurs JSON et, si nécessaire, un curseur vers la suite. En phase 3 les données viennent exclusivement d’IEX, une seule place de cotation. Les volumes correspondent donc à la couverture de cette source. [Données historiques Alpaca](https://docs.alpaca.markets/us/reference/stockbars)

Une bougie OHLCV résume une minute de transactions admissibles. Open et Close représentent les premier et dernier prix, High et Low les extrêmes, Volume la quantité échangée. Alpaca peut aussi fournir le nombre de transactions et le prix pondéré par les volumes. Une minute sans transaction admissible peut manquer.

L’ajustement `raw` conserve les prix observés à l’époque. Lors d’une division par deux du prix unitaire liée à un split de deux actions pour une, une série brute peut afficher une chute mécanique de 50 %. Avant de calculer la volatilité, l’équipe devra tenir compte de ces opérations.

## Exemple de déroulement

1. Hiba demande AAPL, MSFT et NVDA du 11 décembre 2026 inclus au 18 décembre exclu. La CLI lit les arguments et prépare les chemins. Le programme acquiert les verrous d’écriture locaux.
2. Le plan réserve un groupe de trois actions et une fenêtre de sept jours. La requête Alpaca se termine le 17 à 23:59:59 UTC car son paramètre de fin est inclusif.
3. Le programme enregistre l’état RUNNING. Le SDK récupère les pages nécessaires pour ce lot. Si une page échoue définitivement, les pages précédentes du lot ne suffisent pas pour le déclarer terminé.
4. Le programme parcourt chaque liste de bougies par symbole et ajoute les métadonnées du contrat de phase 2. Il écrit les lignes dans un fichier temporaire.
5. Il sauvegarde l’empreinte attendue, termine l’écriture, renomme le fichier et vérifie le résultat. Il enregistre ensuite COMPLETED.
6. Le rapport JSON décrit la période, le volume, la durée et les erreurs. Au lancement suivant, le programme vérifie le fichier existant avant de décider si une requête est utile.

### Pourquoi découper puis paginer ?

Le **batching** organise le travail côté application. Par exemple, 50 symboles répartis par groupes de cinq forment dix groupes. Une période de 730 jours découpée en fenêtres de sept jours donne 105 fenêtres, dont une dernière de deux jours. Le collecteur planifie donc 1 050 lots. Il garde les bougies d’un seul lot en mémoire.

La **pagination** organise la réponse côté serveur. Supposons que le premier lot contienne 10 200 bougies. Une première page peut livrer 10 000 lignes et fournir un curseur. La page suivante peut livrer les 200 autres. Le SDK suit les curseurs jusqu’à épuisement. Il arrive que les premiers symboles occupent toute la première page. C’est pourquoi le test simulé vérifie l’arrivée d’un autre symbole sur une page ultérieure.

### Que se passe-t-il si Alpaca ralentit ?

Le rate limiting espace les départs des requêtes pour rester sous le quota. L’essai réel a renvoyé une limite de 200 par minute. Avec un intervalle de 0,4 seconde, un seul processus démarre au maximum environ 150 requêtes par minute. Un compteur couvre les pages et les nouvelles tentatives.

Un code 429 signale une limitation. Une erreur 503 ou un timeout peut venir d’un problème temporaire. Le backoff exponentiel laisse une seconde, puis deux, puis quatre entre les essais. Le jitter ajoute une petite durée aléatoire pour que deux applications en difficulté aient moins de chances de réessayer exactement en même temps. Une consigne `Retry-After` plus longue est respectée. Une erreur 401 ou 403 arrête la collecte, car les identifiants ou les droits doivent être contrôlés.

### Pourquoi un checkpoint et une écriture atomique ?

Le checkpoint est la mémoire persistante du lot. Son nom dérive des paramètres de la requête. Il conserve les dates, l’état, les compteurs, le chemin du fichier et une empreinte de son contenu. Une empreinte SHA-256 permet de détecter une modification accidentelle, même si le fichier conserve sa taille.

Une écriture atomique publie le fichier à son emplacement définitif en une opération de renommage sur le même volume. Le fichier temporaire reste séparé pendant la construction. Si le programme s’arrête juste après le renommage, la reprise trouve l’empreinte attendue dans le manifeste RUNNING. Elle peut reconnaître le fichier achevé et terminer le checkpoint. Si le fichier est incomplet, le lot est réacquis.

L’**idempotence** signifie ici que répéter la même demande conserve un seul fichier intact pour le lot et évite de multiplier les observations. Une tentative technique retrouve les mêmes UUID quand le contenu et sa position sont identiques. Un changement du contenu produit un autre identifiant. Deux corrections de la même minute correspondent toujours à la même clé métier.

## Lire une ligne JSONL

JSON Lines range un objet JSON autonome par ligne. On peut parcourir un fichier ligne par ligne et lire plusieurs fichiers en parallèle. Exemple synthétique de structure, avec une valeur d’ouverture volontairement invalide.

```json
{"event_id":"ab3352d9-af4a-4e7b-8090-77f3decbd851","provider":"alpaca","feed":"iex","acquisition_mode":"historical","event_type":"bar","received_at":"2026-12-19T00:20:00Z","schema_version":"1.0.0","payload":{"symbol":"TEST","bar":{"t":"2026-12-11T14:30:00Z","o":-1,"h":12,"l":9,"c":11,"v":20}}}
```

L’enveloppe conserve le contenu brut désérialisé et la provenance. Le modèle normalisé `MarketBar` exigerait un prix d’ouverture positif et compris entre le minimum et le maximum. Le futur contrôle qualité pourra alors justifier un rejet à partir de la ligne d’origine. La collecte garde cette observation pour permettre le diagnostic.

`event_id` sert au suivi technique. La clé métier de cette bougie est composée du symbole TEST, de la minute UTC du 11 décembre à 14:30 et du flux IEX. Elle reste identique si une autre acquisition apporte une correction. `received_at` correspond au moment où le lot complet arrive chez le collecteur.

## Le référentiel

Le référentiel permet de relier un symbole à la société, à sa place de cotation et à ses attributs disponibles. Il est horodaté pour distinguer la situation actuelle de la situation historique. Le secteur manquant reste explicitement inconnu. Un titre présent aujourd’hui a pu entrer en bourse après le début de la période. Sélectionner uniquement des sociétés actuelles peut sous-représenter celles qui ont disparu entre-temps.

## Guide de lecture du code

| Fichier | Points à suivre |
| --- | --- |
| `config/symbols.yaml` | Les 50 valeurs proposées dans la clé `symbols`. |
| `ingestion/historical/__init__.py` | Déclare le package du collecteur. |
| `batching.py` | `read_universe` et `normalize_symbols` contrôlent la liste. `Plan.batches` génère les lots. `Batch.batch_id` donne leur identité. `Plan.estimate` calcule les scénarios du dry-run. |
| `client.py` | `build_request` adapte les bornes aux conventions Alpaca. `HistoricalClient.fetch` utilise la pagination SDK et `get` contrôle chaque réponse. |
| `retry.py` | `PacedSession.request` impose les délais et le budget de relances. `retry_after` accepte une durée ou une date HTTP. |
| `storage.py` | `writer_lock` protège les écritures, `atomic_output` publie le résultat, `write_events` construit les enveloppes et `intact` vérifie l’empreinte. |
| `checkpoint.py` | `resolve_plan` fige les dates. `Checkpoints.read`, `save`, `recover` et `status` suivent l’exécution. |
| `collector.py` | `collect_batch` gère la transition d’état d’une unité. `collect` consolide le rapport de la campagne. |
| `instruments.py` | `snapshot` sélectionne les actifs demandés dans la liste Alpaca et les valide avec `Instrument`. |
| `cli.py` | `parser`, `run` et `main` interprètent la commande, lancent le traitement et retournent un code exploitable. |
| `tests/test_historical_collector.py` | Les doubles de test remplacent le réseau et provoquent des erreurs, des interruptions et des corruptions locales contrôlées. |
| `docs/HISTORICAL_INGESTION.md` | Référence technique, configuration, commandes PowerShell, scénarios de volume et reprise. |

## Reproduction et résultats

Depuis la racine Git, ces commandes vérifient le collecteur hors ligne et affichent l’état du dernier plan et la projection des deux ans.

```powershell
$python = '.\.venv\Scripts\python.exe'
$testRoot = Join-Path '.pytest_cache' ([Guid]::NewGuid().ToString('N'))
& $python -m pytest -q --basetemp $testRoot tests/test_historical_collector.py
& $python -m ingestion.historical.cli status
& $python -m ingestion.historical.cli collect --universe config/symbols.yaml --years 2 --dry-run
```

- **Tests automatisés** — 49 nouveaux tests et 74 contrôles de référence réussis. Les cas simulés incluent le changement de page, les échecs transitoires, le verrou concurrent, le fichier absent ou corrompu et l’interruption après renommage. Le contrôle Spark et Delta de phase 2 utilise une table synthétique temporaire.
- **Essai IEX réel** — 2 015 observations AAPL, 1 994 MSFT et 2 015 NVDA, soit 6 024 événements. Leur relecture a confirmé les enveloppes et la compatibilité des champs avec `MarketBar`. La relance a produit zéro appel HTTP et zéro observation supplémentaire.
- **Référentiel réel** — 50 actions actives récupérées le 19 décembre 2026. Les 50 secteurs sont inconnus.
- **Projection** — 1 050 lots sur deux ans. Le [guide technique](../HISTORICAL_INGESTION.md) explique les hypothèses de durée et d’espace disque. La campagne complète attend son autorisation.

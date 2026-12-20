# Gold et prévision de volatilité à J+1

## État de validation pour la remise

Les 130 tests unitaires ont été relancés avec succès avant publication de la branche. La suite d'intégration locale déjà exécutée compte six réussites et un test Kafka ignoré faute de broker configuré. Les scénarios analytiques utilisent des données synthétiques avec Spark et Delta réels.

La validation métier reste ouverte. Elle nécessite un Silver réel complet avec son journal Delta et tous ses fichiers Parquet, puis l'exécution du batch et de l'évaluation sur l'historique réel. Le raccordement au flux direct et au serveur MLflow commun exige les services de Hiba et Zakaria. Le secteur reste conditionné à un référentiel validé par l'équipe.

## Démonstration PowerShell, même marché fermé

Depuis la racine, utiliser Python 3.11, Java 21 dans le PATH et les outils Hadoop Windows déjà configurés pour Spark. Le premier lancement nécessite PyPI et Maven. Sur ce PC, le script choisit le Java du PATH et le Spark du venv car les valeurs globales de JAVA_HOME et SPARK_HOME pointaient vers d'autres versions.

```powershell
if (!(Test-Path .venv\Scripts\python.exe)) { uv venv --python 3.11 .venv }
uv pip install --python .venv\Scripts\python.exe -r requirements-analytics.txt
. .\scripts\analytics_env.ps1
& $env:PYSPARK_PYTHON -m pytest --ignore=tests/integration
.\scripts\demo_houssam.ps1
```

La démonstration exécute `tests/integration/test_analytics.py` dans un nouveau dossier ignoré `data/demo-…`. Elle injecte des candidats synthétiques validés dans le vrai `write_silver` de Hiba. Le scénario court rejoue une minute, ajoute une bougie live, remplace une mesure et crée un conflit. Il compare les résultats incrémentaux au batch et affiche les trois réponses SQL. Le second scénario utilise 300 minutes synthétiques pour AAA et BBB du 5 janvier au 17 mars 2026, soit 50 séances et 100 lignes Gold. Il sauvegarde le modèle, le recharge, relit MLflow SQLite et prédit deux fois le 18 mars. Aucun accès Alpaca, NiFi ou Kafka. Les deux lignes PowerShell affichées en fin de démonstration permettent de cibler ses tables pour les commandes suivantes.

Pour la suite d'intégration complète, exécuter `& $env:PYSPARK_PYTHON -m pytest -s tests/integration` dans un environnement de test isolé. L'intégration Kafka de Hiba exige son propre broker de test et un JSONL.

## Commandes pour Zakaria

`analytics/__main__.py` expose les tâches. `storage.py` résout les chemins depuis la racine ou un montage absolu. Dans une nouvelle console, utiliser un Silver déjà publié et une racine Gold dédiée. Adapter la période au lot reçu. Les bornes d'inspection sont UTC, fin exclue.

```powershell
. .\scripts\analytics_env.ps1
$env:MP_MARKET_BARS = 'data/lakehouse/silver/market_bars'
$env:MP_GOLD_ROOT = 'data/lakehouse/gold'
& $env:PYSPARK_PYTHON -X utf8 -m analytics inspect --start 2026-12-11 --end 2026-12-12
& $env:PYSPARK_PYTHON -X utf8 -m analytics inspect
& $env:PYSPARK_PYTHON -X utf8 -m analytics rebuild
& $env:PYSPARK_PYTHON -X utf8 -m analytics update
& $env:PYSPARK_PYTHON -X utf8 -m analytics cube --day 2026-12-11 --ticker AAPL
& $env:PYSPARK_PYTHON -X utf8 -m analytics train --source real
& $env:PYSPARK_PYTHON -X utf8 -m analytics predict
```

Pour les résultats de démonstration, conserver les chemins affichés par le script, choisir `2026-03-17`, `AAA` et `--source synthetic`. Sans variables, les chemins suivent `config/paths.py` et Gold est voisin du dossier Silver. Pour le Silver de `scripts/demo_hiba.ps1`, utiliser `data/hiba-demo/lakehouse/silver/market_bars`. Avec uniquement les JSONL et checkpoints correspondants, Hiba peut produire Silver sur un montage isolé via `python -m lakehouse.historical` puis `python -m quality.validate` après configuration de `MP_RAW_HISTORY`, `MP_HISTORICAL_CHECKPOINT_PATH` et `MP_LAKEHOUSE_ROOT`. Conserver les fichiers de campagne ensemble.

Sous Docker, monter Silver en lecture seule et Gold en lecture-écriture. Exécuter chaque `python -m analytics …` séparément et arrêter la chaîne sur code non nul. Sérialiser les écritures par racine. Configurer `MLFLOW_TRACKING_URI` dans l'environnement du processus pour le serveur commun. Sans URI, `train` utilise `<Gold>/mlflow.db`. Une URI configurée mais inaccessible entraîne un échec explicite. Les pipelines Spark restent sur le montage partagé dans `models/<run_id>`. Le pointeur `model.json` est publié après relecture du run.

## De Silver à Gold

Base inspectée `475d80a`. Historique REST et WebSocket/replay via NiFi et Kafka alimentent les deux Bronze. `quality/validate.py` appelle `lakehouse/silver.py` qui les réunit et remplace entièrement Silver Delta. La clé est `(symbol, timestamp UTC, feed)`. Le feed IEX est distinct du mode historical, live ou replay. Les mesures identiques ne comptent qu'une fois. Des versions divergentes, même updated_bar, restent dans Bronze et la clé disparaît de Silver. Aucune priorité implicite. Gold refuse les doublons restants.

`sessions.py` retient les minutes du calendrier XNYS en heure de New York, de 9 h 30 incluse à la clôture exclue (16 h ou clôture anticipée). `finished` signifie que l'heure de clôture est passée au dernier traitement, sans garantie de complétude. Les timestamps restent en UTC. `gold.py` calcule par action et séance la racine de la somme des carrés des logarithmes des rapports entre clôtures positives successives observées. Les trous sont franchis sans interpolation. Pas de rendement nocturne. Avec une seule observation, la volatilité reste nulle au sens SQL (`NULL`). Unité décimale non annualisée.

Exemple du replay à 9 h 30, 9 h 31 et 9 h 33. Les clôtures 100, 110 et 99 et les volumes 10, 20 et 30 donnent 3 minutes, 60 titres et une clôture de 99. La volatilité vaut `sqrt(ln(1,1)² + ln(0,9)²) ≈ 0,142073`. Remplacer 110 par 105 et 20 par 25 donne 65 titres et 0,076437. Une fois deux séances précédentes disponibles, cette volatilité entre dans les variables de J pour prévoir J+1.

`rebuild` écrase uniquement la table quotidienne Gold. `update` lit la version Silver utilisée dans les métadonnées du dernier commit Gold. À chaque nouveau snapshot, il compare les deux versions sur la clé et OHLCV. Cette lecture complète est le coût de l'absence de journal de changements Silver. Seules les séances touchées ou arrivées à clôture sont recalculées puis fusionnées, avec suppression des séances disparues. Si la version précédente a été purgée ou la table recréée, relancer `rebuild`. Planifier `update` après chaque publication Silver et après clôture, même sans nouvelle minute.

## Contrat proposé à l'équipe

| Objet sous Gold | Clé | Colonnes et types | Rythme |
| --- | --- | --- | --- |
| daily Delta | symbol string, session date | target_date date, closes_at timestamp UTC, volume et minutes long, open/high/low/close/volatility double, finished boolean | Après Silver et clôture |
| cube_daily, vue de session Spark | level_id long, symbol string, session et month_start date selon niveau | total_volume et volatility_count long, mean_daily_volatility double | À la demande sur daily |
| features Delta | symbol string, observation_date date | target_date date, volatility, lag1, lag2, mean3, return1, relative_volume, amplitude et label double, valeurs absentes possibles | Snapshot à chaque entraînement |
| predictions Delta | symbol string, observation_date et target_date date, model_id string | prediction double, computed_at timestamp UTC | Dernière clôture à chaque predict, remplacement idempotent par clé |

`cube.sql` s'exécute après enregistrement de daily comme vue Spark. `cube.py` enregistre le résultat et exécute `questions.sql`. Niveaux 1 et 2 pour action/jour et action/mois, 5 et 6 pour jour et mois tous titres, 3 pour action, 7 pour total. Ne jamais additionner plusieurs niveaux. Le volume est additif. La moyenne simple porte sur les volatilités action-séance connues, y compris provisoires. Elle ne mesure pas la volatilité de toute la période. Aucun secteur fiable fourni par le référentiel disponible. Les vues Spark temporaires doivent être recréées dans la session de publication.

## Modèle et limites

Exemple mesuré sur le second scénario synthétique. Le 17 mars, AAA clôture ses trois minutes à 149, 152 et 151. Gold retient 450 titres et une volatilité de 0,020999. La référence reporte cette valeur au 18 mars. Avec les deux séances précédentes, la forêt rechargée prévoit 0,029996. Le 18 est hors échantillon, donc cette prévision ne contribue à aucune métrique.

| Jeu synthétique | Actions | Séances J | Lignes | MAE forêt / référence | RMSE forêt / référence |
| --- | ---: | ---: | ---: | --- | --- |
| Entraînement | 2 | 27 | 54 | — | — |
| Validation | 2 | 9 | 18 | 0,012136 / 0,029359 | 0,016507 / 0,034002 |
| Test | 2 | 9 | 18 | 0,008082 / 0,025410 | 0,010993 / 0,028386 |

`features.py` utilise trois séances terminées consécutives par action. Variables de J, J−1 et J−2, moyenne des trois volatilités, log du rapport des clôtures J/J−1, volume de J divisé par la moyenne des deux précédents et amplitude (haut − bas) / ouverture. Le label est joint sur le symbole et la prochaine séance XNYS exacte. Les absences restent inconnues. Les fenêtres incomplètes et labels manquants sont exclus de l'apprentissage. Frontières communes 60/20/20 par date, paires traversantes retirées. Minimum technique de dix séances avec trois jeux non vides.

`model.py` ajuste un RandomForestRegressor MLlib de 32 arbres, profondeur 5, graine 42, sur le train uniquement. La référence reprend la volatilité de J sur les mêmes lignes. `predict` recalcule les variables depuis daily pour la dernière clôture disponible et exclut les titres sans fenêtre complète. Vérifier la fraîcheur de cette date avant affichage. Avec un historique corrigé, l'évaluation décrit l'état Silver publié et ne reconstitue pas les versions connues à chaque clôture passée. Les tests synthétiques ne permettent aucune conclusion sur les performances réelles.

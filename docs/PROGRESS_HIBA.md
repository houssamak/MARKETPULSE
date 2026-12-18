# Suivi du périmètre de Hiba Sabri

## Phase actuelle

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

La prochaine phase prévue porte sur les contrats de données et l’environnement Big Data. Elle demeure soumise à la validation de la phase 1 et à l’autorisation de l’utilisatrice.

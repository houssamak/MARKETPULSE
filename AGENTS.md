# MarketPulse

## Contexte et périmètre

MarketPulse est un projet académique de surveillance boursière et de prévision de la volatilité des actions américaines. La cible est de 50 actions sur deux ans à la minute, soit environ 9,8 millions de lignes théoriques, avec 10 actions au lancement du streaming. La source est Alpaca Market Data, flux IEX. Le projet exploite les données de marché en lecture seule et exclut les transactions et les recommandations automatiques.

Respecter l’ordre de [la feuille de route Hiba](docs/ROADMAP_HIBA.md) et attendre l’autorisation explicite de l’utilisatrice avant de commencer une nouvelle phase. Tenir à jour [le suivi Hiba](docs/PROGRESS_HIBA.md) et la documentation pédagogique associée. Une phase reste ouverte tant qu’un critère obligatoire demeure en attente.

## Architecture cible

- Branche historique de l’architecture Lambda → Alpaca REST → collecteur Python → Spark Batch → Delta Lake Bronze historique.
- Branche temps réel → Alpaca WebSocket ou replay → collecteur Python → Apache NiFi → Kafka → Spark Structured Streaming → Delta Lake Bronze streaming.
- Qualité → les deux couches Bronze → nettoyage et déduplication → Great Expectations → Delta Lake Silver. Les enregistrements invalides rejoignent une quarantaine avec leur motif de rejet.
- Exploitation → Silver → Gold → analyses Spark SQL, préparation des variables, Spark MLlib et Superset. Airflow orchestre les traitements. Prometheus et Grafana assurent le suivi opérationnel.

Soumettre les conventions communes et les contrats de données à la validation de l’équipe. La proposition de clé métier associe le symbole, le début de minute en UTC et le flux fournisseur `iex`. Le mode d’acquisition (historique, direct, replay) est une information de provenance distincte. Cette convention permet de rapprocher des observations issues de modes différents.

## Responsabilités

| Membre | Périmètre |
| --- | --- |
| Hiba Sabri | Alpaca, collecteurs Python, replay, NiFi, Kafka, Spark Batch et Structured Streaming, Delta Bronze et Silver, nettoyage, déduplication, Great Expectations, quarantaine, tests et documentation de son périmètre |
| Houssam Akodad | Gold et réconciliation Gold, Spark SQL, cube analytique, feature engineering, Spark MLlib, évaluation, instrumentation MLflow |
| Zakaria El Achab | Docker Compose, Airflow, service MLflow, PostgreSQL, Superset, Prometheus, Grafana, catalogue, gouvernance et sécurité globale |

Dans une intervention pour Hiba, développer uniquement son périmètre. Préserver les fichiers et changements des autres membres.

## Développement et tests

- Privilégier Python 3.11 et le `.venv` local lorsqu’il fonctionne. Garder les commandes compatibles avec Windows et PowerShell et charger la configuration depuis l’environnement pour faciliter une future exécution en conteneur.
- Nommer les fonctions et variables en anglais. Employer des annotations, des docstrings, des exceptions explicites et une documentation pédagogique en français.
- Séparer la configuration, les interactions avec les services et la validation des données. Garder les horodatages de marché en UTC.
- Exécuter les tests unitaires avec `python -m pytest`. Simuler les appels externes et utiliser des identifiants fictifs dans les tests unitaires.
- Consigner séparément les validations d’intégration réelles et les tests simulés. Pour le WebSocket, distinguer la connexion, l’authentification, la confirmation des souscriptions et la réception réelle d’une bougie.
- Documenter dans le suivi de phase et dans la Pull Request les tests encore en attente, la raison de l’attente et les conditions nécessaires pour les exécuter.
- Maintenir ensemble les modèles de `contracts/`, les schémas Spark, leurs tests et le [dictionnaire de données](docs/DATA_CONTRACTS.md). Soumettre les modifications des interfaces communes à l’équipe.
- Utiliser `requirements-bigdata.txt` pour les contrôles Spark et Delta. Exécuter les tests unitaires avec `python -m pytest --ignore=tests/integration` et l’intégration locale avec `python -m pytest -s tests/integration`. Réserver les écritures de test à des répertoires temporaires isolés.
- Pour la [collecte historique](docs/HISTORICAL_INGESTION.md), utiliser `--dry-run` pour dimensionner la campagne complète et attendre son autorisation explicite avant le téléchargement massif. Préserver ensemble les fichiers bruts et les checkpoints de chaque campagne.

## Git et GitHub

- Synchroniser les références avec `origin` et utiliser `origin/develop` comme base des nouvelles branches. Mettre à jour le `develop` local par avance rapide lorsque l’état du dépôt le permet.
- Créer ou réutiliser une branche `feature/…` par fonctionnalité. Inspecter le statut et l’historique avant la synchronisation. Préserver les modifications existantes et le travail des collègues. Intégrer les mises à jour de `develop` dans la branche de fonctionnalité sans réécrire son historique publié.
- Indexer les fichiers concernés avec `git add`, vérifier le contenu indexé et créer des commits avec des messages professionnels qui décrivent le changement.
- Exécuter les tests applicables et pousser automatiquement la branche de fonctionnalité sur GitHub après leur réussite. Documenter les validations différées et conserver le statut partiel de la phase tant qu’un critère obligatoire reste en attente.
- Créer une Pull Request vers `develop` et fusionner automatiquement les seules Pull Requests de Hiba dont les tests obligatoires sont validés, après vérification de la fusionnabilité et des contrôles GitHub. Toute autre fusion requiert une autorisation distincte.
- Les pushes directs vers `develop`, les force pushes et les opérations Git destructives sont interdits. Si une divergence ou un conflit menace le travail des collègues, préserver les deux versions et demander une décision avant de poursuivre.

## Sécurité

- Garder les clés locales dans `.env` ou dans l’environnement du processus. Exclure du suivi les secrets, les environnements virtuels, les caches, les données téléchargées et les checkpoints.
- Garder `.env.example` versionnable, avec les champs secrets vides. Avant de publier, vérifier les fichiers et commits concernés et exclure `.env` et les clés API. Si un secret est versionné, arrêter les opérations Git concernées et signaler le fichier ou l’emplacement sans recopier sa valeur.
- Limiter les diagnostics aux noms de variables, états et codes nécessaires. Écarter des logs les clés, en-têtes d’authentification et messages bruts susceptibles de les contenir.

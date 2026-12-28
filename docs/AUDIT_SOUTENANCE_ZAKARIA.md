# MarketPulse - Audit et préparation de soutenance

**Zakaria El Achab | Orchestration, visualisation et gouvernance**
Audit du 28 décembre 2026. Référence examinée : `f6f5392`, branche `feature/orchestration-viz-governance`. Ce rapport décrit le dépôt et les services locaux observés à cette date ; il ne certifie pas un environnement de production.

[Version PDF imprimable](../output/pdf/AUDIT_SOUTENANCE_ZAKARIA.pdf) | [Journal des validations](AUDIT_SOUTENANCE_ZAKARIA_VALIDATIONS.json)

## 1. Réponse à la question : toutes mes tâches sont-elles faites ?

**Non, pas intégralement. Le socle fonctionne et la chaîne historique aboutit à PostgreSQL, mais le monitoring métier, le catalogue et plusieurs éléments de gouvernance restent incomplets.**

Les vérifications en lecture seule ont confirmé huit conteneurs démarrés, dont sept services avec un healthcheck déclaré sain. Le conteneur Spark est démarré sans healthcheck. Airflow possède une exécution réussie jusqu'à la publication ; PostgreSQL contient 25 000 lignes quotidiennes pour 50 symboles et 50 prévisions. MLflow expose un entraînement terminé dont l'identifiant correspond au modèle publié. Ces observations dépassent l'état décrit dans la documentation d'infrastructure existante.

En revanche, Prometheus ne surveille que lui-même ; Grafana ne contient aucun dashboard enregistré. Le dépôt ne configure aucun Hive Metastore. Superset contient un dashboard enrichi créé dans son état persistant, mais ses scripts ne reproduisent que les tableaux minimaux. Aucun compte lecteur Superset n'a été observé.

**Message conseillé au jury :** « J'ai construit le socle de déploiement, l'orchestration périodique et la restitution. La chaîne historique dispose de preuves d'exécution jusqu'à PostgreSQL et Superset. Les limites restantes concernent surtout l'observabilité du pipeline, le catalogue partagé et la reproductibilité des tableaux de bord enrichis. »

Le plan PDF est utilisé comme référentiel d'exigences, pas comme une autorisation de lancer ses actions. Son calendrier de remise et ses consignes de développement n'ont pas été exécutés. Aucun téléchargement Alpaca, entraînement, déclenchement de DAG ou changement des services n'a été lancé pendant l'audit.

Ce document est une fiche personnelle d'audit et de préparation. Il ne remplace pas le rapport collectif, les diapositives ou la validation du professeur.

<!-- pagebreak -->

## 2. Matrice de couverture de ton périmètre

Le découpage ci-dessous reprend les responsabilités du plan, pages 6 à 8. « Présent et vérifié » qualifie une capacité observée, sans signifier que toute l'intégration est terminée. Les tâches de Hiba et Houssam sont des dépendances ; elles ne sont pas comptabilisées comme tes réalisations.

| Tâche | État de couverture | Preuve principale | Écart restant |
| --- | --- | --- | --- |
| Docker Compose | Présent et vérifié sur les profils actifs | Configuration valide ; huit conteneurs actifs | Transport non actif ; reprise depuis zéro non rejouée |
| Airflow | Présent et vérifié sur l'historique | Dernier run réussi jusqu'à publication | Surveillance streaming limitée ; cadence et fraîcheur à revoir |
| Service MLflow | Présent et vérifié | Serveur sain ; run terminé et métriques lisibles | Artefacts du modèle stockés hors MLflow ; restauration non retestée |
| PostgreSQL et publication | Présents et vérifiés | 25 000 lignes et 50 prévisions | Idempotence et droits à revalider en intégration isolée |
| Superset | Partiel | Quatre datasets, trois dashboards enregistrés | Trois vues métier demandées non entièrement couvertes ; export enrichi absent |
| Prometheus | Partiel | Une cible active saine | Six familles de métriques du pipeline absentes de la collecte |
| Grafana | Partiel | Service et datasource disponibles | Aucun dashboard enregistré |
| Catalogue Hive | Absent du dépôt | Aucun service ni raccordement Hive identifié | Enregistrement des tables et catalogue persistant |
| Gouvernance et documentation | Partiel | Contrats, provenance et séparation réel/démo | Propriétaires, cadences, traçabilité complète et règles formalisées |
| Sécurité et accès | Partiel | Secrets externalisés, ports locaux, rôles SQL distincts | Compte lecteur Superset absent ; contrôles complémentaires à documenter |

Il serait trompeur de transformer ce tableau en pourcentage global : les tâches n'ont pas le même poids et une configuration présente ne prouve pas toute la chaîne. La conclusion utile est **socle opérationnel, conformité au plan encore partielle**.

Référentiel : PDF, pages 6-7 pour Airflow et dashboards, pages 7-8 pour gouvernance et répartition ; [AGENTS.md](../AGENTS.md) pour les responsabilités actuelles. Les livrables collectifs du PDF, pages 8-10, restent à préparer avec l'équipe.

<!-- pagebreak -->

## 3. Docker Compose : assembler et isoler la plateforme

**À quoi sert ta tâche ?** Décrire les services, réseaux, dépendances, volumes et ressources pour que l'équipe démarre une plateforme cohérente. Docker Compose installe le socle ; les transformations restent dans les modules de Hiba et Houssam.

**Fichiers associés :** [compose.yaml](../compose.yaml), [.env.example](../.env.example), [.gitignore](../.gitignore), [docker/airflow/Dockerfile](../docker/airflow/Dockerfile), [docker/spark/Dockerfile](../docker/spark/Dockerfile), [docker/superset/Dockerfile](../docker/superset/Dockerfile), [docs/INFRASTRUCTURE_ZAKARIA.md](../docs/INFRASTRUCTURE_ZAKARIA.md) et [README.md](../README.md).

La configuration propose cinq profils : `transport`, `analytics`, `orchestration`, `visualization` et `observability`. Les dépendances conditionnent certains démarrages à un healthcheck ou à une initialisation réussie. Des volumes nommés conservent les états PostgreSQL, Airflow, MLflow, Superset et monitoring. Les données du lakehouse sont montées depuis un répertoire local configurable.

Le service analytique Spark lit la racine des données en lecture seule et dispose de montages supplémentaires modifiables pour Gold et le warehouse. Le scheduler Airflow monte toute la racine de données en écriture pour les traitements Bronze/Silver/Gold : ne pas présenter l'isolation de Spark comme une restriction commune à tous les conteneurs.

**Vérifié :** `docker compose config --quiet` réussit. PostgreSQL, Airflow webserver, Airflow scheduler, MLflow, Superset, Prometheus et Grafana sont sains. Spark est actif. Kafka et NiFi sont configurés mais ne tournent pas lors de l'audit ; aucun consommateur Structured Streaming permanent n'est déclaré comme service distinct dans le Compose principal.

**Limites :** les plafonds mémoire des services durables configurés totalisent 20,25 Gio si tous sont actifs, hors conteneurs temporaires d'initialisation. La documentation qui annonce environ 11 Gio est périmée. Un plafond n'est pas une consommation mesurée. L'interface Spark sur le port 14040 n'est pas une preuve de calcul : [config/spark.py](../config/spark.py) désactive l'UI.

**À montrer :** ouvrir les profils, les volumes et les ports de [compose.yaml](../compose.yaml), puis afficher `docker ps`. Un conteneur sain prouve son contrôle de santé, pas la validité métier de ses sorties.

**Phrase orale :** « J'utilise des profils pour maîtriser les ressources et des volumes persistants pour séparer le cycle de vie des conteneurs de celui des données. »

<!-- pagebreak -->

## 4. Airflow : coordonner les traitements périodiques

**Rôle :** organiser les dépendances du pipeline sans remplacer les calculs Spark. Le DAG utilise `LocalExecutor`, un seul run actif et une planification à 07:00 UTC du lundi au vendredi, sans rattrapage automatique (`catchup=False`). Les nouveaux DAG sont initialement pausés dans la configuration, mais le DAG observé est actuellement actif.

**Fichiers :** [dags/marketpulse_pipeline.py](../dags/marketpulse_pipeline.py), [dags/spark_jobs.py](../dags/spark_jobs.py), [docker/airflow/Dockerfile](../docker/airflow/Dockerfile), [docker/airflow/init.sh](../docker/airflow/init.sh), [compose.yaml](../compose.yaml).

| Étape du plan | Implémentation identifiée |
| --- | --- |
| Disponibilité des sources | `check_streaming_availability` : connexion TCP Kafka |
| Historique/incrémental | `ingest_completed_history` : ingestion de fichiers déjà collectés |
| Qualité et Silver | `validate_and_publish_silver`, puis `inspect_silver` |
| Réconciliation et Gold | `refresh_gold`, délégation aux modules analytiques |
| Features | Dans `analytics.model.train`, pas de tâche Airflow séparée |
| Entraînement et évaluation | `choose_retraining_cadence`, puis `train_real` |
| Prédictions | `predict` avec contrôle de présence du modèle |
| Publication | `publish_gold_to_postgres` |

**Preuve réelle :** le run `manual__2026-12-28T18:38:31+00:00` est en succès. Ingestion, qualité, inspection, Gold, entraînement, prédiction et publication sont en succès ; seule la branche alternative `skip_retraining` est ignorée. Zéro erreur d'import du DAG. Deux exécutions antérieures consultées sont en échec : l'audit n'en a pas établi les causes.

**Réserves :** le contrôle Kafka est indépendant de la chaîne et transforme une indisponibilité en avertissement. Il ne prouve ni l'arrivée d'événements ni l'état du consommateur. Les tâches ont zéro retry. Les étapes absentes peuvent être ignorées et les règles de déclenchement autorisent certaines poursuites : toujours lire les états des tâches, pas seulement la couleur du run.

La branche hebdomadaire teste `logical_date.weekday()`. Pour un run planifié, cette date décrit l'intervalle de données et peut différer du jour réel d'exécution : la promesse « chaque lundi » doit être testée sur le calendrier Airflow. La présence de Gold n'impose pas sa fraîcheur ; une republication peut concerner un historique ancien.

**Phrase orale :** « Airflow appelle les modules métier et contrôle leurs codes de sortie. Il orchestre les traitements périodiques ; les flux continus nécessitent une supervision distincte. »

<!-- pagebreak -->

## 5. MLflow : fournir le service de traçabilité des expériences

**Ta responsabilité :** rendre disponible un serveur de tracking et son stockage persistant. Houssam reste responsable de l'instrumentation du modèle, des features et de son évaluation.

**Fichiers :** service `mlflow` dans [compose.yaml](../compose.yaml), [requirements-analytics.txt](../requirements-analytics.txt) et [docs/INFRASTRUCTURE_ZAKARIA.md](../docs/INFRASTRUCTURE_ZAKARIA.md). Interface de suivi : [analytics/model.py](../analytics/model.py), à expliquer comme une intégration avec le travail de Houssam.

Le service écoute sur `http://localhost:15000` depuis Windows et `http://mlflow:5000` entre conteneurs. Il utilise SQLite pour les métadonnées et le volume `mlflow_data` pour la persistance ; il n'utilise pas PostgreSQL comme backend MLflow dans cette configuration.

**Observé :** l'expérience `MarketPulse-Volatility` contient un run terminé `38baf77ff12c40eabbb12602cd6f662f`. Le paramètre `provenance` vaut `real`. Ce même identifiant figure dans `Gold/model.json` et les 50 prévisions PostgreSQL. Cela fournit une correspondance entre expérience, modèle publié et restitution. La provenance est déclarée par le pipeline ; l'audit n'a pas revérifié les millions de lignes auprès d'Alpaca.

| Élément | Valeur observée |
| --- | --- |
| Lignes entraînement / validation / test | 14 700 / 4 950 / 4 950 |
| MAE test Random Forest | 0,0027204 |
| MAE test référence | 0,0029556 |
| RMSE test Random Forest | 0,0041164 |
| RMSE test référence | 0,0044360 |

Ces résultats décrivent le run consulté. Ils ne garantissent pas la performance future et leur défense statistique appartient à Houssam. Une volatilité n'est pas une recommandation d'achat ou de vente.

**Écart au plan :** l'API des artefacts renvoie zéro fichier pour ce run. Le modèle existe dans `Gold/models/<model_id>`, tandis que paramètres et métriques sont bien dans MLflow. Ne pas affirmer que le modèle est téléchargeable depuis MLflow. Un lien documenté ou une journalisation des artefacts reste à coordonner avec Houssam. Le redémarrage avec relecture décrit dans la documentation n'a pas été reproduit pendant cet audit.

**Phrase orale :** « Je fournis le service persistant. Houssam y enregistre les expériences ; leur identifiant relie les prévisions au modèle utilisé. »

<!-- pagebreak -->

## 6. PostgreSQL : publier les résultats pour la restitution

**Rôle :** servir des tables lisibles par Superset. Delta reste le stockage de référence ; PostgreSQL contient des instantanés de restitution et les métadonnées de certains services.

**Fichiers :** [docker/postgres/init/01-databases.sql](../docker/postgres/init/01-databases.sql), [docker/postgres/init/02-marketpulse.sql](../docker/postgres/init/02-marketpulse.sql), [dags/postgres_publisher.py](../dags/postgres_publisher.py), [dags/spark_jobs.py](../dags/spark_jobs.py), [tests/test_postgres_publisher.py](../tests/test_postgres_publisher.py), [tests/integration/test_postgres_publisher.py](../tests/integration/test_postgres_publisher.py).

L'initialisation sépare les bases `airflow`, `superset` et `marketpulse`, ainsi que leurs comptes. Le compte applicatif publie dans le schéma `marketpulse`. Le rôle SQL Superset obtient la lecture des tables métier. Les scripts de l'image PostgreSQL sont exécutés sur un volume initialement vide ; leur modification ne migre pas automatiquement une base existante.

| Table métier | Clé | Contenu observé |
| --- | --- | --- |
| `marketpulse.daily_summary` | `(symbol, session)` | 25 000 lignes, 50 symboles |
| `marketpulse.volatility_predictions` | `(symbol, observation_date, target_date)` | 50 prévisions, un modèle |

Les séances quotidiennes vont du 19 décembre 2024 au 18 décembre 2026. Les sources déclarées sont `alpaca`, flux `iex`, acquisition `historical`, origine `real`. Les prévisions observées utilisent le 18 décembre 2026 comme observation et le 21 décembre comme cible. Le 28 décembre, elles ne constituent donc pas une prévision actualisée pour la séance suivante : distinguer date de publication et date des données.

`validate_real_source` refuse des racines non canoniques et une provenance synthétique. `_daily_rows` contrôle les métadonnées fournisseur/flux ; `_prediction_rows` vérifie l'identifiant et la provenance du modèle. `_sync_snapshot` prépare une table temporaire, applique l'upsert et retire les clés absentes du nouvel instantané. Les deux tables sont synchronisées dans une transaction. Répéter une publication ne doit pas doubler les volumes ; `published_at` peut toutefois changer.

**Limite importante :** les chemins et marqueurs de provenance ne certifient pas à eux seuls l'authenticité des données. Les requêtes d'audit ont été faites en transaction de lecture seule. Le rôle applicatif s'est vu refuser la lecture de `marketpulse_demo`, ce qui confirme une séparation sur ce point précis, pas l'ensemble des privilèges SQL.

**Phrase orale :** « Je publie un instantané cohérent et idempotent ; je conserve dans Delta la donnée de référence et dans PostgreSQL les résultats destinés aux dashboards. »

<!-- pagebreak -->

## 7. Superset : rendre les résultats compréhensibles

**Rôle :** proposer une restitution métier des cours, du risque et des prévisions. Les objets doivent être reproductibles et les données réelles distinguées des démonstrations.

**Fichiers :** [docker/superset/Dockerfile](../docker/superset/Dockerfile), `requirements.txt`, `superset_config.py`, `init.sh`, `provision_marketpulse.py`, `provision_marketpulse_demo.py` et le profil `visualization` de [compose.yaml](../compose.yaml).

L'initialisation met à niveau la base des métadonnées, initialise les rôles, crée un administrateur et provisionne les objets minimaux. La connexion à PostgreSQL interdit les DML dans Superset ; les droits SQL métier sont également limités à la lecture.

**État observé :** quatre datasets, correspondant aux deux tables de `marketpulse` et aux deux tables de `marketpulse_demo`. Trois dashboards sont enregistrés : un dashboard synthétique de deux graphiques, le dashboard minimal réel de deux graphiques et un dashboard enrichi de huit graphiques. Ce dernier contient notamment quatre KPI, un classement des volatilités prévues et une courbe de volatilité réalisée.

**Écart de reproductibilité :** les scripts suivis ne construisent que les tableaux minimaux réels et synthétiques. Le dashboard enrichi persiste dans la base Superset, mais aucun export ni script le reproduisant n'a été identifié. Il faut le présenter comme une réalisation locale à sauvegarder, pas comme un objet recréé par un clone neuf du dépôt.

| Vue prévue par le plan | Couverture constatée |
| --- | --- |
| Marché : cours, variations, volumes, filtres | Table minimale présente ; variations et filtres métier complets non validés |
| Risque : volatilité observée, classement, seuils | Courbe et indicateurs locaux ; signaux de seuil non établis |
| Prévisions : prévu, observé, erreur | Prévisions présentes ; comparaison avec cible réalisée et erreur non établie |
| Source, direct/rejeu, dernière mise à jour | Colonnes disponibles dans les tables ; affichage global non vérifié visuellement |

L'audit a inspecté les métadonnées, sans valider le rendu des graphiques dans un navigateur. Il a trouvé un compte Admin et aucun compte Gamma, Alpha ou Public. Un rôle SQL lecteur et un compte lecteur de l'interface Superset sont deux contrôles différents.

**Phrase orale :** « Superset lit les tables publiées ; je dois encore versionner le dashboard enrichi et terminer la comparaison prévu/observé ainsi que le parcours lecteur. »

<!-- pagebreak -->

## 8. Prometheus et Grafana : mesurer la santé du pipeline

**Prometheus collecte et conserve les métriques ; Grafana les interroge et les affiche.** Installer les deux services n'instrumente pas automatiquement Kafka, Spark, la qualité ou Airflow.

**Fichiers :** [monitoring/prometheus/prometheus.yml](../monitoring/prometheus/prometheus.yml), [monitoring/grafana/provisioning/datasources/prometheus.yml](../monitoring/grafana/provisioning/datasources/prometheus.yml), services et volumes correspondants dans [compose.yaml](../compose.yaml).

**Preuves :** Prometheus expose exactement une cible active, `prometheus`, avec l'état `up`. Grafana est sain, sa base répond et la datasource `Prometheus` vise `http://prometheus:9090`. La recherche authentifiée de dashboards retourne une liste vide. Il n'y a donc aucun dashboard Grafana enregistré lors de l'audit.

| Métrique explicitement demandée | Couverture | Travail nécessaire |
| --- | --- | --- |
| Événements reçus par seconde | Non collectée | Compteur d'événements au point d'entrée, puis débit |
| Retard de consommation Kafka | Non collecté | Exposition du lag par groupe et partition |
| Durée des micro-batchs Spark | Non collectée | Exposition des informations de progression streaming |
| Fraîcheur des données | Non collectée | Dernier horodatage métier traité et délai courant |
| Nombre de rejets qualité | Non collecté | Compteurs par étape ou motif de rejet |
| Succès et échecs des traitements | Non collectés | Métriques Airflow et/ou applicatives |

Ce sont des écarts au plan, pas seulement des améliorations facultatives. Les métriques doivent être fournies avec Hiba et Houssam aux points de traitement qu'ils maintiennent ; ton rôle consiste à intégrer leur collecte et leur restitution technique.

Le `healthcheck` d'un conteneur indique que son endpoint répond. Il ne détecte pas nécessairement une donnée vieille de plusieurs jours ni un consommateur arrêté. Les prévisions actuellement datées constituent un bon exemple à utiliser pour expliquer l'intérêt d'un indicateur de fraîcheur.

**Critère de fin proposé :** six familles de métriques visibles dans Prometheus, dashboard Grafana versionné, et démonstration d'un cas nominal puis d'un incident. Des alertes et seuils documentés seraient utiles ; le plan exige explicitement les mesures et les vues, sans imposer une technologie d'alerte particulière.

**Phrase orale :** « Le socle de monitoring est prêt, mais l'observabilité applicative reste à terminer : aujourd'hui je ne prétends pas mesurer le retard Kafka ou les rejets qualité. »

<!-- pagebreak -->

## 9. Catalogue et gouvernance : rendre les données retrouvables

**Exigence du plan, page 7 :** enregistrer les tables Delta dans un Hive Metastore connecté à Spark. Le catalogue décrit les tables et leurs emplacements ; Delta assure leur stockage transactionnel. Les deux rôles sont complémentaires.

**Constat catalogue : absent du dépôt examiné.** Aucun service Hive Metastore, URI de metastore, appel `enableHiveSupport` ou mécanisme d'enregistrement partagé des tables n'a été identifié. `spark.sql.catalog.spark_catalog = org.apache.spark.sql.delta.catalog.DeltaCatalog` active la prise en charge Delta ; cela ne prouve pas un catalogue Hive persistant partagé. Le réglage `spark.sql.warehouse.dir` ne suffit pas non plus.

**Fichiers à connaître :** [config/spark.py](../config/spark.py), [compose.yaml](../compose.yaml), [contracts/spark_schemas.py](../contracts/spark_schemas.py), [docs/DATA_CONTRACTS.md](../docs/DATA_CONTRACTS.md), [config/paths.py](../config/paths.py), [analytics/storage.py](../analytics/storage.py). Aucun fichier dédié de catalogue Hive n'existe actuellement dans le périmètre examiné.

**Gouvernance présente :** le dictionnaire décrit types, clés, contraintes, flux et règles de versionnement. Les contrats Python/Spark portent ces conventions. Les enregistrements conservent des métadonnées de provenance ; Bronze, Silver, Gold, quarantaine et restitution sont séparés. La distinction réel/synthétique est prise en compte dans la publication et les datasets.

**Gouvernance incomplète :** il manque un inventaire consolidé de toutes les tables, y compris Gold et PostgreSQL, avec propriétaire, fréquence, emplacement, usage et politique d'accès. Les conventions sont encore présentées comme proposées à la validation collective dans le dictionnaire. Un code cohérent n'est pas la preuve d'une validation de l'équipe.

La traçabilité générale est expliquée, mais un dossier de preuve de bout en bout devrait relier campagne/checkpoint, versions Delta, run Airflow, expérience MLflow et publication. L'identifiant du modèle relie déjà MLflow et les prévisions ; il ne relie pas à lui seul toutes les versions sources.

**Critère de fin proposé :** une nouvelle session Spark retrouve les tables par leur nom via le catalogue partagé ; une fiche par table précise les responsabilités et la cadence ; les conventions communes sont validées avec Hiba et Houssam. La politique de sauvegarde et de restauration est un complément opérationnel utile, distinct de l'exigence explicite de catalogue.

**Phrase orale :** « Les contrats définissent le sens des données ; le catalogue doit permettre de découvrir et retrouver les tables. Le premier existe, le second reste à intégrer. »

<!-- pagebreak -->

## 10. Sécurité, RGPD et conditions d'utilisation

**Ta tâche :** proposer une configuration locale qui protège les secrets et limite les accès, puis documenter ses limites. Les constats ci-dessous portent sur le dépôt et la configuration ; ils ne constituent pas une certification de sécurité.

**Fichiers :** [.gitignore](../.gitignore), [.env.example](../.env.example), [compose.yaml](../compose.yaml), [docker/postgres/init/01-databases.sql](../docker/postgres/init/01-databases.sql), `02-marketpulse.sql`, [docker/superset/superset_config.py](../docker/superset/superset_config.py), [docker/superset/provision_marketpulse.py](../docker/superset/provision_marketpulse.py) et [AGENTS.md](../AGENTS.md).

| Contrôle | Constat |
| --- | --- |
| Secrets hors Git | `.env` est ignoré et n'est pas suivi ; champs secrets de l'exemple vides |
| Recherche ciblée de secrets | Aucune affectation suspecte trouvée par le contrôle ciblé ; historique Git non audité exhaustivement |
| Exposition réseau | Ports publiés sur `127.0.0.1` dans Compose |
| Comptes SQL | Comptes distincts pour application, Airflow et Superset |
| Restitution en lecture | GRANT SELECT prévu ; DML désactivés dans Superset |
| Protection de session Superset | CSRF activé, cookie HttpOnly et SameSite Lax |
| Rôles de l'interface | Un administrateur observé ; aucun lecteur de démonstration |

**À compléter selon le plan :** définir un compte lecteur Superset avec ses jeux de données autorisés et vérifier qu'il ne peut pas modifier les dashboards. Documenter le périmètre des données personnelles limité aux comptes et aux logs, les personnes responsables, ainsi que les règles de conservation et d'accès appropriées au projet. Le jeu de données boursières n'inclut pas de portefeuilles clients, mais les comptes utilisateurs peuvent contenir des informations personnelles.

Le plan demande une vérification des droits de conservation et de redistribution Alpaca. Aucune conclusion dédiée et documentée n'a été identifiée. Ce rapport ne formule aucun avis juridique et n'a pas vérifié les conditions en ligne ; ce point reste à traiter à partir des conditions applicables au compte utilisé. Ne pas considérer l'accès API comme une permission de redistribution.

**Limites techniques :** Kafka est configuré en PLAINTEXT sur le réseau Compose ; les interfaces locales hors NiFi utilisent HTTP ; MLflow n'a pas d'authentification utilisateur configurée dans Compose. Ce sont des choix de démonstration locale, à réexaminer avant une exposition distante. Les volumes persistants ne constituent pas une sauvegarde testée.

**Phrase orale :** « Les clés restent locales et les accès SQL sont séparés. La démonstration reste limitée à la machine ; le compte lecteur et les règles documentées sont encore à compléter. »

<!-- pagebreak -->

## 11. Validation : ce qui est prouvé et ce qui reste à tester

L'audit combine lecture des fichiers, requêtes d'administration en lecture seule et exécution de la suite unitaire existante. Les données locales et les services n'ont pas été modifiés.

| Vérification | Résultat ou portée |
| --- | --- |
| Validation Compose | Succès, sans affichage de configuration résolue contenant des secrets |
| État des services | Huit conteneurs actifs ; sept avec healthcheck sain |
| Historique Airflow | Dernier run manuel réussi ; zéro erreur d'import |
| PostgreSQL | Comptages, dates et provenance déclarée contrôlés en lecture seule |
| MLflow | Run terminé, paramètres et métriques consultés ; aucun artefact listé |
| Superset | Inventaire des dashboards/datasets/rôles ; rendu navigateur non testé |
| Prometheus | Une cible active, Prometheus lui-même |
| Grafana | API saine ; une datasource ; zéro dashboard |
| Secrets | `.env` non suivi ; examen ciblé des affectations dans les fichiers suivis |
| Suite unitaire | 134 tests réussis en 76,42 secondes, zéro échec |

**Environnement des tests :** l'interpréteur Python par défaut est inutilisable dans cette session et le `.venv` local référence une installation Python 3.13. Les tests ont donc été exécutés dans l'image Airflow du projet, avec son environnement Python, sans réseau, dépôt monté en lecture seule, cache pytest désactivé et sorties temporaires isolées. Commande pytest : `python -m pytest --ignore=tests/integration -p no:cacheprovider --basetemp=/tmp/marketpulse-audit-tests -q`. Résultat : **134 passed in 76.42s**. Ils ne font pas d'appels Alpaca réels. Aucun test nouveau n'a été ajouté.

**Tests d'intégration différés :** [tests/integration/test_postgres_publisher.py](../tests/integration/test_postgres_publisher.py) contient un contrôle d'idempotence et un contrôle de lecture seule Superset. Ils n'ont pas été relancés sur les tables actives. Le test d'instantané effectue notamment des suppressions transactionnelles avant rollback : il doit être exécuté sur une base de test isolée pour éviter les verrous et toute interaction avec un pipeline actif.

Le redémarrage avec contrôle de persistance MLflow, le démarrage depuis des volumes vides et la démonstration streaming de bout en bout n'ont pas été reproduits. Ils exigent respectivement un créneau de test, un environnement isolé et les services de transport/collecte avec des données de test autorisées. Le rapport ne valide pas la réception d'une bougie WebSocket réelle.

La documentation d'infrastructure annonçait encore l'absence de Silver/Gold et un run principalement ignoré ; les données et l'historique observés contredisent cet état ancien. Les observations datées de l'audit prévalent pour cette machine, sans modifier le suivi des phases de Hiba.

<!-- pagebreak -->

## 12. Écarts prioritaires et critères de clôture

Ces actions sont des suites proposées à l'audit. Elles n'ont pas été exécutées et ne constituent pas le démarrage d'une nouvelle phase.

| Priorité | Action | Critère de clôture | Coordination |
| --- | --- | --- | --- |
| P1 | Instrumenter Prometheus et construire Grafana | Six familles de métriques du plan visibles et dashboard versionné | Zakaria, interfaces avec Hiba/Houssam |
| P1 | Ajouter le catalogue Hive | Tables Delta enregistrées, retrouvées après nouvelle session | Zakaria, chemins validés avec l'équipe |
| P1 | Sauvegarder le dashboard enrichi | Export ou script permettant sa reconstruction sur une base neuve | Zakaria |
| P1 | Terminer les vues métier Superset | Marché, Risque, Prévisions avec filtres, fraîcheur et comparaison prévu/observé | Zakaria et Houssam pour les mesures |
| P1 | Démontrer un accès lecteur | Lecture autorisée, modification refusée | Zakaria |
| P1 | Répéter la chaîne incluant le streaming | Événement, Bronze, rejet, Silver, Gold, modèle, Superset et Grafana | Équipe, chacun sur son périmètre |
| P2 | Contrôler la fraîcheur dans le DAG | Données obsolètes signalées ; date de marché distincte de publication | Zakaria, critères avec l'équipe |
| P2 | Tester la cadence hebdomadaire | Calendrier planifié vérifié avec `logical_date` et l'intervalle Airflow | Zakaria |
| P2 | Formaliser la gouvernance | Catalogue documentaire complet et conventions approuvées | Équipe |
| P2 | Actualiser l'infrastructure documentée | Volumes publiés, RAM, validations et limites conformes à la réalité | Zakaria |
| P2 | Relier les artefacts à MLflow | Modèle téléchargeable ou référence durable documentée | Houssam, service fourni par Zakaria |
| P2 | Documenter droits fournisseur et données personnelles | Décisions et références applicables au projet consignées | Zakaria et équipe |

P1 signifie « exigence du plan encore incomplète ou fragilité directe de la démonstration ». P2 désigne une vérification ou une consolidation à traiter explicitement. Cette liste n'impose pas une nouvelle architecture et n'attribue pas à Zakaria le développement du collecteur, de la qualité ou du modèle.

Le dépôt fournit de véritables preuves de travail. Le risque principal de soutenance serait d'affirmer que le monitoring, le catalogue ou les dashboards sont terminés uniquement parce que leurs services démarrent. Présenter honnêtement les écarts rend la contribution plus facile à défendre.

<!-- pagebreak -->

## 13. Parcours conseillé pour ta démonstration

Prévoir environ huit minutes pour ta partie. Préparer les onglets et le code avant la soutenance. Les commandes ci-dessous sont des lectures ; elles ne relancent pas les traitements et n'affichent pas de secrets.

1. **Architecture et rôle, 45 secondes.** Situer Docker, Airflow, MLflow, PostgreSQL, Superset et monitoring. Expliquer que les modules métier sont maintenus par Hiba/Houssam.
2. **Déploiement, une minute.** Montrer [compose.yaml](../compose.yaml), ses profils, dépendances et volumes, puis `docker ps --format '{{.Names}} | {{.Status}}'`. Préciser que Kafka/NiFi ne sont pas actifs dans l'état audité.
3. **Orchestration, deux minutes.** Ouvrir `http://localhost:18080` et le DAG `marketpulse_daily_pipeline`. Sélectionner le run manuel réussi du 28 décembre. Montrer la branche d'entraînement et la publication, puis expliquer les skips et les échecs historiques.
4. **Traçabilité ML, une minute.** Ouvrir `http://localhost:15000`, l'expérience `MarketPulse-Volatility`, le run correspondant au modèle publié et ses paramètres. Dire que les artefacts du modèle restent dans Gold.
5. **Restitution, deux minutes.** Ouvrir `http://localhost:18088`, choisir le dashboard réel enrichi, montrer symboles, volatilité et prévisions. Lire la date cible et la provenance. Éviter de présenter une date ancienne comme une prévision du jour. Ouvrir séparément la démo synthétique si nécessaire.
6. **Monitoring et limites, une minute.** Sur `http://localhost:19090/targets`, constater la cible Prometheus. Sur `http://localhost:13000`, expliquer la datasource et l'absence actuelle de dashboards, puis annoncer les travaux restants sans prétendre les avoir démontrés.

Pour une capture de soutenance, ne pas ouvrir `.env`, la configuration Compose résolue, une URI de base contenant un mot de passe ni des logs non examinés. Montrer [.env.example](../.env.example) pour expliquer les noms de paramètres.

**Pièces de preuve à préparer :** capture du graphe Airflow avec états des tâches ; comptages PostgreSQL ; run MLflow et métriques ; dashboard réel avec date ; sortie des cibles Prometheus ; export versionné du dashboard enrichi après sa préparation. Les captures ne remplacent pas une répétition de la démonstration.

**Solution de repli :** conserver des captures datées et expliciter qu'elles montrent une exécution antérieure. Un replay doit être nommé replay. Ce rapport n'a pas répété une démonstration complète depuis un démarrage propre.

<!-- pagebreak -->

## 14. Questions probables du jury et réponses

**Pourquoi Docker Compose ?** Pour décrire les dépendances et fournir un socle local commun. Les profils limitent les services lancés simultanément et les volumes persistent les états.

**Pourquoi PostgreSQL alors que les données sont dans Delta ?** Delta est le lakehouse de référence ; PostgreSQL fournit des tables de restitution adaptées à Superset et héberge les métadonnées de services distincts.

**Que fait exactement Airflow ?** Il appelle des traitements existants et organise leur ordre, leur planification et leurs états. Le consommateur temps réel doit tourner en continu ; le DAG ne le démarre pas ici.

**Un DAG vert signifie-t-il que tout a tourné ?** Il faut lire les tâches : certaines peuvent être ignorées. Dans le dernier run audité, les traitements historiques et la publication ont réussi ; la branche alternative de réentraînement est ignorée.

**Pourquoi le streaming n'est-il pas prouvé ?** Kafka/NiFi ne sont pas actifs lors de l'audit et le contrôle TCP du DAG n'observe ni événement ni micro-batch. La chaîne historique réussie ne valide pas cette branche.

**Comment évites-tu de doubler les lignes publiées ?** Les clés primaires, tables temporaires et upserts synchronisent l'instantané. Les suppressions sont réconciliées dans une transaction. La réconciliation Delta en amont relève des modules métier.

**Quelle différence entre Prometheus et Grafana ?** Prometheus collecte des métriques ; Grafana les affiche. Le socle est actif, mais la collecte des métriques du pipeline et les dashboards restent incomplets.

**Le catalogue Delta est-il le Hive Metastore demandé ?** Non. Le support Delta de Spark ne constitue pas à lui seul un catalogue persistant partagé. Le metastore reste à ajouter.

**Où sont les secrets ?** Dans l'environnement et le fichier local ignoré. Le dépôt fournit un exemple vide pour les secrets ; les diagnostics n'affichent que les états nécessaires.

**Le modèle est-il dans MLflow ?** Ses paramètres et métriques y sont enregistrés. Le modèle est sauvegardé dans Gold avec le même identifiant ; aucun artefact du run n'a été trouvé dans MLflow pendant l'audit.

**La prévision affichée est-elle actuelle ?** La date cible observée est le 21 décembre 2026. Au jour de l'audit, il faut la présenter comme une sortie historique et ajouter un suivi de fraîcheur.

**As-tu réalisé l'ensemble du code présenté ?** Ce rapport attribue les responsabilités par périmètre. Les fichiers et l'état courant ne prouvent pas seuls l'auteur de chaque ligne. Ma contribution porte sur l'infrastructure, l'orchestration, la publication et la restitution, avec les modules métier de mes collègues.

<!-- pagebreak -->

## 15. Fichiers à maîtriser avant la soutenance

Les chemins ci-dessous sont relatifs à la racine du dépôt. Ils existent dans la référence auditée. Les fonctions citées sont les points d'entrée les plus utiles à ouvrir devant le jury.

| Fichier | Ce qu'il faut pouvoir expliquer |
| --- | --- |
| [compose.yaml](../compose.yaml) | Profils, dépendances, ports locaux, ressources et volumes |
| [.env.example](../.env.example) / [.gitignore](../.gitignore) | Paramètres nécessaires et protection des secrets |
| [docker/airflow/Dockerfile](../docker/airflow/Dockerfile) / `init.sh` | Image, environnement Python, migration et administrateur |
| [dags/marketpulse_pipeline.py](../dags/marketpulse_pipeline.py) | DAG, `route_retraining`, exceptions et règles de déclenchement |
| [dags/spark_jobs.py](../dags/spark_jobs.py) | `refresh_gold`, `train_real`, `publish_postgres` et délégation métier |
| [dags/postgres_publisher.py](../dags/postgres_publisher.py) | `validate_real_source`, `_sync_snapshot`, `publish_gold` |
| [docker/postgres/init/01-databases.sql](../docker/postgres/init/01-databases.sql) | Bases et rôles des services |
| [docker/postgres/init/02-marketpulse.sql](../docker/postgres/init/02-marketpulse.sql) | Tables, clés, provenance et droits SELECT |
| [docker/superset/Dockerfile](../docker/superset/Dockerfile) / `requirements.txt` | Image Superset et dépendances de connexion |
| [docker/superset/superset_config.py](../docker/superset/superset_config.py) / `init.sh` | Sécurité de session et initialisation |
| [docker/superset/provision_marketpulse.py](../docker/superset/provision_marketpulse.py) | Connexion, datasets et dashboard minimal réel |
| [docker/superset/provision_marketpulse_demo.py](../docker/superset/provision_marketpulse_demo.py) | Restitution synthétique séparée |
| [monitoring/prometheus/prometheus.yml](../monitoring/prometheus/prometheus.yml) | Cible actuellement limitée à Prometheus |
| [monitoring/grafana/provisioning/datasources/prometheus.yml](../monitoring/grafana/provisioning/datasources/prometheus.yml) | Connexion de Grafana à Prometheus |
| [config/spark.py](../config/spark.py) | Session Delta, UTC, warehouse, absence de metastore Hive |
| [tests/test_postgres_publisher.py](../tests/test_postgres_publisher.py) | Acceptation des chemins réels et refus des chemins démo |
| [tests/integration/test_postgres_publisher.py](../tests/integration/test_postgres_publisher.py) | Idempotence et droits SQL à tester en base isolée |
| [docs/INFRASTRUCTURE_ZAKARIA.md](../docs/INFRASTRUCTURE_ZAKARIA.md) | Guide existant, dont certaines validations sont anciennes |
| [docs/DATA_CONTRACTS.md](../docs/DATA_CONTRACTS.md) | Dictionnaire, clés et conventions communes |

**Interfaces des collègues :** [quality/validate.py](../quality/validate.py), [lakehouse/historical.py](../lakehouse/historical.py) et [lakehouse/streaming.py](../lakehouse/streaming.py) relèvent de Hiba ; [analytics/gold.py](../analytics/gold.py), [analytics/features.py](../analytics/features.py) et [analytics/model.py](../analytics/model.py) relèvent de Houssam. Tu dois pouvoir expliquer comment tu les appelles, sans revendiquer leur développement.

**Ordre de lecture recommandé :** Compose, DAG, publication, SQL d'initialisation, scripts Superset, monitoring, contrats. Pour chaque fichier, savoir répondre : « quel besoin traite-t-il, quelle entrée utilise-t-il, quelle sortie produit-il et quelle preuve ai-je de son fonctionnement ? »

<!-- pagebreak -->

## 16. Sources, limites et fiche de contribution

**Source de cadrage :** `E:/Ecosystem BigData/Voici le plan du projet boursier pour Hiba.pdf`, dix pages lues. Architecture illustrée page 3 ; orchestration pages 6-7 ; dashboards et gouvernance pages 7-8 ; responsabilités page 8 ; livrables collectifs pages 9-10. Le calendrier initial du PDF est antérieur à l'audit ; il n'a pas été utilisé comme calendrier actuel.

**Sources locales :** fichiers listés en section 15, [AGENTS.md](../AGENTS.md), [README.md](../README.md), [docs/PROGRESS_HIBA.md](../docs/PROGRESS_HIBA.md), historique Git courant et métadonnées des services locaux. Les recherches ont porté sur le dépôt suivi ; elles n'excluent pas des fichiers ou travaux existant sur une autre branche, une autre machine ou hors du dépôt.

**Sources d'exécution :** moteur Docker local ; métadonnées Airflow et Superset ; compteurs et agrégats PostgreSQL ; API MLflow, Prometheus et Grafana. Toutes les inspections ont évité l'affichage de secrets. Le journal associé conserve les résultats synthétiques, pas les identifiants de connexion.

**Limites :** absence de scan exhaustif de l'historique Git pour les secrets, d'audit juridique, de rendu navigateur Superset, de nouveau calcul Spark sur toute la campagne, de test de restauration et de validation temps réel. Le marquage `real` est une provenance déclarée cohérente entre sorties ; il n'a pas été authentifié indépendamment auprès d'Alpaca. La page de métadonnées du catalogue Gold n'est pas une table Delta : ce sont ses sous-dossiers `daily`, `features` et `predictions` qui le sont.

### Proposition de fiche individuelle à adapter à ton travail réel

« Mon périmètre concerne le déploiement local avec Docker Compose, l'orchestration Airflow, la mise à disposition du service MLflow, la publication des résultats dans PostgreSQL et leur restitution avec Superset. J'intègre les modules d'ingestion/qualité de Hiba et d'analytics/ML de Houssam. La dernière exécution historique auditée aboutit aux tables publiées, avec 25 000 observations quotidiennes et 50 prévisions. Les limites identifiées concernent les métriques applicatives et les dashboards Grafana, le catalogue Hive, la reproductibilité du dashboard enrichi et la formalisation des accès et de la gouvernance. »

Valider cette formulation avec les commits et contributions que tu as effectivement réalisés. Ce rapport ne transforme pas automatiquement tout fichier de ton périmètre en preuve de paternité.

**Prochaine préparation utile :** maîtriser les fichiers clés, sauvegarder les preuves existantes, faire valider les écarts avec l'équipe et répéter la démonstration avec les dates et provenances visibles. La complétude du projet doit être défendue avec ces preuves et ces limites, pas uniquement avec la liste des technologies installées.

# Infrastructure locale de Zakaria

## Profils Compose

Le fichier `compose.yaml` epingle Kafka 3.9.1 et NiFi 1.28.1, les versions du
Compose d'integration de Hiba. Il separe les services pour limiter la memoire
et l'espace disque occupes pendant le developpement. Le plan de controle
Kafka/NiFi utilise `transport`; les services Spark/MLflow utilisent `analytics`;
Airflow/PostgreSQL utilisent `orchestration`; Superset/PostgreSQL utilisent
`visualization`; Prometheus/Grafana utilisent `observability`.

Les services ne sont pas exposes au reseau local au-dela de `127.0.0.1`.
Les ports Kafka 29092 et NiFi 18444 ne chevauchent pas ceux du Compose de test
de Hiba (19092 et 18443). Les services internes utilisent les noms DNS Compose,
notamment `kafka:9092` et `postgres:5432`.

| Profil | Services | Adresse locale |
| --- | --- | --- |
| `transport` | Kafka, NiFi | Kafka `localhost:29092`, NiFi `https://localhost:18444/nifi` |
| `analytics` | MLflow, Spark | MLflow `http://localhost:15000` |
| `orchestration` | PostgreSQL, initialisation, Airflow webserver et scheduler, MLflow | Airflow `http://localhost:18080`, PostgreSQL `localhost:15432`, MLflow `http://localhost:15000` |
| `visualization` | PostgreSQL, initialisation, Superset | Superset `http://localhost:18088` |
| `observability` | Prometheus, Grafana | Prometheus `http://localhost:19090`, Grafana `http://localhost:13000` |

Creer `.env` a partir de `.env.example`, puis generer des mots de passe locaux
uniques et une cle Fernet Airflow. Le compte Superset/Grafana/Airflow est
configurable dans ce fichier; aucun mot de passe n'est versionne. L'exemple
utilise une adresse `.invalid` pour ne pas designer une personne reelle.
NiFi demarre avec son authentification mono-utilisateur et un certificat TLS
auto-signe, adaptes uniquement a une demonstration locale.

## MLflow et publication PostgreSQL

MLflow utilise le volume persistant `mlflow_data`, SQLite comme backend store
local et `file:///mlflow/artifacts` pour les artefacts. Un seul worker et la
desactivation des jobs serveur non utilises par les clients tracking limitent
la memoire; l'entrainement reste execute par Spark. L'interface est exposee
uniquement sur `http://localhost:15000`; les traitements Airflow communiquent avec
`http://mlflow:5000`.

La base PostgreSQL `marketpulse` utilise un role applicatif distinct
`MARKETPULSE_DB_USER`, dont le secret local est `MARKETPULSE_DB_PASSWORD`.
L'initialisation cree le schema `marketpulse` et ses tables:

| Table | Cle d'idempotence | Publication |
| --- | --- | --- |
| `marketpulse.daily_summary` | `(symbol, session)` | Apres le rafraichissement Gold; instantane complet, corrections et suppressions sont synchronisees dans une transaction. |
| `marketpulse.volatility_predictions` | `(symbol, observation_date, target_date)` | Apres la prediction; l'instantane remplace les previsions precedentes. Sans modele reel, la table est videe pour ne pas afficher une prevision obsolete. |

Les lignes quotidiennes conservent les fournisseurs, flux et modes
d'acquisition distincts relus dans Silver. La publication porte explicitement
`data_origin = real`; les predictions ne sont publiees que si `model.json`
indique `provenance = real`. Le programme refuse toute racine autre que
`<MP_DATA_ROOT>/lakehouse/silver/market_bars` et
`<MP_DATA_ROOT>/lakehouse/gold`. La demonstration de Houssam conserve ses
fichiers dans `data/demo-<id>/test_pipeline0`, en dehors de ces racines
canoniques; elle ne peut donc pas alimenter ces tables par erreur.

Superset recoit un droit de lecture sur ces deux tables, sans droit de
modification. Une relecture identique remplace les memes cles au lieu
d'additionner les volumes. Une execution reelle exige un Silver et un Gold
reels; les tests locaux ne doivent jamais reutiliser les racines demo.

## Validation effectuee

Le role applicatif a ete cree sur la base PostgreSQL existante et les deux
tables sont accessibles. Les tests d'integration ont publie deux fois une
ligne de fixture: le volume et le nombre de lignes sont restes identiques; la
transaction a ensuite ete annulee. Le role Superset a passe une lecture et un
essai d'ecriture refuse.

Un run de controle MLflow, marque `infrastructure_smoke_test` et sans
provenance de donnees, a conserve ses parametres et sa metrique apres un
redemarrage du serveur. Ce controle ne constitue pas un run d'entrainement.
L'entrainement MLlib et la publication de lignes Gold reelles restent en
attente: aucun Silver ou Gold local n'est disponible. Le run Airflow de
validation s'est termine avec succes; la collecte Alpaca, les transformations
et la publication ont ete ignorees explicitement faute de donnees.

## Superset

Le profil `visualization` fournit une base PostgreSQL pour les metadonnees
Superset, une connexion nommee `MarketPulse PostgreSQL` vers la base
`marketpulse`, deux jeux de donnees pour les tableaux publies et un tableau
de bord minimal.

Le tableau `daily_summary` expose les cours, volumes, minutes observees,
volatilite calculee, provenance et date de publication. Le tableau
`volatility_predictions` expose les previsions, leur observation, leur date
cible, le modele et la provenance. La dimension secteur reste volontairement
absente, car aucun referentiel sectoriel fiable n'est disponible.

L'initialisation est idempotente. Elle peut etre relancee par
`docker compose --profile visualization up -d --build`. La verification a
confirme une requete `SELECT 1`, deux jeux de donnees, un tableau de bord et
zero ligne en attente des publications reelles.

### Demonstration synthetique separee

Les sorties analytiques synthetiques sont conservees hors des tables reelles.
La demonstration officielle a valide 3 scenarios avec 100 lignes Gold
quotidiennes, deux predictions AAA/BBB et un modele marque
`provenance=synthetic` dans MLflow. Elle est publiee uniquement dans
`marketpulse_demo.daily_summary` et
`marketpulse_demo.volatility_predictions`; le role Superset recoit seulement
un droit de lecture sur ce schema. Les tables reelles
`marketpulse.daily_summary` et `marketpulse.volatility_predictions` restent
reservées aux donnees IEX reelles. Superset fournit aussi un tableau de bord
dedie `MarketPulse demo synthetique`.

Pour verifier les tables et les services depuis PowerShell:

```powershell
docker compose --profile orchestration up -d --build
docker compose --profile orchestration ps
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d marketpulse -c "\dt marketpulse.*"'
```

## Stockage et droits d'ecriture

Les volumes nommes persistent l'etat de Kafka, NiFi, PostgreSQL, Airflow,
MLflow, Superset, Prometheus et Grafana. `MARKETPULSE_DATA_PATH` pointe vers
les donnees locales (par defaut `./data`). Le service Spark monte ce repertoire
en lecture seule, puis remonte `lakehouse/gold` et `spark-warehouse` en
lecture-ecriture. Silver reste ainsi en lecture seule pour les commandes
analytiques; Gold reste persistant et modifiable. La campagne et les tables
Delta ne sont jamais copiees dans l'image.

Le conteneur Spark embarque Python 3.11, PySpark 4.0.5 et Delta 4.0.1 selon
les dependances verrouillees du depot. Son JRE 17 est une version prise en
charge par Spark 4; les validations locales documentees ont utilise Temurin 21.
La premiere creation de session Spark peut telecharger les JAR Delta depuis
Maven. L'acces Maven doit donc etre disponible au premier lancement.

## Ressources et limites de cette machine

Au moment de la preparation, Windows signale 31.23 GiB de RAM totale et
13.22 GiB libres; le moteur Docker annonce 16.36 GB de memoire et 16 CPU.
Le disque C: ne dispose que de 4.2 GiB libres, tandis que E: dispose de
77.7 GiB. Le disque Docker Desktop se trouve sous
`%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx` (12.6 GiB actuellement);
la racine Linux est `/var/lib/docker`. Les images deja presentes occupent
4.17 GB, le cache de build 3.43 GB et les volumes 2.83 GB. Aucun nettoyage
automatique n'est effectue.

Prevoir au moins 12 GiB de memoire Docker pour faire tourner simultanement les
services, et 16 GiB recommandes avec Spark et NiFi. Les limites Compose
representent environ 11 GiB au maximum lorsque tous les profils sont actifs;
les profils `transport`, `analytics`, `orchestration`, `visualization` et
`observability` permettent de les lancer par groupes. Prevoir environ 15 GiB
d'espace Docker libre pour les images, couches et volumes initiaux, davantage
pour les journaux et donnees Delta. L'espace libre observe sur C: est
insuffisant pour installer toute la pile dans le disque Docker actuel; seuls
les profils dont les images sont deja presentes peuvent etre demarres sans
augmenter cet espace. Ces valeurs sont des budgets de demarrage, pas une mesure
du volume exact necessaire a la campagne de 8.2 millions de bougies.

## Commandes PowerShell

Depuis la racine du depot:

```powershell
Copy-Item .env.example .env
notepad .env
docker compose config --quiet
docker compose --profile observability up -d
docker compose --profile observability ps
docker compose --profile observability logs --tail 100
docker compose --profile observability down
```

Selectionner les autres groupes en substituant le profil:

```powershell
docker compose --profile transport up -d
docker compose --profile analytics up -d --build
docker compose --profile orchestration up -d
docker compose --profile visualization up -d --build
```

Une commande `down` sans `-v` conserve les volumes. Ne pas publier les fichiers
`.env`, ne pas inclure les secrets dans les journaux et ne pas activer les
services d'acquisition Alpaca sans les autorisations propres a Hiba.

L'absence actuelle de `data/campaigns/iex-2024-2026` et de
`data/lakehouse/silver/market_bars` interdit tout test analytique sur la
campagne reelle tant qu'elle n'a pas ete recopiee depuis la machine qui la
detient. Un lancement Compose ne constitue pas un test de bout en bout.

Les dashboards metier et l'instrumentation operationnelle detaillee restent a
valider dans les blocs Superset et Prometheus/Grafana.

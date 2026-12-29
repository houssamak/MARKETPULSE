# Replay / Live jusqu'au dashboard Superset

Dashboard à ouvrir : **http://localhost:18088/superset/dashboard/marketpulse-realtime/**

Le dashboard **MarketPulse - Temps réel et Replay** affiche les événements de Bronze publiés dans PostgreSQL. Il conserve les données reçues même sans nouveaux événements et ne modifie ni les agrégats quotidiens batch ni les prévisions existantes.

## Utilisation le jour de la soutenance

Depuis la racine du dépôt, préparer les services et la table de publication :

```powershell
.\scripts\demo_realtime.ps1 -Mode Setup
```

`Setup` applique la migration idempotente `03-realtime.sql`, démarre les services et provisionne le dashboard. Les identifiants administrateur, lecteur et base de données restent dans `.env` ; aucune valeur secrète n'est passée sur la ligne de commande.

Les **1 353 lignes existantes sont déjà publiées** sur la machine validée. Pour republier uniquement Bronze sans lire Kafka ni émettre de nouvelles données :

```powershell
.\scripts\demo_realtime.ps1 -Mode Publish
```

Pour voir de nouveaux événements de rejeu dans le dashboard :

```powershell
.\scripts\demo_realtime.ps1 -Mode Replay
# Attendre que les files du groupe NiFi soient vides.
.\scripts\demo_realtime.ps1 -Mode Drain
.\scripts\demo_realtime.ps1 -Mode Verify
```

Chaque nouveau rejeu émet de nouveaux événements : le compteur du dashboard augmente alors au-delà de 1 353. Relancer `Publish` ou `Drain` sur les mêmes coordonnées Kafka ne crée pas de doublons. `Verify` affiche désormais aussi les comptes et dernières dates PostgreSQL, sans modifier les lignes.

Pour fonctionner en continu, ouvrir deux terminaux :

```powershell
# Terminal 1 : Kafka -> Bronze -> PostgreSQL, en continu
.\scripts\demo_realtime.ps1 -Mode Follow

# Terminal 2 : émission d'un rejeu, ou collecte live durant l'activité IEX
.\scripts\demo_realtime.ps1 -Mode Replay
# ou
.\scripts\demo_realtime.ps1 -Mode Live -Symbols AAPL,MSFT,NVDA
```

Un seul consommateur doit utiliser le checkpoint `bronze-stream` à la fois. Arrêter `Follow` avant de lancer `Drain`. L'auto-refresh Superset interroge PostgreSQL ; il ne démarre pas le collecteur ou le consommateur. Un dashboard ouvert ne remplace donc pas `Follow` lorsque de nouvelles données doivent être ingérées.

## Ce que montre le dashboard

- Nombre d'événements reçus : **1 353** lors de la validation.
- Nombre d'événements Replay : **1 353** ; nombre Live : **0**, aucune réception live n'est inventée.
- Nombre de minutes distinctes : clé métier `(symbol, market_at, feed)`, séparée du compteur d'événements.
- Tableau paginé des données : symbole, minute de marché, OHLCV, fournisseur, flux, mode, validité, réception et publication. Les coordonnées source identifient les événements pour lesquels une même minute a été rejouée.

Le dashboard est configuré avec `refresh_frequency=10`. Le cache du dataset et des graphiques est désactivé ; les requêtes sauvegardées demandent une lecture fraîche. La période par défaut est **No filter**, et les données sont triées par réception décroissante. Un filtre choisi explicitement peut bien entendu réduire les lignes affichées.

Quand la bourse est fermée, aucun effacement, expiration ou filtre « aujourd'hui » ne masque l'historique. La minute de marché et la réception restent distinctes : les données validées ici vont jusqu'au **19 décembre 2024 à 20:59 UTC**, tandis que leur réception en rejeu date du 29 décembre 2026. Le mode `replay` et ces dates restent visibles.

## Stockage et absence de doublons

`marketpulse.realtime_bars` est un **journal d'événements de restitution**, propriétaire applicatif MarketPulse, avec lecture seule pour le compte SQL Superset. Sa clé primaire est `(kafka_topic, kafka_partition, kafka_offset)`. Elle correspond à l'identité technique de Bronze et conserve les 1 353 événements, y compris des rejeux distincts de la même minute.

L'upsert met à jour une ligne seulement si son contenu a changé. Une republication identique ne change donc pas `published_at`. Il n'y a ni `DELETE`, ni `TRUNCATE`, ni remplacement d'instantané : un lot vide conserve les dernières données.

Les champs sont documentés par `scripts.publish_realtime.COLUMNS` et `docker/postgres/init/03-realtime.sql` : coordonnées Kafka, identifiant, provenance, réception, symbole, `market_at`, OHLCV, validité, motifs, payload d'origine et publication. Les bougies sont vérifiées avec le contrat `MarketBar`. Les compteurs flottants du SDK live sont convertis uniquement s'ils sont exactement entiers. Un événement invalide reste traçable avec `validation_status=invalid` et des prix NULL ; il ne reçoit pas des prix fabriqués.

Ce chemin opérationnel **n'est pas la table Silver réconciliée**. Il ne remplace pas Great Expectations, la quarantaine ou les règles Gold. Les volumes de plusieurs livraisons d'une minute ne doivent pas être additionnés comme s'il s'agissait de minutes différentes. Les dashboards batch restent alimentés par leurs deux tables existantes.

## Reprise et cohérence

`scripts.realtime_dashboard` reprend d'abord le Bronze existant dans PostgreSQL, ce qui récupère les événements enregistrés avant l'ajout de la publication. Puis il appelle le consommateur existant avec un callback optionnel :

1. Le micro-batch est conservé dans Delta Bronze.
2. Le même micro-batch est publié dans PostgreSQL dans une transaction, par paquets de 500 lignes.
3. Le micro-batch ne réussit que si cette publication réussit.

Une panne entre Delta et PostgreSQL n'est pas une transaction distribuée : la reprise relit Bronze et utilise les mêmes clés d'upsert. Une erreur de publication est propagée à Spark ; elle n'est pas masquée derrière un succès du batch. Le consommateur historique `python -m lakehouse.streaming` reste utilisable sans publication, son nouveau callback étant optionnel.

## Vérifications exécutées

| Contrôle | Résultat réel |
| --- | --- |
| Première publication | `realtime_changed=1353`, `realtime_total=1353` |
| Nouvelle commande `Drain`, sans nouveaux événements | `realtime_changed=0`, `realtime_total=1353` |
| Requête du tableau Superset | 1 353 lignes retournées au lecteur |
| Requête KPI Superset | 1 353 événements |
| Page HTML authentifiée | HTTP 200 pour le compte lecteur |
| Métadonnées du dashboard | Rafraîchissement 10 secondes, absence de filtre de date par défaut |
| Tables batch | `daily_summary=25000`, `volatility_predictions=50`, inchangées |
| Consommateur continu sans arrivée | Requête Kafka démarrée, arrêt propre après attente ; 1 353 lignes conservées |
| Suite unitaire finale | **165 tests réussis en 34,77 secondes**, zéro échec ; dix nouveaux tests de publication |
| Procédure `Setup` complète | Migration et provisionnement rejoués avec succès ; mêmes identifiants de dataset/dashboard |
| Non-régression Superset batch | Quatre dashboards et dix graphiques interrogés, filtres et restrictions lecteur validés après `Setup` |

Le contrôle reproductible se lance ainsi :

```powershell
docker compose --profile visualization run --rm -T --no-deps --entrypoint python superset-init /opt/marketpulse/scripts/validate_realtime_dashboard.py --expected-rows 1353
docker compose exec -T spark python -m scripts.publish_realtime --check
```

Après de nouveaux rejeux, adapter `--expected-rows` au nombre réellement publié. Les validations utilisent les requêtes des graphiques et l'accès HTML authentifié ; elles ne constituent pas un test de rendu pixel par pixel du navigateur.

Les tests unitaires nouveaux couvrent normalisation UTC, compteurs du SDK, conservation des événements invalides, upsert et lots vides, ainsi que l'ordre Bronze puis PostgreSQL et la propagation d'une panne. La suite complète s'exécute avec `python -m pytest --ignore=tests/integration`, dans l'image Python 3.11 du projet, sans réseau et avec dépôt monté en lecture seule. Le test continu réel attend sans événement supplémentaire et arrête sa requête proprement ; il ne simule pas la réception d'une bougie live. Les données de marché et `.env` restent hors Git.

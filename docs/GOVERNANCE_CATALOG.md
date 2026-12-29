# Catalogue de gouvernance MarketPulse

Les noms `bronze.*`, `silver.*`, `gold.*` sont des interfaces techniques à présenter à l'équipe. Les schémas, contraintes, clé `(symbol, timestamp, feed)` et corrections restent décrits dans [DATA_CONTRACTS.md](DATA_CONTRACTS.md). Les instants de marché restent en UTC ; les modules analytiques définissent les séances américaines.

## Inventaire des objets

`<data>` correspond à `MARKETPULSE_DATA_PATH` sur Windows et `/mnt/marketpulse` dans Compose. Une fréquence décrit le déclencheur prévu, pas une garantie de flux actuellement actif.

| Objet | Propriétaire | Fréquence | Emplacement / format | Usage | Accès et état |
| --- | --- | --- | --- | --- | --- |
| Campagnes et checkpoints | Hiba | Collecte autorisée et reprise par lot | `<data>/campaigns/...` ou chemins configurés, JSONL/JSON | Acquisition vérifiable et replay | Collecteur écrit ; Spark lit ; hors Git |
| `bronze.raw_history` | Hiba | Lots complétés via DAG | `<data>/lakehouse/bronze/raw_history`, Delta | Payload brut et provenance | Ingestion écrit ; qualité lit ; catalogué |
| `bronze.raw_stream` | Hiba | Chaque micro-batch actif | `<data>/lakehouse/bronze/raw_stream`, Delta | Payload et coordonnées Kafka | Consommateur écrit ; qualité lit ; 1 341 lignes de rejeu validées le 29 décembre |
| `silver.market_bars` | Hiba | Après contrôle Bronze | `<data>/lakehouse/silver/market_bars`, Delta | Bougies normalisées, dédupliquées | Qualité écrit ; analytics lit ; catalogué |
| `silver.instruments` | Hiba | Actualisation du référentiel | `<data>/lakehouse/silver/instruments`, Delta attendu | Instrument, entreprise, secteur connu ou NULL | Hiba écrit ; analytics lit ; Delta absent localement |
| `silver.quarantine` | Hiba | À chaque traitement qualité | `<data>/lakehouse/quarantine`, Delta | Rejets et motifs | Qualité écrit ; exploitation lit ; catalogué |
| `gold.daily` | Houssam | Après Silver | `<data>/lakehouse/gold/daily`, Delta | Agrégats et réconciliation | Analytics écrit ; publication lit ; catalogué |
| `gold.features` | Houssam | Préparation d'entraînement | `<data>/lakehouse/gold/features`, Delta | Variables et cibles chronologiques | ML écrit/lit ; pas d'accès Superset direct ; catalogué |
| `gold.predictions` | Houssam | Après prédiction | `<data>/lakehouse/gold/predictions`, Delta | Prévisions, dates, identifiant modèle | ML écrit ; publication lit ; catalogué |
| Modèle et pointeur | Houssam | Réentraînement prévu le lundi | `<data>/lakehouse/gold/models/<id>` et `model.json` | Pipeline MLlib et provenance | ML écrit ; prédiction/publication lisent |
| `marketpulse.daily_summary` | Zakaria (publication), Houssam (mesures) | Publication après Gold | PostgreSQL `marketpulse` | Restitution quotidienne | Application écrit ; Superset SELECT ; 25 000 lignes observées |
| `marketpulse.volatility_predictions` | Zakaria (publication), Houssam (modèle) | Après prédiction | PostgreSQL `marketpulse` | Restitution des prévisions | Même séparation ; 50 lignes observées |
| `marketpulse.realtime_bars` | Zakaria (publication), Hiba (événements source) | Reprise initiale puis chaque micro-batch avec `Follow`, ou `Drain` | PostgreSQL `marketpulse` | Journal des événements Replay/Live, distinct des agrégats batch | Application upsert ; Superset SELECT ; 1 353 événements publiés ; conservation sans effacement automatique |
| `marketpulse_demo.*` | Équipe, intégration Zakaria | Démonstration synthétique | Schéma PostgreSQL séparé | Scénarios pédagogiques | Aucun accès du lecteur réel ; optionnel |
| `market_view`, `risk_view`, `prediction_comparison` | Zakaria | SELECT à l'affichage | Datasets virtuels Superset | Marché, risque et prévu/observé | Lecteur limité ; aucune table SQL supplémentaire |
| Métadonnées Airflow | Zakaria | Au fil des traitements | Base PostgreSQL `airflow` | États et historique | Services Airflow ; exporteur en session read-only |
| Métadonnées Superset | Zakaria | Initialisation et actions autorisées | Base PostgreSQL `superset` | Comptes, dashboards et permissions | Application ; aucun accès SQL du compte lecteur humain |
| Catalogue Hive | Zakaria | Après publication ou commande explicite | Volume `hive_metadata`, Derby/Thrift | Noms et emplacements Delta | Interne Compose ; pas d'ACL par table |
| Expériences MLflow | Zakaria (service), Houssam (instrumentation) | Entraînement | Volume `mlflow_data`, SQLite | Paramètres, métriques, lien vers modèle Gold | Local ; authentification forte non configurée |
| Instantanés qualité/Spark | Zakaria, interfaces avec Hiba | Rapport qualité / chaque progression | `<data>/monitoring/*.json` | Métriques sans payload | Producteurs écrivent atomiquement ; exporteur lit |
| Prometheus | Zakaria | Collecte toutes les 15 secondes | Volume `prometheus_data` | Suivi technique | Local ; rétention 15 jours |

Les objets absents ne sont pas remplacés par des tables vides. Le catalogue ne change pas les emplacements des tables existantes ; une divergence est refusée. La persistance Derby impose un seul serveur metastore, accessible à plusieurs sessions clientes.

## Traçabilité et interprétation

La campagne et ses checkpoints identifient les fichiers sources. Bronze conserve provenance, `event_id` et coordonnées Kafka pour le flux. Silver applique la clé métier ; la quarantaine associe les événements aux motifs. Gold réconcilie et agrège. Airflow conserve les états ; Delta conserve les versions ; l'identifiant du run MLflow est repris par le modèle Gold et les prévisions publiées.

La publication vérifie les chemins canoniques et marqueurs fournisseur/flux/modèle. Elle synchronise les instantanés PostgreSQL dans une transaction. `published_at` peut changer sans acquisition de nouvelles séances : la fraîcheur compare donc date métier et publication. Les marqueurs `real`/`synthetic` restent des déclarations contrôlées par le pipeline, sans certification externe de l'origine.

La comparaison de prévision joint le symbole et **la date cible**, avec une séance réalisée terminée. Sans cible, observation et erreur restent NULL. La volatilité du dashboard est celle des actions filtrées ; leur moyenne n'est pas la volatilité d'un portefeuille. Le seuil de 3 % est pédagogique, sans conseil de transaction. Les volumes IEX ne représentent pas l'ensemble du marché américain.

Pour un dossier de preuve, rapprocher campagne/checkpoint, versions Delta, run Airflow, expérience MLflow et publication. Aucun outil de lineage externe ni archivage immuable de tous ces liens n'est prétendu ici.

## Accès et secrets

Le compte applicatif SQL écrit les deux tables de restitution. Le compte de service SQL Superset reçoit SELECT sur ces tables, tout en écrivant ses propres métadonnées dans sa base. Il est distinct du compte humain lecteur de l'interface.

Le rôle `MarketPulseReader` lit uniquement les cinq datasets réels autorisés et leurs dashboards. Il ne possède ni SQL Lab, ni écriture des graphiques/dashboards/datasets, ni droit sur la démo. Des états temporaires de filtres restent modifiables pour naviguer. L'administrateur provisionne les objets et maintient les accès ; les comptes administrateurs existants sont préservés.

Ces permissions applicatives ne sont pas des ACL Delta. Les fichiers et le metastore interne reposent sur la confiance de la machine locale. Les secrets restent dans `.env` ignoré ou l'environnement ; `.env.example` ne contient aucune valeur secrète. Ne pas partager d'URI résolue, d'en-tête d'authentification ou de capture du fichier local.

## Données personnelles et RGPD

Les données métier sont des observations de marché ; les portefeuilles et transactions de clients sont exclus. Les comptes et logs Airflow/Superset/Grafana peuvent néanmoins porter noms, e-mails et identifiants personnels. Employer des comptes de démonstration, des adresses `.invalid`, limiter les accès aux personnes autorisées et ne pas enregistrer de données personnelles inutiles dans les logs.

Zakaria maintient les comptes et la révocation des accès. L'équipe et les règles de l'établissement doivent fixer la conservation et la suppression après évaluation. Aucune purge automatique des comptes ni des journaux Airflow n'est configurée ; la rétention Prometheus de 15 jours ne s'y applique pas. La gestion des sauvegardes, demandes d'accès et suppression doit également être validée. Ce document délimite le périmètre sans certifier une conformité juridique complète.

## Droits d'utilisation Alpaca

L'accès à une API n'accorde pas à lui seul un droit général de redistribution. Les droits dépendent des accords applicables au compte et aux fournisseurs de marché. La [documentation Alpaca Market Data](https://docs.alpaca.markets/us/docs/about-market-data-api) décrit les offres et couvertures ; elle ne remplace pas ces accords.

Avant de diffuser des données, identifier le titulaire du compte, conserver la référence et la date des accords applicables, puis documenter les droits de conservation, affichage et redistribution pour la soutenance. **Cette validation contractuelle reste à consigner par l'équipe ; aucun droit non vérifié n'est revendiqué.** Le dépôt conserve scripts et configuration, pas la campagne ni ses checkpoints. Un référentiel sectoriel externe demanderait également une licence et une date de validité.

## Conservation et évolutions

Préserver ensemble les bruts et checkpoints de chaque campagne. Les volumes persistants ne sont pas une sauvegarde indépendante : tester les restaurations en environnement isolé. Éviter `down -v`, les nettoyages de campagne et les VACUUM Delta agressifs pendant la préparation.

Hiba maintient Bronze/Silver/qualité, Houssam Gold/ML, Zakaria services/catalogue/restitution. Toute modification de nom, type, clé ou unité des contrats métier reste soumise à validation collective. Les chemins de métriques et noms du catalogue sont des interfaces d'exploitation nouvelles à partager, sans changement des contrats de bougies.

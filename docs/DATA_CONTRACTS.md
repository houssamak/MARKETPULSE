# MarketPulse · Contrats de données v1.0.0

Ces conventions sont proposées pour validation collective par Hiba, Houssam et Zakaria. Les noms ci-dessous sont les noms logiques des jeux de données. Les exemples sont synthétiques. Les modèles Python sont dans [contracts](../contracts/) et les types physiques dans [spark_schemas.py](../contracts/spark_schemas.py).

## Identité et temporalité

Une bougie représente l’intervalle de marché semi-ouvert compris entre une minute UTC et la minute suivante. La clé métier est le triplet ordonné `(symbol, timestamp, feed)`. `MarketBar.business_key` le renvoie sous forme de tuple Python. Une bougie historique et sa copie rejouée partagent la même clé. Inclure `acquisition_mode` les ferait compter deux fois. Une correction `updated_bar` peut modifier le prix tout en conservant cette clé. La politique de priorité des corrections sera définie avec la réconciliation.

Chaque événement a son propre `event_id` UUID. Une nouvelle livraison logique, comme un replay, reçoit son propre identifiant. Une nouvelle tentative d’émission du même événement doit réutiliser le sien. La clé métier sert au rapprochement des observations et l’UUID à la traçabilité technique. Alpaca est le seul fournisseur actuel. Réexaminer la clé, notamment l’ajout de `provider`, avant d’intégrer un autre fournisseur.

Les instants JSON suivent ISO 8601 avec décalage explicite. Les modèles convertissent en UTC, acceptent jusqu’à six chiffres de fraction et rejettent les dates sans fuseau. Seul `timestamp` exige secondes et microsecondes nulles. Ainsi `09:30:00-05:00` correspond à `14:30:00Z`. Une seconde supplémentaire entraîne un rejet. `received_at` indique l’instant de réception par le collecteur, éventuellement bien plus tard. Les colonnes Spark utilisent `TimestampType` et la session affiche en UTC.

## Dictionnaire commun

Les types indiqués sont les types Spark. Les champs sont obligatoires sauf mention « nullable ». Les valeurs d’énumération sont des chaînes en minuscules sur le fil. Les attributs inconnus en dehors du payload sont rejetés par les contrats Python.

| Champ | Type | Rôle ou valeurs |
| --- | --- | --- |
| `provider` | string | Fournisseur `alpaca` |
| `feed` | string | Place couverte par le flux `iex` |
| `acquisition_mode` | string | `historical`, `live` ou `replay` |
| `event_type` | string | `bar` ou correction `updated_bar` |
| `received_at` | timestamp | Heure de réception |
| `schema_version` | string | Version acceptée `1.0.0` |

`QualityStatus` réserve `valid` et `invalid` pour les futurs contrôles. IEX couvre une seule place. Les volumes ne représentent qu’une partie des transactions américaines. Une minute peut manquer faute de transaction admissible. Pour les agrégats, tenir compte des jours et heures de séance, y compris des échanges hors séance régulière. [FAQ Alpaca](https://docs.alpaca.markets/us/docs/market-data-faq) et [bougies temps réel](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data#bars)

## Événement Kafka

`MarketEventEnvelope` contient les six champs communs, `event_id` (UUID sérialisé en chaîne) et `payload` (champ présent, valeur JSON quelconque, y compris null ou texte mal formé encapsulé). Le payload peut être invalide au sens OHLCV. Pour préserver les octets textuels d’un message JSON mal formé, conserver sa chaîne originale. La représentation structurée conserve les valeurs JSON et peut modifier les espaces ou l’ordre des clés.

Exemple de message décodable dont le prix d’ouverture est invalide.

```json
{
  "event_id": "ab3352d9-af4a-4e7b-8090-77f3decbd851",
  "event_type": "bar",
  "schema_version": "1.0.0",
  "provider": "alpaca",
  "feed": "iex",
  "acquisition_mode": "live",
  "received_at": "2026-01-05T14:31:02.123456Z",
  "payload": {"S": "TEST", "t": "2026-01-05T14:30:00Z", "o": -1}
}
```

Utiliser `event.model_dump_json().encode("utf-8")` pour la valeur et `MarketEventEnvelope.model_validate_json(data)` à la lecture. `event.kafka_key` encode le symbole normalisé en UTF-8 à partir de `payload.symbol` ou, à défaut, du champ Alpaca `S`. Si le symbole manque, la valeur brute reste récupérable et la clé lève une erreur. Prévoir une orientation en quarantaine lors du futur routage.

Le topic proposé est `marketpulse.bars.v1`. À partitionneur et nombre de partitions constants, une même clé va dans la même partition. Les offsets donnent l’ordre d’écriture dans cette partition. Les retards et corrections peuvent inverser l’ordre des minutes de marché. Plusieurs partitions ne fournissent aucun ordre global. Un changement du nombre de partitions peut modifier la destination d’un symbole. [Principes Kafka](https://kafka.apache.org/documentation/)

## Bronze

`raw_history` utilise les six champs communs et les deux champs suivants. Une observation peut entrer en Bronze même si ses valeurs métier sont invalides.

| Champ | Type | Sens |
| --- | --- | --- |
| `event_id` | string | UUID de l’événement |
| `raw_payload` | string | Texte d’origine du fournisseur ou représentation JSON du payload structuré |

`raw_stream` reprend toutes les colonnes de `raw_history` et ajoute les coordonnées Kafka.

| Champ | Type | Sens |
| --- | --- | --- |
| `kafka_topic` | string | Nom du topic |
| `kafka_partition` | int | Numéro de partition |
| `kafka_offset` | long | Position dans la partition |
| `kafka_timestamp` | timestamp nullable | Horodatage Kafka selon la politique du topic, si disponible |

## Silver

### market_bars

Les six champs communs figurent dans `MarketBar`. Le schéma Spark les complète avec les champs ci-dessous. Les contrôles de cohérence portent sur une seule bougie. Les contrôles de complétude d’une séance, d’unicité entre lignes et de variation anormale relèvent des futures étapes qualité. Une forte variation seule reste recevable.

| Champ | Type | Contrainte |
| --- | --- | --- |
| `symbol` | string | Espaces extérieurs retirés, majuscules, non vide |
| `timestamp` | timestamp | Début exact de minute UTC |
| `open`, `close` | double | Prix finis strictement positifs dans l’intervalle fermé low–high |
| `low`, `high` | double | Prix finis strictement positifs avec low ≤ high |
| `volume` | long | Entier de 0 à 2⁶³ − 1, quantité de titres |
| `trade_count` | long nullable | Même domaine entier, nombre de transactions |
| `vwap` | double nullable | Prix pondéré par les volumes, fini et strictement positif |
| `event_id` | string nullable | Traçabilité Spark vers l’événement source retenu, extérieure au modèle de bougie |

Les compteurs Python exigent des entiers. Pour un SDK qui fournit des flottants, le futur adaptateur devra vérifier l’intégralité et les bornes avant conversion. Les colonnes Spark nullable acceptent une valeur absente. Une relecture Delta peut élargir la nullabilité des colonnes. Les règles du contrat restent applicables aux valeurs.

```json
{
  "symbol": "TEST", "timestamp": "2026-01-05T14:30:00Z",
  "open": 10.0, "high": 12.0, "low": 8.0, "close": 11.0,
  "volume": 50, "trade_count": 3, "vwap": 10.25,
  "provider": "alpaca", "feed": "iex", "acquisition_mode": "historical",
  "event_type": "bar", "received_at": "2026-01-06T08:15:03Z",
  "schema_version": "1.0.0"
}
```

### instruments

| Champ | Type | Sens |
| --- | --- | --- |
| `symbol` | string | Clé normalisée de l’instrument |
| `company_name`, `sector`, `exchange` | string nullable | Société, secteur, place de cotation. Les valeurs inconnues restent nulles. |
| `asset_class` | string | Valeur par défaut `us_equity` |
| `currency` | string | Devise imposée et valeur par défaut `USD` |
| `is_active` | boolean nullable | Activité connue ou inconnue |

```json
{"symbol":"TEST","company_name":"Example","sector":null,"exchange":null,"asset_class":"us_equity","currency":"USD","is_active":null}
```

## Quarantaine

| Champ | Type | Sens |
| --- | --- | --- |
| `quarantine_id` | string | UUID du rejet |
| `event_id` | string nullable | UUID de l’événement si récupérable |
| `raw_payload` | string | Texte original, même vide, incomplet ou mal formé |
| `source` | string | Origine identifiée au point de rejet |
| `feed`, `acquisition_mode` | string nullable | Valeurs connues des énumérations correspondantes |
| `rejected_at` | timestamp | Instant du rejet |
| `validation_stage` | string | Étape qui a signalé le rejet |
| `error_codes`, `error_messages` | array<string> | Listes non vides de même longueur, un message par code au même indice |
| `schema_version` | string | Version du contrat de rejet |

```json
{
  "quarantine_id":"13892820-4628-42ec-b13e-1b7eb585537f",
  "raw_payload":"{broken", "source":"alpaca", "rejected_at":"2026-01-05T14:31:03Z",
  "validation_stage":"decode", "error_codes":["JSON","SYMBOL"],
  "error_messages":["JSON incomplet","Symbole illisible"], "schema_version":"1.0.0"
}
```

## Évolution et interfaces à valider

- **Versionnement proposé.** Le format majeur.mineur.correctif s’applique aux messages et schémas. Une correction documentaire conserve la compatibilité. Un ajout optionnel appelle une version mineure. Renommer ou supprimer un champ, changer la clé, le type ou l’unité impose une version majeure et un plan de migration. Les lecteurs v1.0.0 sont stricts. Déployer d’abord les lecteurs acceptant explicitement les deux versions et tester les anciens messages avant tout changement d’émetteur.
- **Houssam.** Valider la granularité minute UTC, la clé et la sémantique des corrections. Pour le périmètre actuel, la jointure gauche de `market_bars` vers `instruments` par symbole conserve les observations sans secteur. Convenir du traitement des secteurs inconnus et des éventuels changements de symbole.
- **Zakaria.** Valider les volumes partagés, les chemins de checkpoints distincts par requête, le nom du topic et l’adresse des brokers. Le [guide d’environnement](learning/02_DATA_CONTRACTS_ENVIRONMENT.md) précise les versions, les dépendances JVM et les paramètres proposés pour les conteneurs.

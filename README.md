# MarketPulse

La configuration actuelle et les nouvelles intégrations de Zakaria sont décrites dans
[le guide d'infrastructure](docs/INFRASTRUCTURE_ZAKARIA.md),
[le catalogue de gouvernance](docs/GOVERNANCE_CATALOG.md) et
[le journal de validation](docs/ZAKARIA_IMPLEMENTATION_VALIDATION.md).

Le parcours NiFi → Kafka → Bronze et les commandes PowerShell de soutenance sont dans
[la procédure temps réel/rejeu](docs/REALTIME_DEMO.md), avec les
[preuves de validation](docs/REALTIME_VALIDATION.md).

Les événements Replay/Live sont aussi publiés dans un
[dashboard Superset dédié](docs/REALTIME_SUPERSET.md), rafraîchi toutes les dix secondes,
via `demo_realtime.ps1 -Mode Drain` ou `-Mode Follow`.

## Infrastructure locale (Zakaria)

La configuration Docker Compose et les profils de services sont decrits dans
[docs/INFRASTRUCTURE_ZAKARIA.md](docs/INFRASTRUCTURE_ZAKARIA.md). Creer un
`.env` local depuis `.env.example`, remplir les identifiants locaux puis
verifier et demarrer un profil depuis PowerShell:

```powershell
docker compose config --quiet
docker compose --profile observability up -d
docker compose --profile observability ps
docker compose --profile observability logs --tail 100
docker compose --profile observability down
```

Le service Spark monte Silver en lecture seule et Gold en lecture-ecriture.
Les chemins locaux de campagne et de Silver doivent etre presents pour lancer
des traitements reels; leur absence est signalee dans
[docs/INFRASTRUCTURE_ZAKARIA.md](docs/INFRASTRUCTURE_ZAKARIA.md).

Airflow et PostgreSQL se lancent avec `docker compose --profile orchestration
up -d --build`. L'interface Airflow est disponible sur `http://localhost:18080`,
MLflow sur `http://localhost:15000` et PostgreSQL sur `localhost:15432`.
La publication Gold vers PostgreSQL est idempotente et limitee aux racines
canoniques de donnees reelles; les sorties de demonstration `data/demo-*`
restent separees. Les tables, cles, provenance et frequences sont documentees
dans [docs/INFRASTRUCTURE_ZAKARIA.md](docs/INFRASTRUCTURE_ZAKARIA.md).

Superset et son initialisation se lancent avec
`docker compose --profile visualization up -d --build`. L'interface est
disponible sur `http://localhost:18088`.

Le profil initialise la base PostgreSQL `marketpulse`, les jeux de donnees
`daily_summary` et `volatility_predictions`, puis le tableau de bord minimal
`MarketPulse - suivi du marche`. Le secteur n'est pas affiche: aucun
referentiel fiable n'est disponible. Le tableau de bord et les deux jeux de
donnees sont recreables avec:

```powershell
docker compose --profile visualization up -d --build
```

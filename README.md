# Atlas Billing CDC

Pipeline **Change Data Capture temps réel** d'une base SaaS de facturation :
PostgreSQL → Debezium/Kafka → Spark Structured Streaming → Apache Iceberg
(Bronze/Silver) → dbt (Gold, SCD2, MRR) → Dagster, avec une déclinaison **AWS**
Terraform (RDS → DMS → S3 → Glue Iceberg → Athena → dbt-athena sur ECS Fargate →
Step Functions) et **5 scénarios chaos** chiffrés.

- Stack locale : 100 % Docker Compose, reproductible en une commande.
- Stack AWS : Terraform en 2 couches (`01-foundation`, `02-runtime`), détruite
  intégralement à la fin du projet (`docs/evidence/aws-cleanup.json`).
- Documentation : [architecture](docs/architecture.md),
  [runbook](docs/runbook.md), [décisions](docs/decisions.md),
  [résultats chaos](docs/chaos-results.md),
  [journal de progression](docs/progress-log.md).

## Démarrage rapide (local)

```bash
git clone https://github.com/THEGENTLEMAN31/atlas-billing-cdc.git
cd atlas-billing-cdc
make env
make up          # build + démarre tous les services + attend que la stack soit prête
make status      # conteneurs, connecteur Debezium, topics, compteurs PG, Dagster
```

Services :
- PostgreSQL 16 (OLTP) sur `localhost:5432`, Kafka KRaft + Kafka Connect (Debezium)
- MinIO (`localhost:9000`, console `9001`), Iceberg REST (`localhost:8181`)
- Spark Structured Streaming (jobs Bronze et Silver), générateur de trafic SaaS
- dbt (conteneur `atlas-dbt`), Dagster webserver/daemon (`http://localhost:3000`)

Commandes principales (`make help`) :

```bash
make evidence     # rafraîchit docs/evidence/local-metrics.json + local-evidence.json
make dbt-build    # dbt snapshot + run + test (local)
make time-travel  # features churn sans fuite via Iceberg Time Travel
make optimize     # compaction binpack Iceberg Bronze/Silver
make expire       # expiration des snapshots
make replay       # replay complet Bronze -> Silver (idempotence)
make test         # tests unitaires Python + syntaxe shell
make chaos        # les 5 scénarios chaos (~10 min)
```

## Pipeline

1. **OLTP** : `plans`, `customers`, `subscriptions`, `invoices`, `payments`.
2. **CDC** : Debezium capture les changements PostgreSQL en topics Kafka
   `saas.public.*` (enveloppe avec `before`/`after`/`op`/`lsn`/`ts_ms`).
3. **Bronze** : Spark Structured Streaming archive les enveloppes brutes dans
   `local.bronze.cdc_events` (Iceberg v2, partitionné par jour, doublons et
   poison pills conservés).
4. **Silver** : validation typée, quarantaine (`silver.quarantine_events`),
   déduplication, tombstones GDPR (`silver.cdc_tombstones`), `MERGE INTO`,
   évolution de schéma par `ALTER TABLE ADD COLUMNS`.
5. **Gold** : dbt (12 modèles + 1 snapshot SCD2 + 41 tests) expose
   `dim_plan`, `dim_customer`, `dim_subscription_current`,
   `dim_subscription_scd2`, `fct_invoices`, `fct_payments`,
   `mart_mrr_daily`, `mart_mrr_movements`.
6. **ML** : `ml_churn_features` construit via Iceberg Time Travel (features à
   `s0`, label churn à `J0`).
7. **Orchestration locale** : Dagster pilote les jobs batch (dbt, preuves, ML,
   maintenance) par le socket Docker ; le streaming tourne en continu.
8. **Cible AWS** : RDS PostgreSQL logical replication → DMS full-load-and-cdc
   (Parquet S3) → Glue 5.0 Bronze/Silver (Iceberg sur Glue Catalog) →
   dbt-athena sur ECS Fargate, chaîné par Step Functions, scheduler désactivé.

## Résultats chaos (stack locale)

Preuves détaillées dans [docs/chaos-results.md](docs/chaos-results.md) et
`docs/evidence/chaos-0N.json`.

| # | Scénario | Résultat clé |
|---|---|---|
| 01 | Crash Kafka Connect 40 s | 172 événements rattrapés, WAL 69 792 octets, convergence Silver en **14,24 s** |
| 02 | DDL en ligne + 25 doublons + 15 tardifs | 50 doublons en Bronze, 0 doublon en Silver, `promo_code` dans Silver et Gold, dbt 41/41 |
| 03 | 25 poison pills | +25 quarantaines ventilées par raison, Silver inchangé, pipeline toujours actif |
| 04 | Effacement RGPD (3 clients) | tombstones `op=d`, Silver et `dim_customer` nettoyés, historique et MRR préservés |
| 05 | Replay Bronze + maintenance | 13 680 événements rejoués, état **identique** ; binpack 8 tables, expiry 1 786 fichiers |

## Cible AWS

```bash
cd terraform/01-foundation && terraform init && terraform apply -auto-approve
cd ../02-runtime && terraform init
terraform apply -auto-approve -var "admin_cidr=$(curl -s https://ifconfig.me)/32"
```

Validation AWS de bout en bout (`docs/evidence/aws-validation.json`) :
- DMS full load 100 % (5/5 tables), Parquet complets, Glue Bronze/Silver
  `SUCCEEDED` ; Athena Bronze `47 203` événements, Silver = RDS (4 plans,
  5 275 customers, 5 278 subscriptions, 18 323 invoices, 18 323 payments) ;
- Step Functions `atlas-billing-cdc-pipeline` `SUCCEEDED` en 589 s :
  Glue Bronze → Glue Silver → ECS Fargate dbt-athena (`snapshot` 1/1,
  `run` 12/12, `test` 41/41), tables Gold Iceberg dans `atlas_gold`, sommes
  factures/paiements identiques à RDS (`33 050 982 800` centimes).

Opérations (DMS, Glue, ECS/dbt-athena, Step Functions) et procédure de
destruction complète : voir [docs/runbook.md](docs/runbook.md).
Toutes les ressources AWS sont supprimées en fin de démonstration ; l'état
final est vérifié par AWS CLI (`docs/evidence/aws-cleanup.json`).

## Structure du dépôt

```
chaos/                scénarios chaos 01..05 + lib + run_all.sh
configs/postgres/     init.sql (local, Debezium) et init_aws.sql (RDS)
configs/debezium/     connecteur PostgreSQL
dbt_project/          staging, marts, snapshot SCD2, tests, macros Spark/Iceberg
docker/               images generator, spark/dbt, dagster, aws_dbt (dbt-athena)
docs/                 architecture, runbook, décisions, résultats chaos, preuves JSON
orchestration/        app Dagster (assets, jobs, schedules)
scripts/              status.sh, wait_ready.sh
src/                  generator, streaming/cdc_streaming.py, maintenance/*
terraform/            01-foundation, 02-runtime (RDS, DMS, Glue, Athena, ECS, SFN)
tests/                tests unitaires de validation CDC
```

## Sécurité et bonnes pratiques

- Aucun secret commité : `.env` est ignoré, `.env.example` sert de modèle ;
  le mot de passe RDS est généré par Terraform (`random_password`, sensible).
- Buckets S3 privés (SSE-S3, accès public bloqué), IAM dédié par service.
- Quarantaine et tombstones conservés pour audit ; replay et charges
  idempotents.
- Validation systématique Silver ↔ PostgreSQL et tests dbt avant/après chaos.

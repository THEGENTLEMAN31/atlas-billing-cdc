# Architecture — Atlas Billing CDC

Deux déclinaisons de la même plateforme : une stack **locale 100 % Docker Compose**
pour le développement, les tests et les scénarios chaos ; une cible **AWS serverless
managée** (Terraform en deux couches) pour valider le même modèle Bronze / Silver /
Gold sur RDS, DMS, Glue, Athena et ECS Fargate.

```
                 ┌──────────────────────────── LOCAL (Docker Compose) ───────────────────────────┐
 OLTP            │ Debezium (Kafka Connect)                                                     │
 PostgreSQL 16 ──┼──► logical replication ──► Kafka KRaft ──► Spark Structured Streaming ──┐  │
 (init.sql)      │                                          (2 jobs indépendants)          │  │
                 │                                                                           ▼  │
                 │                    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐ │
                 │                    │ Bronze       │───►│ Silver       │───►│ Gold (dbt)   │ │
                 │                    │ Iceberg      │    │ Iceberg      │    │ Iceberg      │ │
                 │                    └──────────────┘    └──────────────┘    └──────────────┘ │
                 │                           Iceberg REST ── MinIO (s3://warehouse/)            │
                 │       Dagster (webserver + daemon) : assets Gold / ML / maintenance           │
                 └───────────────────────────────────────────────────────────────────────────────┘

                 ┌──────────────────────────── AWS (Terraform) ─────────────────────────────────┐
 RDS PostgreSQL  │ DMS full-load-and-cdc ──► S3 raw (Parquet) ──► Glue 5.0 Bronze/Silver ──►   │
 (logical repl.) │      (engine 3.6.1)                              Iceberg sur Glue Catalog     │
                 │                                                         │                     │
                 │ Athena (workgroup atlas-billing-wg) ◄── dbt-athena ECS Fargate ◄───────────┤
                 │                                                         Gold Iceberg          │
                 │ Step Functions : Glue Bronze → Glue Silver → ECS dbt-athena (scheduler off)   │
                 └───────────────────────────────────────────────────────────────────────────────┘
```

## 1. Source OLTP

- PostgreSQL 16, 5 tables métier : `plans`, `customers`, `subscriptions`, `invoices`,
  `payments` (identifiants texte préfixés `cus_`, `sub_`, `inv_`, `pay_`, montants en
  centimes, `updated_at timestamptz`).
- Local : `configs/postgres/init.sql` crée le schéma, le rôle `debezium` et la
  publication `atlas_publication`. Un générateur déterministe (`src/generator/main.py`,
  seed 42) écrit en continu des mutations réalistes (création client, changement de
  plan/sièges/statut, facture, tentative de paiement, échec/retry, churn) et peut
  injecter des anomalies (doublons, événements tardifs, poison pills, suppressions
  GDPR).
- AWS : `configs/postgres/init_aws.sql` (sans Debezium), RDS PostgreSQL 16
  (`db.t4g.micro`, `rds.logical_replication=1`) dans le VPC par défaut.

## 2. Capture CDC

- **Local** : Debezium PostgreSQL connector (`configs/debezium/postgres-connector.json`)
  en Kafka Connect, mode découverte de schéma, `publication.autocreate.mode=disabled`
  sur la publication créée par `init.sql`, topics `saas.public.<table>`, payload
  enveloppe Debezium (`before`/`after`/`op`/`source.lsn`/`source.ts_ms`), tombstones
  `op=d`.
- **AWS** : DMS `full-load-and-cdc` (instance `dms.t3.large`, moteur `3.6.1`) lit le
  slot logique RDS et écrit des Parquet dans `s3://<raw>/cdc/` avec colonne
  `source_ts_ms`, `op` inclus pour le full load, `SupportLobs=false`,
  `MaxFullLoadSubTasks=1`, `TargetTablePrepMode=DO_NOTHING`, fichiers plafonnés à
  64 Mo. Le mode batch rejoue l'ensemble du dataset raw (petit volume de démo) et
  reste donc idempotent.

## 3. Streaming / Bronze / Silver (local)

`src/streaming/cdc_streaming.py` est partagé entre la stack locale et les jobs Glue
(`terraform/02-runtime/glue/aws_glue_cdc.py` réutilise les fonctions de validation,
quarantaine, déduplication, tombstones et `MERGE INTO`).

- Deux jobs Spark Structured Streaming consomment Kafka **séparément** avec leurs
  propres checkpoints :
  1. `bronze` : archive brute des enveloppes Debezium dans
     `local.bronze.cdc_events` (partitionné par jour d'ingestion, format Iceberg v2,
     `raw_value` conservé, métadonnées Kafka + `table_name`/`op`/`source_ts_ms`/`lsn`).
  2. `silver` : validation typée et schéma évolutif (`ALTER TABLE ADD COLUMNS` pour
     les nouvelles colonnes comme `promo_code`).
    - rejets techniques et métier dans `local.silver.quarantine_events` avec raison
      (`invalid_json`, `missing_primary_key`, `negative_amount:*`, `invalid_enum:*`,
      `invalid_value:*`, `missing_metadata`) ;
    - déduplication par clé primaire et ordre métier `(source_ts_ms, lsn)` ;
    - tombstones `op=d` enregistrés dans `local.silver.cdc_tombstones` (table technique
      conservée pour audit) et suppression physique de la ligne courante ;
    - écriture courante via `MERGE INTO` Iceberg ; les événements tardifs perdent
      toujours contre un état plus récent ;
    - `quarantine_events` est idempotente sur `(topic, partition_id, event_offset)`
      pour que le replay Bronze ne la duplique pas.
- Correctif de cache : le catalogue REST Iceberg garde par défaut les métadonnées 5 min
  en cache ; `build_spark()` force `spark.sql.catalog.<catalog>.cache-enabled=false`
  pour que les watchers de convergence et les jobs maintenance voient toujours les
  snapshots courants.

## 4. Gold (dbt) et SCD2

Projet dbt `dbt_project/` (`atlas_billing_cdc`), cible `spark` locale (session PySpark
+ Iceberg REST) et cible `athena` pour AWS.

- Staging : `stg_plans`, `stg_customers`, `stg_subscriptions`, `stg_invoices`,
  `stg_payments` (vues sur Silver, colonnes dérivées métier : `mrr_cents`,
  `invoice_month`, etc.).
- Marts (tables Iceberg) :
  - `dim_plan`, `dim_customer`, `dim_subscription_current` ;
  - `fct_invoices`, `fct_payments` ;
  - `mart_mrr_daily`, `mart_mrr_movements` (MRR, past-due, mouvements de revenu).
- Snapshot SCD2 : `snapshots/dim_subscription_scd2.sql` (stratégie timestamp sur
  `updated_at`, clé unique `subscription_id`, colonnes `dbt_valid_from/to`).
- Qualité : 41 tests dbt (not_null, unique, accepted_values, relationships + 3 tests
  singuliers `assert_mrr_daily_non_negative`, `assert_paid_invoice_has_successful_payment`,
  `assert_payment_amounts_valid`).
- Spécificités Spark/Iceberg :
  - dbt-spark `session` nécessite `py4j` (ajouté dans l'image via un `.pth` vers le zip
    fourni par Spark) ;
  - les snapshots utilisent `file_format='iceberg'` ;
  - l'adapter Iceberg REST laisse `current_database()=''` et dbt-spark génère
    `create or replace view ...__dbt_tmp`, ce qui échoue en `VIEW_NOT_FOUND` : la macro
    `macros/spark_build_snapshot_staging_table.sql` surcharge dbt-spark pour créer une
    `temporary view` à la place.
- ML : `src/maintenance/time_travel_ml.py` construit `local.gold.ml_churn_features` via
  Iceberg Time Travel (features au snapshot `s0`, label churn à `J0`, aucune fuite).

## 5. Maintenance Iceberg

`src/maintenance/maintenance.py` :
- `optimize` : `rewrite_data_files` (binpack) sur les tables Bronze/Silver ;
- `expire` : `expire_snapshots` (rétention N snapshots / âge) ;
- `stats` : nombre de fichiers, snapshots, lignes par table.

## 6. Orchestration

- **Local** : Dagster (`orchestration/dagster_app`) pilote des assets via le socket
  Docker dans les conteneurs persistants : `streaming_health`,
  `cdc_silver_evidence`, `dbt_build_gold`, `ml_churn_features`, `iceberg_optimize`,
  `iceberg_expire`. Deux jobs (`gold_refresh_job`, `maintenance_job`) et deux schedules
  horaires (désactivés par défaut). Le streaming Debezium → Spark tourne en continu
  hors Dagster.
- **AWS** : Step Functions `atlas-billing-cdc-pipeline` :
  `BronzeGlueJob` (Glue 5.0 `atlas-billing-cdc-bronze`) → `SilverGlueJob`
  (`atlas-billing-cdc-silver`) → `RunDbtAthena` (ECS Fargate `atlas-billing-cdc-dbt`).
  EventBridge Scheduler `atlas-billing-cdc-hourly` créé en état `DISABLED`.

## 7. Infrastructure AWS (Terraform)

- `terraform/01-foundation` : buckets S3 `raw`, `lakehouse`, `athena-results`,
  `scripts` (chiffrement SSE-S3, accès public bloqué, `force_destroy`) ; Glue Catalog
  `atlas_bronze`, `atlas_silver`, `atlas_gold` ; rôles IAM `glue`, `dms-s3`,
  `ecs-execution`, `ecs-task`.
- `terraform/02-runtime` : SG RDS/DMS/ECS (règles standalone pour les ingress RDS afin
  que Terraform ne supprime pas la règle DMS quand `admin_cidr` change), RDS,
  rôles service DMS `dms-vpc-role`/`dms-cloudwatch-logs-role`, subnet group + instance
  + endpoints + task DMS, logs CloudWatch DMS, jobs Glue + artefacts S3, Athena
  workgroup, ECR, ECS task definition, Step Functions, scheduler désactivé.
- Identité compte : le compte AWS cible est `948897434581`, région `eu-west-3`.

## 8. Garanties et compromis

| Garantie | Mécanisme | Preuve |
|---|---|---|
| Exactement une ligne courante par PK en Silver | dédup `(source_ts_ms, lsn)` + `MERGE INTO` | chaos-02, tests unitaires |
| Idempotence du replay Bronze → Silver | même chemin de code, dédup/anti-join quarantaine | chaos-05 |
| Schéma évolutif sans downtime | `ALTER TABLE ADD COLUMNS` + dbt expose la colonne | chaos-02 |
| Événements malformés non bloquants | validation → quarantaine, pipeline poursuit | chaos-03 |
| Droit à l'effacement | `op=d` → tombstone + suppression Silver/Gold | chaos-04 |
| Reprise après crash capture | WAL PostgreSQL conserve les changements, offset Kafka Connect | chaos-01 |
| Petits fichiers Iceberg maîtrisés | binpack + expiry | chaos-01, chaos-05 |

# Journal de progression — Atlas Billing CDC

Chronologie des travaux, incidents et décisions. Les preuves chiffrées sont dans
`docs/evidence/` et les résultats de chaos dans `docs/chaos-results.md`.

## 2026-12-27 — Stack locale et pipeline temps réel

- Dépôt `atlas-billing-cdc` initialisé et poussé sur GitHub
  (`THEGENTLEMAN31/atlas-billing-cdc`, commit initial `6296562`).
- Stack Docker Compose complète : PostgreSQL 16, Kafka KRaft, Kafka Connect +
  Debezium, MinIO, Iceberg REST, générateur SaaS, Spark Structured Streaming
  (jobs Bronze et Silver), dbt, Dagster.
- Debezium capture les 5 tables `public.*` de facturation dans les topics
  `saas.public.*` ; Bronze archive les enveloppes brutes dans
  `local.bronze.cdc_events` ; Silver valide, met en quarantaine, déduplique
  `(source_ts_ms, lsn)`, gère les tombstones `op=d`, applique les évolutions de
  schéma (`ALTER TABLE ADD COLUMNS`) et fait des `MERGE INTO` idempotents.
- dbt local : 12 modèles (5 staging, 7 marts), 1 snapshot SCD2, 41 tests.
- Correctifs locaux :
  - macro `spark_build_snapshot_staging_table.sql` (temporary view) pour
    contourner `VIEW_NOT_FOUND` avec le catalogue Iceberg REST ;
  - `spark.sql.catalog.<catalog>.cache-enabled=false` dans `build_spark()`
    pour éviter des lectures de métadonnées périmées ;
  - quarantaine rendue idempotente sur `(topic, partition_id, event_offset)` ;
  - image Spark migrée OpenJDK 17, conteneur `dbt` sans codegen JVM ;
  - replay Bronze idempotent.
- Les 5 scénarios chaos locaux passent et leurs preuves sont écrites dans
  `docs/evidence/chaos-01.json` … `chaos-05.json` :
  - 01 : crash Kafka Connect 40 s, WAL +69 792 octets, 172 événements
    rattrapés, convergence Silver en 14,24 s ;
  - 02 : DDL `promo_code`, 25 doublons + 15 tardifs, backup 715/715 Silver et
    Gold, dbt 41/41 ;
  - 03 : 25 poison pills, 25 quarantaines ventilées, Silver inchangé ;
  - 04 : 3 effacements RGPD, tombstones, Silver/Gold nettoyés, MRR préservé ;
  - 05 : replay de 13 680 événements identique, binpack 8 tables / 19 fichiers,
    expiry 1 786 fichiers.
- Documentation : `architecture.md`, `runbook.md`, `decisions.md`,
  `chaos-results.md`, `README.md`.

## 2026-12-27 / 2026-12-28 — Cible AWS

- Terraform en 2 couches :
  - `01-foundation` : buckets S3 `raw/lakehouse/athena-results/scripts`,
    bases Glue `atlas_bronze/atlas_silver/atlas_gold`, rôles IAM Glue/DMS/ECS/
    Step Functions/Scheduler ;
  - `02-runtime` : RDS PostgreSQL `atlas-billing-cdc-source`, subnet group,
    security groups, instance et task DMS, jobs Glue Bronze/Silver,
    workgroup Athena, ECR, cluster/task definition ECS Fargate,
    Step Functions `atlas-billing-cdc-pipeline`, scheduler horaire désactivé.
- DMS : plusieurs itérations nécessaires :
  - OOM sur `dms.t3.medium` avec LOBs → instance `dms.t3.large`, moteur
    `3.6.1`, `MaxFullLoadSubTasks=1`, `max_file_size=65536`,
    `TargetTablePrepMode=DO_NOTHING` ;
  - `SupportLobs=false` provoque l'omission silencieuse des colonnes
    PostgreSQL `text` dans les Parquet S3 (`LOB support is disabled`) → toutes
    les colonnes chaîne RDS passent en `varchar(n)` borné
    (`configs/postgres/init_aws.sql`), bucket `cdc/` vidé, task relancée en
    `reload-target` ;
  - dataset local complet (4 plans, 5 275 customers, 5 278 subscriptions,
    18 323 invoices, 18 323 payments) chargé dans RDS via `psql` (le réseau
    public vers RDS étant intermittent, les chargements ont été retentés) ;
  - Parquet complets vérifiés (toutes les colonnes texte présentes) :
    `Op`, `source_ts_ms`, identifiants, statuts, noms.
- Glue Bronze :
  - premier run échoué : `more than 10000 rows with identical source_ts_ms;
    widen lsn encoding` (tous les rows du full load partagent le timestamp de
    démarrage DMS) → encodage synthétique élargi à 100 000 par ms et appliqué
    via Terraform, puis run `jr_03a62fe8…` SUCCEEDED (126 s).
- Glue Silver : run `jr_4462e599…` SUCCEEDED (83 s), 0 quarantaine.
- Validation Athena : `bronze=47 203`, `plans=4`, `customers=5 275`,
  `subscriptions=5 278`, `invoices=18 323`, `payments=18 323`.
- Image `atlas-billing-dbt-aws:local` (dbt-athena 1.9.5) construite et poussée
  sur ECR `atlas-billing-cdc-dbt:latest`.
- Premier `dbt snapshot` Athena échoué :
  `NOT_SUPPORTED: Unsupported Hive type: timestamp(6) with time zone` — les
  tables Silver Iceberg exposent des `timestamptz` que les CTAS Hive d'Athena
  refusent. Correctif : les modèles marts et le snapshot sont matérialisés en
  tables Iceberg sur Athena (`table_type: iceberg` dans `dbt_project.yml` et
  dans la config du snapshot), comme en local.
- Validation locale de la cible AWS (`dbt` dans le conteneur avec creds) :
  `snapshot` 1/1 OK (5 278 rows), `run` 12/12 OK, `test` 41/41 OK.
- Première exécution Step Functions : Glue Bronze et Silver OK, ECS Fargate
  échoue en `PERMISSION_DENIED` car le rôle ECS ne pouvait pas lire les
  métadonnées Iceberg Silver sous `lakehouse/warehouse/`. Ajout d'une statement
  IAM `ReadSourceIcebergTables` (`s3:GetObject` sur `lakehouse/warehouse/*`) et
  `terraform apply` sur `01-foundation`.
- Deuxième exécution Step Functions `5237bee9-6347-49e9-8ec4-5aae2f1d7b50` :
  **SUCCEEDED** en 589 s (2026-12-28 05:18:57 → 05:28:46 +01:00) :
  - Glue Bronze `jr_9654b394…` SUCCEEDED (119 s) ;
  - Glue Silver `jr_60959b77…` SUCCEEDED (135 s) ;
  - ECS Fargate task `92cae7e5…` exit code 0 : `dbt snapshot` PASS=1
    (5 278 lignes), `dbt run` PASS=12 (7 tables + 5 vues, toutes les tables
    Gold en Iceberg), `dbt test` PASS=41.
- Validation Athena Gold : `dim_customer=5 275`, `dim_plan=4`,
  `dim_subscription_scd2=5 278`, `dim_subscription_current=5 278`,
  `fct_invoices=18 323`, `fct_payments=18 323`, `mart_mrr_daily=8`,
  `mart_mrr_movements=2` ; sommes factures et paiements
  = `33 050 982 800` centimes, identiques à RDS. Preuves :
  `docs/evidence/aws-validation.json`, `docs/evidence/aws-dbt-athena.log`,
  `docs/evidence/aws-dbt-athena-local.log`.

## 2026-12-28 — Preuves locales rafraîchies et clôture

- `make evidence` et `make time-travel` rejoués : `local-metrics.json`,
  `local-evidence.json`, `local-time-travel.json` à jour (stack locale
  toujours saine, Dagster `1.13.35` répond, `make test` 13/13 OK).
- **Destruction complète de la cible AWS** :
  - `terraform destroy` sur `02-runtime` : première tentative bloquée par
    `WorkGroup atlas-billing-wg is not empty` (exécutions/named queries
    persistantes) ; suppression du workgroup avec
    `aws athena delete-work-group --recursive-delete-option`, puis destroy
    `02-runtime` OK (0 ressource restante dans l'état) ;
  - suppression des 21 tables Glue, puis `terraform destroy` sur
    `01-foundation` OK (24 ressources détruites, buckets vidés) ;
  - nettoyage des résiduels hors Terraform : règle EventBridge managée
    `StepFunctionsGetEventsForECSTaskRule` (créée par l'orchestration `.sync`)
    et log groups `/aws-glue/jobs/{error,logs-v2,output}` +
    `dms-tasks-atlas-billing-cdc-dms` ;
  - vérification AWS CLI complète (27 familles de ressources) : **tout est
    vide** (`all_project_resources_removed=true` dans
    `docs/evidence/aws-cleanup.json`). Les budgets préexistants
    (`My Monthly Cost Budget`, `terraform budget`) n'ont pas été modifiés.
- Commit final et push GitHub.
- **README enrichi** : refonte complète (résultats vérifiés, architecture, démarrage,
  commandes, modèle de données, chaos, AWS, décisions, limites), ajout des 4 schémas de
  référence fournis dans `docs/assets/` et de 4 diagrammes D2 générés dans
  `docs/diagrams/` (architecture locale, flux médallion, cible AWS, séquence Step Functions).

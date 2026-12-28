# Décisions d'architecture (ADR condensés)

## D1 — Stack locale 100 % Docker Compose, sans Kubernetes

**Contexte** : reproduction complète et rapide du pipeline CDC, exécutable sur un poste
de travail, avec scénarios chaos reproductibles.
**Décision** : Docker Compose (PostgreSQL 16, Kafka KRaft, Kafka Connect + Debezium,
MinIO, Iceberg REST, générateur, Spark streaming, conteneur dbt/Spark, Dagster
webserver + daemon). Spark tourne en `local[2]` dans deux jobs séparés (Bronze et
Silver) avec checkpoints persistants.
**Conséquence** : pas de surcoût d'orchestration conteneur ; Dagster pilote les jobs
batch via le socket Docker dans les conteneurs persistants.

## D2 — Kafka KRaft, Debezium à publication explicite

**Décision** : Kafka en mode KRaft (pas de ZooKeeper), `CLUSTER_ID` fixe ; le connector
Debezium utilise `publication.autocreate.mode=disabled` et la publication
`atlas_publication` créée par `init.sql` avec les grants nécessaires au rôle
`debezium`.
**Pourquoi** : maîtrise du schéma de réplication et de la sécurité, pas de DDL implicite
côté connecteur.

## D3 — Bronze et Silver consomment Kafka séparément

**Décision** : deux jobs Structured Streaming indépendants avec leurs propres
checkpoints. Bronze archive les enveloppes brutes Debezium (y compris Poison pills et
doublons) ; Silver applique validation/quarantaine/dédup/tombstones/MERGE.
**Pourquoi** : rejouer Silver ne dépend pas de la rétention Kafka ni de la disponibilité
du connector ; Bronze sert de source de vérité pour les replays (`replay_bronze.py`).

## D4 — Ordre métier `(source_ts_ms, lsn)` et tombstones explicites

**Décision** : chaque événement porte `source_ts_ms` et LSN PostgreSQL. Silver déduplique
par PK et ne conserve que la version maximale selon `(source_ts_ms, lsn)` ; les
événements tardifs ne régressent jamais l'état courant.
**Tombstones** : `op=d` est journalisé dans `local.silver.cdc_tombstones` (audit) puis la
ligne est supprimée physiquement de la table métier (et donc de Gold au prochain dbt).
Les faits historiques liés (subscriptions/invoices) restent préservés mais l'identité
client effacée n'est plus exposée dans `dim_customer`.

## D5 — Quarantaine typée et idempotente

**Décision** : les rejets sont conservés dans `silver.quarantine_events` avec une raison
normalisée (`invalid_json`, `missing_primary_key`, `negative_amount:...`,
`invalid_enum:...`, `invalid_value:...`, `missing_metadata`). L'insertion est idempotente
sur `(topic, partition_id, event_offset)`.
**Pourquoi** : le chaos 3 injecte 25 poison pills ; Silver reste inchangé et continue de
consommer, et le replay Bronze ne crée pas de doublons de quarantaine.

## D6 — Schéma évolutif par `ALTER TABLE ADD COLUMNS`

**Décision** : les colonnes métier inconnues d'un événement Debezium sont ajoutées à la
table Silver Iceberg via `ALTER TABLE ... ADD COLUMNS` avant le MERGE. dbt expose la
colonne automatiquement (politique `on_schema_change` par défaut sur Iceberg).
**Preuve** : chaos-02 ajoute `customers.promo_code` en direct, backfill, et la retrouve
dans Silver et `dim_customer`.

## D7 — Cible AWS : DMS → S3 Parquet → Glue Iceberg plutôt que Kafka MSK

**Contexte** : compte AWS `948897434581`, objectif zéro ressource à la fin, coût maîtrisé.
**Décision** : remplacer Debezium/Kafka/MSK par RDS logical replication → DMS
`full-load-and-cdc` → S3 raw Parquet → Glue 5.0 (Iceberg sur Glue Catalog) réutilisant
le même module de transformation `cdc_streaming.py`. Gold via dbt-athena sur ECS Fargate,
orchestré par Step Functions ; EventBridge Scheduler présent mais désactivé.
**Pourquoi** : pas de cluster Kafka à dimensionner/facturer ; DMS et Glue sont
serverless à la demande ; le code métier reste partagé avec le local.

## D8 — DMS : moteur 3.6.1, instance `dms.t3.large`, LOB désactivés

**Incident** : l'instance `dms.t3.medium` échouait en `FATAL_ERROR Replication task out
of memory` pendant le full load (même après upgrade 3.6.1), sans fichier S3 produit.
**Décision** : passer à `dms.t3.large`, `SupportLobs=false`, `MaxFullLoadSubTasks=1`,
`max_file_size=65536`, `TargetTablePrepMode=DO_NOTHING`, `cdc_min_file_size=1` ;
redémarrer en `reload-target`.
**Leçon** : un manque de mémoire peut se manifester sans erreur SQL explicite ; les
métriques CloudWatch DMS (`FreeableMemory`) et les logs `TASK_MANAGER` guident le
dimensionnement.

## D9 — Terraform en deux couches, state local

**Décision** : `01-foundation` (S3, Glue Catalog, IAM) et `02-runtime` (RDS, DMS, Glue
jobs, Athena, ECR/ECS, Step Functions, scheduler), le runtime lit les outputs de la
fondation via `terraform_remote_state` local.
**Pourquoi** : destruction isolée du runtime sans perdre la fondation, et nettoyage
final en deux `destroy` successifs. Un seul compte et une seule région ⇒ state local
acceptable pour ce projet de démonstration.

## D10 — Règles ingress RDS standalone

**Incident** : le bloc `ingress` inline du SG RDS est autoritaire ; un changement de
`admin_cidr` a supprimé la règle DMS ajoutée manuellement.
**Décision** : `aws_security_group_rule.rds_from_admin` et `.rds_from_dms` séparés.
**Conséquence** : les deux règles sont versionnées et persistent à chaque apply.

## D11 — dbt Spark/Iceberg : contournements ciblés

- **py4j** : dbt-spark `session` importe `py4j` ; l'image Spark ajoute un `.pth` vers
  `/opt/spark/python/lib/py4j-0.10.9.7-src.zip`.
- **Snapshot** : dbt-spark génère `create or replace view dim_subscription_scd2__dbt_tmp`
  dans une base vide (`current_database()=''` avec l'adapter REST), ce qui échoue en
  `VIEW_NOT_FOUND`. La macro `spark_build_snapshot_staging_table.sql` surcharge le
  matérialisateur en `create or replace temporary view`. `+file_format: iceberg` est
  requis pour les snapshots Spark.
- **Sources** : ne pas spécifier `database` dans les sources dbt pour la cible Spark
  (Spark l'interdit) ; la cible Athena utilise `database: AwsDataCatalog` et
  `schema: atlas_gold`.
- **Cache REST** : `spark.sql.catalog.<catalog>.cache-enabled=false` dans
  `build_spark()` pour les watchers et jobs longs (sinon snapshots périmés jusqu'à 5 min).

## D12 — JDK 17 et désactivation codegen Spark

**Décision** : image Spark basée OpenJDK 17 ; le conteneur dbt ajoute
`spark.sql.codegen.factoryMode=NO_CODEGEN` et `spark.sql.codegen.wholeStage=false` dans
`PYSPARK_SUBMIT_ARGS` pour éviter des SIGSEGV JVM en session embarquée.
**Preuve** : `evidence.py` one-shot et tests unitaires passent de façon stable.

## D13 — Cible AWS dbt-athena empaquetée dans une image dédiée

**Décision** : `docker/aws_dbt/Dockerfile` (Python 3.12 slim) installe
`dbt-athena-community==1.9.5` puis copie `dbt_project/` ; l'entrypoint exécute
`snapshot → run → test`. Le profil `aws` est dans `profiles.yml`.
**Incident** : les timeouts réseau PyPI sur les grosses wheels provoquaient des échecs
`ReadTimeoutError` ; le Dockerfile force `--retries 10 --timeout 180`. L'index miroir
filtrait parfois `boto3-stubs`, d'où des tentatives répétées.

## D14 — Preuves et nettoyage

Chaque scénario chaos écrit un JSON dans `docs/evidence/`. Les preuves locales
(`local-metrics.json`, `local-evidence.json`, `local-time-travel.json`) sont
régénérables par `make evidence`/`make time-travel`. À la fin du projet, toutes les
ressources AWS sont détruites (Terraform destroy + vérifications CLI) et le résultat est
consigné dans `docs/evidence/aws-cleanup.json`.

## D15 — Colonnes texte RDS bornées en `varchar(n)` pour DMS

**Incident** : avec `SupportLobs=false`, DMS classe les colonnes PostgreSQL `text`
(et `varchar` non borné) comme LOB et les **omet silencieusement** des fichiers
Parquet S3 (`Column '...' is unsupported in table def ... since the LOB support is
disabled`). Les Parquet du full load ne contenaient que les entiers et timestamps.
**Décision** : toutes les colonnes chaîne du schéma RDS sont définies en
`varchar(n)` borné (`configs/postgres/init_aws.sql`), ce qui les fait mapper en
`STRING` Parquet sans traitement LOB, tout en gardant `SupportLobs=false` (léger et
sans OOM). Le bucket raw est vidé puis la task DMS relancée en `reload-target`.
**Leçon** : toujours inspecter le schéma et un échantillon des Parquet produits
avant de lancer Glue.

## D16 — Gold Athena en tables Iceberg (`table_type: iceberg`)

**Incident** : le snapshot dbt-athena échoue avec
`NOT_SUPPORTED: Unsupported Hive type: timestamp(6) with time zone` lors du CTAS
de la table de staging. Les tables Silver créées par Glue Spark sont des tables
Iceberg dont les colonnes temporelles sont typées `timestamptz` ; les CTAS Hive
d'Athena ne savent pas écrire ce type.
**Décision** : les modèles marts et le snapshot sont configurés avec
`table_type: iceberg` (config dbt-athena) pour créer des tables Iceberg managées
(`is_external=false`) dans le bucket lakehouse. Spark local ignore cette clé et
continue d'écrire dans son catalogue Iceberg. Les colonnes `timestamptz` sont
ainsi supportées de bout en bout et le snapshot utilise le `MERGE INTO` Iceberg.
**Preuve** : `dbt snapshot` 1/1, `dbt run` 12/12, `dbt test` 41/41 sur Athena.

## D17 — Droit de lecture ECS sur les tables Iceberg Silver

**Incident** : la task ECS Fargate de Step Functions échoue en `PERMISSION_DENIED`
(`s3:GetObject`) sur
`s3://…-lakehouse/warehouse/atlas_silver.db/subscriptions/metadata/…json` :
le rôle ECS n'avait que `lakehouse/dbt/*` et le bucket Athena.
**Décision** : ajout de la statement `ReadSourceIcebergTables`
(`s3:GetObject` sur `lakehouse/warehouse/*`) au rôle `atlas-billing-cdc-ecs-task-role`
dans `terraform/01-foundation/main.tf`. Les droits d'écriture restent limités à
`lakehouse/dbt/*` (Gold) et au bucket athena-results.

## D18 — Encodage LSN synthétique élargi pour le full load DMS

**Incident** : le job Glue Bronze échoue avec
`more than 10000 rows with identical source_ts_ms; widen lsn encoding` : DMS
estampe toutes les lignes d'un full load avec le même `source_ts_ms`.
**Décision** : l'index déterministe de ligne est empaqueté sous la milliseconde
avec une base 100 000 (`lsn = ts_ms * 100000 + idx`) dans
`terraform/02-runtime/glue/aws_glue_cdc.py` ; le job est resynchronisé par
Terraform. Ceci préserve un ordonnancement total et reproductible du full load
sans collision.

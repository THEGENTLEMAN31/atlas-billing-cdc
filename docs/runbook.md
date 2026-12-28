# Runbook — Atlas Billing CDC

## 1. Prérequis

- Docker + Docker Compose v2, Python 3.12 (hôte, pour tests/outils), `jq`, `curl`.
- AWS CLI v2 configuré (profil `terraform-admin`, compte `948897434581`,
  région `eu-west-3`) et Terraform >= 1.5.
- Les secrets ne sont jamais commités : `.env` est créé depuis `.env.example`.

## 2. Stack locale

```bash
cd /home/jose/projects/atlas-billing-cdc
make env          # copie .env.example -> .env si absent
make build        # images generator, spark/dbt (OpenJDK 17), dagster
make up           # démarre postgres, kafka, connect, minio, iceberg-rest, generator, spark, dbt, dagster
make status       # conteneurs, état du connecteur Debezium, topics, compteurs PG, Dagster
```

Points de contrôle :
- Debezium `RUNNING` (1 task), 5 topics `saas.public.*` + heartbeat.
- Spark Streaming écrit dans `local.bronze.cdc_events` et `local.silver.*`.
- Iceberg REST : `http://localhost:8181`, MinIO : `http://localhost:9000`
  (console `http://localhost:9001`), Dagster : `http://localhost:3000`.

Commandes utiles :

```bash
make logs                                   # logs de tous les services
make evidence                               # rafraîchit docs/evidence/local-metrics.json et local-evidence.json
make time-travel                            # features churn via Iceberg Time Travel
make dbt-build                              # dbt snapshot + run + test (local)
make optimize                               # binpack Bronze/Silver
make expire                                 # expiry des snapshots (retain 5)
make replay                                 # replay complet Bronze -> Silver (idempotence)
make gold-queries                           # exemple de requête SQL via Spark
make test                                   # tests unitaires Python + syntaxe shell
```

Validation locale attendue :
- `dbt snapshot` : 1 snapshot PASS.
- `dbt run` : 12 modèles PASS (5 staging, 7 marts).
- `dbt test` : 41 PASS, 0 WARN/ERROR.
- `local-evidence.json` : compteurs Silver == PostgreSQL (hors quarantaine),
  0 doublon de PK, sommes factures/paiements cohérentes.

## 3. Scénarios chaos

Tous les scripts pilotent la stack locale et écrivent leurs preuves dans
`docs/evidence/chaos-0N.json`.

```bash
make chaos        # ou ./chaos/run_all.sh : scénarios 01 -> 05 séquentiellement
make chaos-01     # crash Kafka Connect 40 s + catch-up (timeout 240 s)
make chaos-02     # ALTER TABLE promo_code + doublons + événements tardifs + dbt
make chaos-03     # 25 poison pills -> quarantaine, pipeline toujours vivant
make chaos-04     # suppression RGPD de 3 clients -> tombstones, Silver/Gold nettoyés
make chaos-05     # replay Bronze idempotent + binpack + expiry
```

Règles d'exécution :
- Ne pas lancer deux scénarios en parallèle (le générateur est gelé/dégelé et les
  baselines sont comparées à PostgreSQL).
- `chaos/01_connect_crash.sh` attend la convergence du watcher
  (`src/maintenance/catchup_watch.py`) sur les compteurs PostgreSQL attendus.
  Le cache de métadonnées Iceberg REST est désactivé dans `build_spark()` pour éviter
  des lectures périmées pendant les sessions Spark longues.
- Les scripts peuvent être rejoués individuellement ; ils écrasent leurs propres
  fichiers de preuve (les fichiers auxiliaires `chaos0N-*.json` sont recréés).

## 4. Cible AWS

### 4.1 Provisionnement

```bash
export AWS_PROFILE=terraform-admin
export AWS_REGION=eu-west-3

cd terraform/01-foundation
terraform init
terraform apply -auto-approve

cd ../02-runtime
terraform init
terraform apply -auto-approve \
  -var "admin_cidr=$(curl -s https://ifconfig.me)/32"
```

Ressources créées :
- `01-foundation` : buckets `atlas-billing-cdc-948897434581-{raw,lakehouse,athena-results,scripts}`,
  bases Glue `atlas_bronze/atlas_silver/atlas_gold`, rôles IAM ;
- `02-runtime` : RDS `atlas-billing-cdc-source`, instance DMS
  `atlas-billing-cdc-dms` (`dms.t3.large`, engine `3.6.1`), task
  `atlas-billing-cdc-cdc` (`start_replication_task=false`), jobs Glue
  `atlas-billing-cdc-bronze`/`-silver`, workgroup Athena `atlas-billing-wg`, ECR
  `atlas-billing-cdc-dbt`, ECS cluster/task definition, Step Functions
  `atlas-billing-cdc-pipeline`, scheduler `atlas-billing-cdc-hourly` désactivé.

### 4.2 Seed RDS et lancement DMS

1. Récupérer le mot de passe :
   ```bash
   terraform -chdir=terraform/02-runtime output -raw rds_password
   ```
2. Seeder le schéma (depuis une machine autorisée par `admin_cidr`, ou depuis un
   conteneur ECS Fargate dans le VPC si le réseau local est instable) :
   ```bash
   psql "host=$(terraform -chdir=terraform/02-runtime output -raw rds_endpoint) \
     port=5432 dbname=atlas user=atlas sslmode=require" \
     -f configs/postgres/init_aws.sql
   ```
   **Important** : `init_aws.sql` utilise des `varchar(n)` bornés pour toutes les
   colonnes chaîne. DMS avec `SupportLobs=false` considère `text` comme un LOB et
   omet ces colonnes des Parquet. Si des tables existaient déjà en `text`, les
   convertir :
   ```sql
   ALTER TABLE customers
     ALTER COLUMN customer_id TYPE varchar(64),
     ALTER COLUMN email_hash TYPE varchar(128),
     ALTER COLUMN country TYPE varchar(8),
     ALTER COLUMN segment TYPE varchar(32);
   -- idem pour plans, subscriptions, invoices, payments (voir configs/postgres/init_aws.sql)
   ```
   Charger ensuite les données métier (dataset local exporté en CSV avec `\copy`,
   sans la colonne évolutive `promo_code`). Vider `s3://<raw>/cdc/` avant un
   `reload-target` pour ne pas mélanger d'anciens Parquet incomplets.
3. Vérifier la connectivité DMS :
   ```bash
   aws dms test-connection --replication-instance-arn "$(cat /tmp/atlas_dms_ri)" \
     --endpoint-arn "$(aws dms describe-endpoints --query 'Endpoints[?EndpointIdentifier==`atlas-billing-cdc-source`].EndpointArn' --output text)"
   ```
4. Démarrer la task en full-load-and-cdc (ou reload) :
   ```bash
   aws dms start-replication-task \
     --replication-task-arn "$(cat /tmp/atlas_dms_task)" \
     --start-replication-task-type reload-target
   ```
5. Surveiller :
   ```bash
   aws dms describe-replication-tasks --filters Name=replication-task-arn,Values="$(cat /tmp/atlas_dms_task)" \
     --query 'ReplicationTasks[].[Status,ReplicationTaskStats.FullLoadProgressPercent,ReplicationTaskStats.TablesLoaded,ReplicationTaskStats.TablesErrored,LastFailureMessage]'
   aws s3 ls s3://atlas-billing-cdc-948897434581-raw/cdc/ --recursive
   ```
   Régler la cause des échecs mémoire DMS (`Replication task out of memory`) :
   instance `dms.t3.large`, `SupportLobs=false`, `MaxFullLoadSubTasks=1`,
   `max_file_size=65536`, moteur `3.6.1`.

### 4.3 Glue Bronze / Silver et dbt Athena

```bash
aws glue start-job-run --job-name atlas-billing-cdc-bronze
aws glue start-job-run --job-name atlas-billing-cdc-silver
# ou orchestré :
aws stepfunctions start-execution \
  --state-machine-arn "$(terraform -chdir=terraform/02-runtime output -raw state_machine_arn)"
```

- Vérifier les tables Iceberg dans Glue Catalog (`atlas_bronze.cdc_events`,
  `atlas_silver.{plans,customers,subscriptions,invoices,payments,quarantine_events,cdc_tombstones}`).
- Comparer les compteurs Athena/Silver aux compteurs RDS.
- Requêtes Athena (workgroup `atlas-billing-wg`, résultats dans
  `s3://atlas-billing-cdc-948897434581-athena-results/athena/`) :
  ```sql
  SELECT count(*) FROM atlas_silver.customers;
  SELECT count(*) FROM atlas_bronze.cdc_events;
  ```
- Construire et pousser l'image dbt-athena :
  ```bash
  aws ecr get-login-password --region eu-west-3 | \
    docker login --username AWS --password-stdin 948897434581.dkr.ecr.eu-west-3.amazonaws.com
  docker build -f docker/aws_dbt/Dockerfile -t atlas-billing-dbt-aws:local .
  docker tag atlas-billing-dbt-aws:local 948897434581.dkr.ecr.eu-west-3.amazonaws.com/atlas-billing-cdc-dbt:latest
  docker push 948897434581.dkr.ecr.eu-west-3.amazonaws.com/atlas-billing-cdc-dbt:latest
  ```
  Le build réessaie le téléchargement PyPI (`--retries 10 --timeout 180`) car le réseau
  peut être lent. L'entrypoint exécute `dbt snapshot`, `dbt run`, `dbt test` sur la cible
  `aws` (`dbt-athena`, base `AwsDataCatalog`, schéma `atlas_gold`, silver `atlas_silver`).
- Lancer la task ECS Fargate manuellement (ou via Step Functions) avec le réseau du
  cluster (`subnet_ids` par défaut, SG ECS, IP publique activée).
- Résultat validé de bout en bout via `aws stepfunctions start-execution` :
  Glue Bronze → Glue Silver → ECS Fargate dbt-athena (`snapshot` PASS=1,
  `run` PASS=12, `test` PASS=41), Gold Iceberg dans `atlas_gold`, sommes
  factures/paiements égales à RDS (`33 050 982 800` centimes). Preuve :
  `docs/evidence/aws-validation.json` et `docs/evidence/aws-dbt-athena.log`.

### 4.4 Diagnostic et correctifs connus

- **DMS OOM** : l'instance `dms.t3.medium` + LOB actifs déclenchait
  `FATAL_ERROR Replication task out of memory` en 3.5.4 ; passer à `dms.t3.large`,
  moteur `3.6.1`, `SupportLobs=false`, `MaxFullLoadSubTasks=1`. Corollaire :
  borner toutes les colonnes texte en `varchar(n)` côté RDS (sinon DMS les omet
  silencieusement des Parquet).
- **Glue Bronze `identical source_ts_ms`** : le full load DMS estampille toutes
  les lignes avec le même timestamp ; `aws_glue_cdc.py` encode l'index de ligne
  déterministe sur 100 000 par ms (`lsn = ts_ms * 100000 + idx`).
- **Athena `Unsupported Hive type: timestamp(6) with time zone`** : les tables
  Silver Iceberg exposent des `timestamptz` ; les marts et le snapshot dbt sont
  configurés `table_type: iceberg` pour Athena (voir `dbt_project.yml` et
  `snapshots/dim_subscription_scd2.sql`).
- **ECS dbt `PERMISSION_DENIED s3:GetObject` sur Silver** : le rôle
  `atlas-billing-cdc-ecs-task-role` doit pouvoir lire
  `s3://…-lakehouse/warehouse/*` (statement `ReadSourceIcebergTables` dans
  `terraform/01-foundation/main.tf`), en plus de `lakehouse/dbt/*` en écriture.
- **RDS ingress** : toujours utiliser les ressources `aws_security_group_rule`
  standalone (`rds_from_admin`, `rds_from_dms`) ; un bloc `ingress` inline effacerait
  les règles ajoutées hors Terraform.
- **dbt snapshot Spark** : si `create or replace view ...__dbt_tmp` renvoie
  `VIEW_NOT_FOUND`, vérifier la présence de
  `dbt_project/macros/spark_build_snapshot_staging_table.sql` (temporary view).
- **JVM SIGSEGV dbt-spark** : le conteneur `dbt` force
  `--conf spark.sql.codegen.factoryMode=NO_CODEGEN --conf spark.sql.codegen.wholeStage=false`.
- **Cache Iceberg REST** : si un watcher/une session longue lit des snapshots périmés,
  vérifier `spark.sql.catalog.<catalog>.cache-enabled=false` dans `build_spark()`.

## 5. Destruction complète des ressources AWS

Objectif : zéro ressource du projet facturée.

```bash
# 1. Arrêter la task DMS si elle tourne, supprimer ses ressources runtime via Terraform
terraform -chdir=terraform/02-runtime destroy -auto-approve \
  -var "admin_cidr=$(curl -s https://ifconfig.me)/32"
# 2. Supprimer la fondation (buckets vidés automatiquement car force_destroy=true)
terraform -chdir=terraform/01-foundation destroy -auto-approve
```

Vérifications manuelles AWS CLI (doivent toutes être vides) :

```bash
aws s3 ls | grep atlas-billing-cdc || true
aws glue get-databases --query 'DatabaseList[?starts_with(Name,`atlas_`)]' --output text
aws glue get-jobs --query 'Jobs[?starts_with(Name,`atlas-billing-cdc`)]' --output text
aws rds describe-db-instances --query 'DBInstances[?DBInstanceIdentifier==`atlas-billing-cdc-source`]' --output text
aws dms describe-replication-instances --query 'ReplicationInstances[?ReplicationInstanceIdentifier==`atlas-billing-cdc-dms`]' --output text
aws dms describe-replication-tasks --query 'ReplicationTasks[?starts_with(ReplicationTaskIdentifier,`atlas-billing-cdc`)]' --output text
aws ecs describe-clusters --clusters atlas-billing-cdc-dbt --query 'clusters[].status' --output text
aws ecr describe-repositories --query 'repositories[?starts_with(repositoryName,`atlas-billing-cdc`)]' --output text
aws stepfunctions list-state-machines --query 'stateMachines[?starts_with(name,`atlas-billing-cdc`)]' --output text
aws scheduler list-schedules --query 'Schedules[?starts_with(Name,`atlas-billing-cdc`)]' --output text
aws athena list-work-groups --query 'WorkGroups[?Name==`atlas-billing-wg`]' --output text
aws logs describe-log-groups --query 'logGroups[?starts_with(logGroupName,`/ecs/atlas-billing-cdc`) || starts_with(logGroupName,`dms-tasks-atlas-billing-cdc`)].logGroupName' --output text
aws iam list-roles --query 'Roles[?starts_with(RoleName,`atlas-billing-cdc`) || RoleName==`dms-vpc-role` || RoleName==`dms-cloudwatch-logs-role`].RoleName' --output text
```

Nettoyer les résiduels éventuels puis mettre à jour
`docs/evidence/aws-cleanup.json`. Cas rencontrés en pratique :

- **`DeleteWorkGroup` → `WorkGroup atlas-billing-wg is not empty`** : supprimer le
  workgroup avec
  `aws athena delete-work-group --work-group atlas-billing-wg --recursive-delete-option`
  puis relancer `terraform destroy` sur `02-runtime` (le state se resynchronise).
- **Bases Glue non vides** : supprimer les tables (`aws glue delete-table`) avant
  `terraform destroy` sur `01-foundation`.
- **Règle EventBridge managée**
  `StepFunctionsGetEventsForECSTaskRule` (créée par `ecs:runTask.sync`) :
  `aws events remove-targets --rule StepFunctionsGetEventsForECSTaskRule \
  --ids StepFunctionsGetEventsForECSTaskRule-Id --force` puis
  `aws events delete-rule --name StepFunctionsGetEventsForECSTaskRule --force`.
- **Log groups hors Terraform** : `dms-tasks-atlas-billing-cdc-dms`,
  `/aws-glue/jobs/output`, `/aws-glue/jobs/error`, `/aws-glue/jobs/logs-v2`
  (à supprimer via `aws logs delete-log-group`). Le log group
  `/ecs/atlas-billing-cdc-dbt` est détruit par Terraform.
- **Rôles DMS account-level** `dms-vpc-role` / `dms-cloudwatch-logs-role` :
  créés et détruits par `02-runtime` ; vérifier leur absence.
- Vérifier enfin que les budgets/IAM/buckets préexistants hors projet n'ont pas été
  modifiés.

Résultat final du projet (2026-12-28) : les 27 familles de ressources vérifiées
retournent des listes vides, `all_project_resources_removed=true` dans
`docs/evidence/aws-cleanup.json`.

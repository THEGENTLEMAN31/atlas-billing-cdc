<div align="center">

# Atlas Billing CDC

**Pipeline Change Data Capture temps réel d'une plateforme SaaS de facturation**  
PostgreSQL → Debezium/Kafka → Spark Structured Streaming → Apache Iceberg → dbt (Gold, SCD2, MRR)  
avec une stack locale 100 % Docker Compose, une cible AWS serverless Terraform et 5 scénarios chaos chiffrés.

[![Local](https://img.shields.io/badge/local-Docker%20Compose-2496ED?logo=docker&logoColor=white)](#démarrage-rapide-local)
[![Tests](https://img.shields.io/badge/tests-13%2F13%20PASS-2EA043)](#qualité-tests-et-chaos)
[![dbt](https://img.shields.io/badge/dbt-41%20tests%20PASS-FF694B)](#qualité-tests-et-chaos)
[![Chaos](https://img.shields.io/badge/chaos-5%2F5%20PASS-EA580C)](#qualité-tests-et-chaos)
[![AWS](https://img.shields.io/badge/AWS-valid%C3%A9%20de%20bout%20en%20bout-FF9900)](#cible-aws-serverless)
[![Cleanup](https://img.shields.io/badge/AWS%20cleanup-0%20ressource-2EA043)](#nettoyage-aws)

[Architecture](#architecture) · [Démo](#démo) · [Démarrage rapide](#démarrage-rapide-local) · [Chaos](#qualité-tests-et-chaos) · [AWS](#cible-aws-serverless) · [Documentation](#documentation-et-preuves)

</div>

---

## En bref

**Atlas Billing CDC** montre comment construire un lakehouse fiable à partir d'une base OLTP
PostgreSQL : chaque changement est capturé, archivé, validé, dédupliqué et transformé en
modèles métier (dimensions, faits, SCD2, MRR) sans perdre les événements tardifs, les
doublons, les rejets ou les demandes d'effacement RGPD.

- **Stack locale reproductible en une commande** : PostgreSQL 16, Kafka KRaft, Debezium,
  MinIO + Iceberg REST, Spark Structured Streaming, dbt-spark, Dagster.
- **Garanties testées, pas seulement documentées** : 5 scénarios chaos exécutés, 13 tests
  unitaires, 41 tests dbt, replay Bronze → Silver idempotent.
- **Cible AWS validée de bout en bout** : RDS → DMS → S3 → Glue Iceberg → Athena →
  ECS Fargate dbt-athena, orchestrée par Step Functions (exécution `SUCCEEDED` en 589 s).
- **Nettoyage complet** : toutes les ressources AWS du projet ont été détruites et
  vérifiées par AWS CLI (`all_project_resources_removed=true`).

<p align="center">
  <img src="docs/assets/reference-postgres-to-iceberg.jpg" alt="Schéma de référence : PostgreSQL vers Apache Iceberg, modes de défaillance et couches Bronze/Silver/Gold" width="720">
  <br>
  <em>Schéma de référence : parcours PostgreSQL → Debezium → Kafka → Spark → Iceberg, modes de défaillance et couches médallion. Chacun de ces modes de défaillance est couvert par un scénario chaos du dépôt.</em>
</p>

## Démo

https://github.com/user-attachments/assets/22dda269-93f3-497a-a9af-f92f5aecd379

*Vue d'ensemble animée du flux CDC : PostgreSQL → Debezium → Kafka → Spark → Bronze / Silver → quarantaine → dbt / Gold. Illustration générée ; les schémas de référence exacts sont dans la section [Architecture](#architecture).*

## Résultats vérifiés

| Volet | Résultat | Preuve |
|---|---|---|
| Pipeline local | 107 022 événements Bronze ; Silver aligné sur PostgreSQL (4 plans, 5 279 customers, 5 282 subscriptions, 18 337 invoices, 18 280 payments) ; 50 quarantaines motivées ; 3 tombstones RGPD | [local-evidence.json](docs/evidence/local-evidence.json) |
| Qualité locale | `make test` : 13/13 tests + syntaxe shell ; dbt : 41 tests PASS ; 5/5 chaos PASS ; Dagster `1.13.35` opérationnel | [chaos-results.md](docs/chaos-results.md) |
| AWS de bout en bout | DMS full load 100 % (5/5 tables) ; Glue Bronze 119 s, Silver 135 s ; Step Functions `SUCCEEDED` en 589 s ; dbt `snapshot` 1/1, `run` 12/12, `test` 41/41 | [aws-validation.json](docs/evidence/aws-validation.json) |
| Cohérence financière | Sommes factures et paiements = **33 050 982 800 centimes** côté RDS, Silver et Gold | [aws-validation.json](docs/evidence/aws-validation.json) |
| Nettoyage AWS | 27 familles de ressources vérifiées vides ; budgets préexistants intacts | [aws-cleanup.json](docs/evidence/aws-cleanup.json) |

## Architecture

Le même modèle de données et les mêmes règles métier sont déclinés en deux environnements :
une stack locale complète pour développer et éprouver le pipeline, et une cible AWS
serverless pour valider le déploiement managé.

### Stack locale (Docker Compose)

<p align="center">
  <img src="docs/diagrams/local-architecture.svg" alt="Architecture locale Docker Compose : PostgreSQL, Debezium, Kafka, Spark, MinIO, Iceberg, dbt et Dagster" width="100%">
</p>

- **Capture et streaming** : le générateur SaaS écrit dans PostgreSQL 16 ; Debezium capture le
  WAL via une publication explicite et publie dans Kafka KRaft (`saas.public.*`) ; deux jobs
  Spark Structured Streaming indépendants alimentent Bronze et Silver avec leurs propres
  checkpoints.
- **Lakehouse** : MinIO + Iceberg REST Catalog, tables Iceberg v2 partitionnées par jour ;
  Bronze conserve l'archive brute, Silver l'état courant validé, Gold les modèles dbt.
- **Batch et orchestration** : dbt-spark construit les modèles Gold et le snapshot SCD2 ;
  Dagster déclenche les jobs batch (Gold, ML, maintenance) pendant que le streaming tourne
  en continu.

### Du WAL PostgreSQL aux données Gold

<p align="center">
  <img src="docs/diagrams/medallion-flow.svg" alt="Flux médallion : Bronze archive brute, Silver état courant validé, Gold modèles dbt, ML sans fuite" width="82%">
</p>

| Couche | Table(s) principale(s) | Responsabilités |
|---|---|---|
| **Bronze** | `local.bronze.cdc_events` | Archive immuable des enveloppes Debezium (Iceberg v2, partition par jour) ; doublons et poison pills conservés ; source de vérité pour le replay et l'audit |
| **Silver** | `local.silver.*`, `quarantine_events`, `cdc_tombstones` | Validation typée, quarantaine motivée, déduplication par PK et ordre `(source_ts_ms, lsn)`, `MERGE INTO`, tombstones RGPD, évolution de schéma par `ALTER TABLE ADD COLUMNS` |
| **Gold** | 8 tables dbt : `dim_plan`, `dim_customer`, `dim_subscription_current`, `dim_subscription_scd2`, `fct_invoices`, `fct_payments`, `mart_mrr_daily`, `mart_mrr_movements` | Modèles métier, SCD2, MRR quotidien et mouvements de revenu ; 41 tests dbt |
| **ML** | `local.gold.ml_churn_features` | Features sans fuite construites par Iceberg Time Travel (features au snapshot `s0`, label churn à `J0`) |

<p align="center">
  <img src="docs/assets/iceberg-metadata-layers.png" alt="Hiérarchie des métadonnées Iceberg : catalog, metadata files, manifest lists, manifests et data files" width="310">
  <br>
  <em>Sous le capot Iceberg : catalog → metadata file (s0, s1) → manifest lists → manifests → data files. Cette structure rend possibles les snapshots atomiques, le Time Travel, la compaction et l'expiration.</em>
</p>

**Invariants clés**

- **Une seule ligne courante par clé primaire** : déduplication par `(source_ts_ms, lsn)` et
  `MERGE INTO` ; un événement tardif ne fait jamais régresser l'état.
- **Rejets non bloquants** : chaque événement invalide part en quarantaine avec une raison
  normalisée (`invalid_json`, `missing_primary_key`, `negative_amount:*`, `invalid_enum:*`,
  `invalid_value:*`), sans arrêter le pipeline.
- **Effacement RGPD** : `op=d` est journalisé dans `cdc_tombstones`, la ligne Silver est
  supprimée physiquement et dbt la retire de `dim_customer` ; les faits historiques restent
  conservés.
- **Replay idempotent** : rejouer Bronze vers Silver avec le même chemin de code produit un
  état identique, y compris la quarantaine.
- **Maintenance maîtrisée** : binpack Iceberg (`optimize`) et expiration des snapshots
  (`expire`) limitent les petits fichiers sans casser les lecteurs.

### Cible AWS serverless

<p align="center">
  <img src="docs/diagrams/aws-architecture.svg" alt="Cible AWS : RDS, DMS, S3 raw, Glue Bronze/Silver, Athena, ECS Fargate dbt-athena, Gold Iceberg, Step Functions, scheduler désactivé" width="100%">
</p>

- **Ingestion** : RDS PostgreSQL 16 (réplication logique) → DMS `full-load-and-cdc`
  (`dms.t3.large`, moteur `3.6.1`, `SupportLobs=false`) → Parquet dans S3 raw.
- **Lakehouse** : Glue 5.0 Bronze puis Silver écrivent des tables Iceberg dans le Glue Data
  Catalog (`atlas_bronze`, `atlas_silver`, `atlas_gold`).
- **Analytics** : dbt-athena tourne sur ECS Fargate à partir d'une image ECR dédiée et écrit
  les tables Gold en Iceberg dans `atlas_gold`.
- **Orchestration** : Step Functions `atlas-billing-cdc-pipeline` enchaîne Glue Bronze →
  Glue Silver → ECS dbt-athena ; EventBridge Scheduler est créé **désactivé**.

<p align="center">
  <img src="docs/diagrams/aws-run-sequence.svg" alt="Séquence d'exécution Step Functions validée : Glue Bronze 119 s, Glue Silver 135 s, ECS dbt-athena, total 589 s" width="92%">
</p>

**Adaptation des schémas de référence AWS** — les deux schémas ci-dessous sont des
références d'architecture ; le dépôt en retient les principes sans reprendre toute la
complexité :

| Orchestration serverless (référence) | Streaming CDC AWS (référence) |
|---|---|
| ![Orchestration serverless de référence](docs/assets/reference-serverless-orchestration.png) | ![Streaming CDC AWS de référence](docs/assets/reference-aws-streaming.png) |
| Principe repris : Step Functions + tâche conteneur éphémère + déclenchement événementiel. Dans le dépôt : un seul compte AWS, pas de DynamoDB, et ECS Fargate exécute dbt-athena. | Principe repris : capture CDC → stockage S3 → tables Iceberg. Dans le dépôt : pas de MSK/Flink, mais DMS + Glue, plus simple à exploiter et à détruire. |

## Démarrage rapide local

**Prérequis** : Docker Engine avec Compose v2, `make`, `bash`, `curl` ; prévoir de l'espace
pour les images et volumes Docker (Spark, Kafka, dbt, Dagster). Une machine avec ~8 Go de
RAM disponible est confortable.

```bash
git clone https://github.com/THEGENTLEMAN31/atlas-billing-cdc.git
cd atlas-billing-cdc

make env          # crée .env depuis .env.example si absent
make up           # build + démarre la stack + attend que les services soient prêts
make status       # conteneurs, connecteur Debezium, topics, compteurs PostgreSQL, Dagster
```

| Service | Accès local | Usage |
|---|---|---|
| PostgreSQL 16 | `localhost:5432` | Base OLTP `atlas` (schéma `configs/postgres/init.sql`) |
| Kafka KRaft | `localhost:29092` | Topics CDC `saas.public.*` |
| Kafka Connect (Debezium) | `localhost:8083` | Connecteur PostgreSQL |
| MinIO | API `localhost:9000`, console `localhost:9001` | Stockage objet compatible S3 |
| Iceberg REST | `localhost:8181` | Catalogue Iceberg local |
| Dagster | http://localhost:3000 | Webserver et daemon d'orchestration batch |

Vérifier le pipeline et produire les preuves locales :

```bash
make dbt-build     # dbt snapshot + run + test dans le conteneur dbt
make evidence      # docs/evidence/local-metrics.json + local-evidence.json
make time-travel   # features churn via Iceberg Time Travel
make status        # état de la stack et compteurs
```

Arrêt : `make down` conserve les volumes et les données ; `make clean` supprime les volumes.

### Commandes utiles

| Commande | Effet |
|---|---|
| `make help` | Liste toutes les cibles disponibles |
| `make up` / `make down` / `make clean` | Démarrer / arrêter / réinitialiser la stack locale |
| `make status` | État des conteneurs, connecteur Debezium, topics et compteurs |
| `make dbt-build` | `dbt snapshot`, `dbt run`, `dbt test` en local |
| `make evidence` | Rafraîchit les métriques et preuves locales JSON |
| `make time-travel` | Construit `ml_churn_features` sans fuite temporelle |
| `make optimize` / `make expire` | Compaction binpack / expiration des snapshots Iceberg |
| `make replay` | Replay Bronze → Silver avec contrôle d'idempotence |
| `make test` | Tests unitaires Python + vérification syntaxe shell |
| `make chaos` | Lance les 5 scénarios chaos (~10 min) et écrit les preuves JSON |
| `make chaos-01` … `chaos-05` | Lance un scénario chaos précis |
| `make gold-queries` | Exemples de requêtes Gold compatibles Athena via Spark |

## Qualité, tests et chaos

Cinq scénarios ont été exécutés sur la stack locale le 2026-12-27 ; chaque script compare
Silver à PostgreSQL par l'intermédiaire de `src/maintenance/chaos_checks.py` et échoue si
les invariants ne tiennent pas. Détails et preuves : [docs/chaos-results.md](docs/chaos-results.md)
et `docs/evidence/chaos-0N.json`.

| # | Scénario | Résultat clé | Statut |
|---|---|---|---|
| 01 | Crash Kafka Connect / Debezium 40 s + catch-up | 172 événements rattrapés, WAL 69 792 octets, convergence Silver en **14,24 s** | PASS |
| 02 | DDL en ligne + 25 doublons + 15 événements tardifs | 50 doublons conservés en Bronze, 0 en Silver ; `promo_code` exposé dans Silver et Gold ; dbt 41/41 | PASS |
| 03 | 25 poison pills | +25 quarantaines ventilées par raison, Silver inchangé, pipeline toujours actif | PASS |
| 04 | Effacement RGPD (3 clients) | tombstones `op=d` ; Silver et `dim_customer` nettoyés ; historique et MRR préservés | PASS |
| 05 | Replay Bronze + maintenance Iceberg | 13 680 événements rejoués, état **identique** ; binpack 8 tables, expiration 1 786 fichiers | PASS |

- **Tests unitaires** : `tests/test_cdc_validation.py` — validation d'enveloppes, quarantaine,
  déduplication, tombstones, ordre métier ; `make test` vérifie aussi la syntaxe des scripts
  shell (13 tests PASS).
- **Tests dbt** : 41 tests (`not_null`, `unique`, `accepted_values`, `relationships` et 3 tests
  singuliers sur le MRR et les paiements).
- **Preuves chaînées** : les scénarios écrivent des JSON avant/après dans `docs/evidence/`,
  relisibles et comparables.

## Cible AWS serverless

### Déployer

```bash
cd terraform/01-foundation
terraform init && terraform apply -auto-approve

cd ../02-runtime
terraform init
terraform apply -auto-approve -var "admin_cidr=$(curl -s https://ifconfig.me)/32"
```

Terraform crée l'infrastructure (buckets S3, Glue Catalog, IAM, RDS, DMS, jobs Glue,
workgroup Athena, ECR, ECS Fargate, Step Functions, scheduler désactivé) mais **ne pousse
pas encore l'image dbt-athena, ne seed pas RDS et ne démarre pas DMS**. Le runbook décrit
ces étapes manuelles (build/push ECR, chargement de `configs/postgres/init_aws.sql` et des
données, `start-replication-task`, `start-execution`) :

➡️ **[docs/runbook.md](docs/runbook.md)** — sections 4.1 à 4.4.

### Validation obtenue

- **DMS** : full load 100 %, 5/5 tables, 0 erreur ; colonnes texte vérifiées dans les
  Parquet S3 (colonnes RDS bornées en `varchar(n)` car `text` est traité comme LOB et omis
  silencieusement quand `SupportLobs=false`).
- **Glue** : Bronze `SUCCEEDED` en 119 s, Silver `SUCCEEDED` en 135 s ; Athena expose
  47 203 événements Bronze et les compteurs Silver attendus (0 quarantaine).
- **dbt-athena via Step Functions + ECS Fargate** : exécution
  `5237bee9…` `SUCCEEDED` en **589 s** — `snapshot` PASS=1 (5 278 lignes), `run` PASS=12,
  `test` PASS=41 ; Gold en Iceberg dans `atlas_gold`.
- **Cohérence** : `fct_invoices` = `fct_payments` = `33 050 982 800` centimes, identique à RDS.

Preuves : [aws-validation.json](docs/evidence/aws-validation.json),
[aws-dbt-athena.log](docs/evidence/aws-dbt-athena.log).

### Nettoyage AWS

```bash
cd terraform/02-runtime
terraform destroy -auto-approve -var "admin_cidr=$(curl -s https://ifconfig.me)/32"

cd ../01-foundation
terraform destroy -auto-approve
```

La destruction complète a été exécutée et vérifiée : workgroup Athena supprimé avec
`--recursive-delete-option`, 21 tables Glue supprimées avant `01-foundation`, règle
EventBridge managée `StepFunctionsGetEventsForECSTaskRule` et log groups Glue/DMS nettoyés.
Les **27 familles de ressources** contrôlées par AWS CLI sont vides ; les budgets
préexistants n'ont pas été touchés. Preuve :
[aws-cleanup.json](docs/evidence/aws-cleanup.json).

## Modèle de données

**OLTP (PostgreSQL, 5 tables)** : `plans` ← `subscriptions` → `customers` ;
`subscriptions` → `invoices` → `payments`. Identifiants préfixés (`cus_`, `sub_`, `inv_`,
`pay_`), montants en centimes, horodatages `timestamptz`.

**Silver (état courant)** : `plans`, `customers`, `subscriptions`, `invoices`, `payments`,
plus `quarantine_events` et `cdc_tombstones`.

**Gold (dbt, 8 tables)** :

| Table | Rôle |
|---|---|
| `dim_plan`, `dim_customer` | Dimensions produit et client |
| `dim_subscription_current` | État courant des souscriptions |
| `dim_subscription_scd2` | Historique SCD2 des souscriptions (`dbt_valid_from/to`) |
| `fct_invoices`, `fct_payments` | Faits facturation et paiements |
| `mart_mrr_daily`, `mart_mrr_movements` | MRR quotidien (actif / past-due) et mouvements |

Schéma exécutable : [configs/postgres/init.sql](configs/postgres/init.sql) (local) et
[configs/postgres/init_aws.sql](configs/postgres/init_aws.sql) (RDS).

## Structure du dépôt

```text
chaos/                  5 scénarios chaos + bibliothèque + run_all.sh
configs/postgres/       init.sql (local, Debezium) et init_aws.sql (RDS)
configs/debezium/       connecteur PostgreSQL Debezium
dbt_project/            staging, marts, snapshot SCD2, 41 tests, macros Spark/Iceberg
docker/                 images generator, spark/dbt, dagster, aws_dbt (dbt-athena)
docs/
  architecture.md       architecture détaillée et garanties
  runbook.md            exploitation locale, AWS, diagnostic et destruction
  decisions.md          18 décisions d'architecture (ADR condensés)
  chaos-results.md      résultats chiffrés des 5 chaos
  progress-log.md       journal de progression du projet
  assets/               schémas de référence fournis
  diagrams/             sources D2 + SVG générés (les 4 diagrammes du README)
  evidence/             preuves JSON et logs (local, chaos, AWS, cleanup)
orchestration/          application Dagster (assets, jobs, schedules)
scripts/                status.sh, wait_ready.sh, register_connector.py
src/                    generator, streaming/cdc_streaming.py, maintenance/*
terraform/              01-foundation et 02-runtime (RDS, DMS, Glue, Athena, ECS, SFN)
tests/                  tests unitaires de validation CDC
```

## Décisions d'architecture

Les 18 décisions et leurs incidents sont détaillés dans
[docs/decisions.md](docs/decisions.md). Les plus structurantes :

- **D3 — Deux jobs de streaming indépendants** : Bronze archive les enveloppes brutes,
  Silver applique la logique métier ; le replay ne dépend pas de la rétention Kafka.
- **D4 — Ordre métier `(source_ts_ms, lsn)`** : déduplication et tombstones explicites pour
  un état courant déterministe.
- **D7 — AWS sans Kafka managé** : DMS → S3 Parquet → Glue Iceberg plutôt que MSK, pour
  rester serverless, simple à détruire et peu coûteux.
- **D9 — Terraform en deux couches** : `01-foundation` (S3, Glue, IAM) et `02-runtime`
  (RDS, DMS, Glue jobs, Athena, ECR/ECS, Step Functions), state local.
- **D15/D18 — Correctifs DMS** : colonnes texte RDS bornées en `varchar(n)` et LSN
  synthétique élargi (`ts_ms * 100000 + idx`) pour le full load.
- **D16/D17 — Athena et ECS** : tables Gold en `table_type: iceberg` et droit de lecture
  ECS sur les métadonnées Iceberg Silver.

## Régénérer les diagrammes

Les diagrammes du README sont écrits en D2 (sources dans `docs/diagrams/`) :

```bash
d2 --layout tala --theme 0 --pad 60 docs/diagrams/local-architecture.d2 docs/diagrams/local-architecture.svg
d2 --layout tala --theme 0 --pad 60 docs/diagrams/medallion-flow.d2 docs/diagrams/medallion-flow.svg
d2 --theme 0 --pad 60 docs/diagrams/aws-architecture.d2 docs/diagrams/aws-architecture.svg
d2 --theme 0 --pad 40 docs/diagrams/aws-run-sequence.d2 docs/diagrams/aws-run-sequence.svg
```

## Documentation et preuves

| Document | Contenu |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Architecture détaillée, garanties et compromis |
| [docs/runbook.md](docs/runbook.md) | Runbook local, AWS, diagnostic et destruction |
| [docs/decisions.md](docs/decisions.md) | 18 décisions d'architecture et incidents associés |
| [docs/chaos-results.md](docs/chaos-results.md) | Résultats chiffrés des 5 scénarios chaos |
| [docs/progress-log.md](docs/progress-log.md) | Journal de progression, validation AWS et nettoyage |
| [docs/evidence/](docs/evidence/) | Preuves JSON/logs : local, chaos, AWS, cleanup |

## Sécurité et limites

- **Secrets** : `.env` est ignoré, `.env.example` sert de modèle ; aucun state Terraform ni
  secret n'est commité ; le mot de passe RDS est généré par Terraform (`random_password`).
- **AWS** : buckets privés (SSE-S3, accès public bloqué), IAM dédié par service, scheduler
  désactivé par défaut, zéro ressource projet restante après nettoyage.
- **Limites assumées** : jeu de données de démonstration (pas un benchmark de montée en
  charge), state Terraform local, seed RDS / push ECR / démarrage DMS encore manuels, et pas
  de pipeline CI GitHub Actions pour l'instant.

# Résultats des scénarios chaos (stack locale)

Tous les scénarios ont été exécutés sur la stack Docker Compose locale le
2026-12-27 (UTC), preuves JSON dans `docs/evidence/chaos-0N.json`.
Chaque script compare Silver à PostgreSQL par l'intermédiaire de
`src/maintenance/chaos_checks.py` et échoue si les invariants ne tiennent pas.

| # | Scénario | Fichier preuve | Statut |
|---|---|---|---|
| 01 | Crash Kafka Connect/Debezium 40 s + catch-up | `docs/evidence/chaos-01.json` | PASS |
| 02 | Évolution de schéma + doublons + événements tardifs | `docs/evidence/chaos-02.json` | PASS |
| 03 | 25 poison pills → quarantaine | `docs/evidence/chaos-03.json` | PASS |
| 04 | Effacement RGPD (`op=d`) → tombstones | `docs/evidence/chaos-04.json` | PASS |
| 05 | Replay Bronze idempotent + maintenance Iceberg | `docs/evidence/chaos-05.json` | PASS |

## 01 — Crash Kafka Connect / catch-up

- Panne : Kafka Connect arrêté pendant 40 s (`17:50:18Z` → `17:51:01Z`),
  générateur actif ; redémarrage `17:51:06Z`.
- WAL PostgreSQL : **69 792 octets** générés pendant l'indisponibilité
  (LSN cumulé 41 751 312 → 41 821 104), répertoire WAL stable. Les changements
  restent dans le WAL et sont rejoués par Debezium au redémarrage.
- Rattrapage : **172 événements** ajoutés au Bronze (13 724 → 13 896).
- Convergence Silver ↔ PostgreSQL : **14,24 s** (`converged=true`) ;
  attendu = observé : 4 plans, 723 customers, 726 subscriptions, 2 493 invoices,
  2 493 payments, sommes exactes (3 565 197 200 centimes).
- Compaction Iceberg post-incident : 8 tables traitées (Bronze + Silver),
  21 fichiers réécrits, 4 fichiers ajoutés.
- Incident de mesure initial : un premier passage avait observé 710/2388/2386 au
  lieu de 714/2409, à cause du cache de métadonnées du catalogue REST Iceberg
  (TTL 5 min) dans une session Spark longue. Correctif : `cache-enabled=false`
  dans `build_spark()`. Après correctif, le scénario rejoué converge en 14 s.

## 02 — Évolution de schéma en ligne + doublons + événements tardifs

- DDL en production : `ALTER TABLE customers ADD COLUMN promo_code text` +
  backfill sur tous les clients (715 dans ce run).
- 25 événements dupliqués et 15 événements tardifs injectés dans Kafka.
- Bronze : 13 437 → 13 498 événements, **50 lignes supplémentaires** (doublons
  volontairement conservés dans l'archive brute).
- Silver : compteurs et sommes **inchangés** malgré doublons et retards ;
  0 doublon de PK (customers, invoices).
- Schéma : `promo_code` présent dans Silver (`715/715` non nuls) et exposé par
  dbt dans `dim_customer` (`715/715` non nuls) après `dbt snapshot + run + test`.
- `dbt test` : 41 PASS, 0 WARN/ERROR.

## 03 — Poison pills et quarantaine

- 25 événements invalides injectés : 5 JSON invalide, 5 PK manquante, 5 montant
  négatif (`amount_cents`), 5 enum invalide (`status`), 5 `attempt_number`
  invalide.
- Quarantaine : **+25** entrées (total 25 à ce moment), ventilation exacte par
  raison :
  - `invalid_json`: 5
  - `missing_primary_key`: 5
  - `negative_amount:amount_cents`: 5
  - `invalid_enum:status`: 5
  - `invalid_value:attempt_number`: 5
- Silver strictement inchangé par les poisons.
- Le pipeline continue de consommer les événements valides après injection
  (Bronze 13 639 événements au contrôle de reprise).

## 04 — Effacement RGPD (tombstone `op=d`)

- 3 clients supprimés dans PostgreSQL (`cus_000003`, `cus_000013`,
  `cus_000017`), vérifiés absents de PostgreSQL (`0`).
- Silver : lignes supprimées physiquement (`720 → 717` customers, 3 supprimées),
  3 tombstones enregistrés ; 0 client supprimé présent dans `silver.customers`.
- Gold : `dim_customer` = 717 (aligné Silver), aucune trace des clients effacés.
- Intégrité : subscriptions et invoices associés toujours présents (historique
  préservé) ; `mart_mrr_daily` toujours peuplé, dernier MRR 519 761 400 centimes
  (330 souscriptions actives, 4 217 800 past-due).
- `dbt test` : 41 PASS, 0 WARN/ERROR.

## 05 — Replay Bronze idempotent + maintenance Iceberg

- Replay de **13 680 événements** Bronze via le même chemin de code Silver
  (`replay_bronze.py`) : mesures avant/après **identiques**
  (`replay_identical=true`), y compris compteurs, sommes et quarantaine.
  Correctif associé : insertion en quarantaine rendue idempotente par
  `(topic, partition_id, event_offset)` pour éviter le doublon de quarantaine au
  replay.
- Maintenance : binpack sur 8 tables (Bronze + Silver), 19 fichiers réécrits en
  3,4 s cumulées ; expiration des snapshots (retain 5) sur 8 tables,
  1 786 fichiers de données supprimés.
- État Silver inchangé après replay et après maintenance.

## Rejeu

```bash
./chaos/01_connect_crash.sh
./chaos/02_schema_evolution_duplicates.sh
./chaos/03_poison_pills_quarantine.sh
./chaos/04_gdpr_erasure.sh
./chaos/05_replay_idempotency.sh
```

# Révision dbt : cours ISIMA + TP `TP_BI_dbt`

> Fiche de révision construite à partir du cours **« Formation dbt – ISIMA 2026/2027 »** (`ISIMA - DBT.pdf`, modules 1 à 13) et du code du TP présent dans ce dépôt.
> Objectif : maîtriser le cours, comprendre chaque fichier du TP, et avoir le bagage attendu d'un **profil junior (Analytics Engineer / Data Engineer / BI)** en entreprise.

**Ton environnement** : dbt-core **1.7.20** · adaptateur **dbt-mysql 1.7.0** · MySQL 8 en local · package `dbt_utils 1.4.1`.

---

## Sommaire

1. [Le contexte : pourquoi dbt existe](#1-le-contexte--pourquoi-dbt-existe)
2. [dbt en une page](#2-dbt-en-une-page)
3. [Installation et configuration](#3-installation-et-configuration)
4. [Arborescence d'un projet dbt](#4-arborescence-dun-projet-dbt)
5. [Le TP : carte du projet et lineage](#5-le-tp--carte-du-projet-et-lineage)
6. [Modèles et matérialisations (Module 3)](#6-modèles-et-matérialisations-module-3)
7. [Sources, `ref` et DAG (Module 4)](#7-sources-ref-et-dag-module-4)
8. [Seeds (Module 5)](#8-seeds-module-5)
9. [Snapshots et SCD type 2 (Module 6)](#9-snapshots-et-scd-type-2-module-6)
10. [Jinja, macros et variables (Module 7)](#10-jinja-macros-et-variables-module-7)
11. [Packages (Module 8)](#11-packages-module-8)
12. [Tests (Module 9)](#12-tests-module-9)
13. [Documentation et lineage (Module 10)](#13-documentation-et-lineage-module-10)
14. [Analyses, hooks et exposures (Module 11)](#14-analyses-hooks-et-exposures-module-11)
15. [Versioning, déploiement, variables d'environnement, Git (Module 12)](#15-versioning-déploiement-variables-denvironnement-git-module-12)
16. [Contracts, constraints, semantic layer, orchestration (Module 13)](#16-contracts-constraints-semantic-layer-orchestration-module-13)
17. [Modèles incrémentaux (hors labs, indispensable en entreprise)](#17-modèles-incrémentaux-hors-labs-indispensable-en-entreprise)
18. [Cheat-sheet des commandes](#18-cheat-sheet-des-commandes)
19. [Revue critique du TP : bugs et améliorations](#19-revue-critique-du-tp--bugs-et-améliorations)
20. [Bonnes pratiques en entreprise](#20-bonnes-pratiques-en-entreprise)
21. [Dépannage : erreurs fréquentes](#21-dépannage--erreurs-fréquentes)
22. [Questions d'entretien (avec réponses)](#22-questions-dentretien-avec-réponses)
23. [Glossaire](#23-glossaire)
24. [Ressources](#24-ressources)

---

## 1. Le contexte : pourquoi dbt existe

### 1.1 Évolution de la pile de données (Module 1.1)

| Époque | Caractéristiques |
|---|---|
| **Pré-Data Warehousing** | Bases transactionnelles (OLTP), rapports directement sur la prod, silos. |
| **Data Warehousing** | Entrepôt central (OLAP), modélisation en étoile (Kimball) ou normalisée (Inmon), ETL lourds (Informatica, Talend, SSIS). |
| **Big Data** | Hadoop, Spark, data lakes : volumes énormes, données semi-structurées. |
| **Modern Data Stack** | Entrepôts cloud (Snowflake, BigQuery, Redshift, Databricks), stockage et calcul séparés, outils spécialisés par étape. |

### 1.2 ETL vs ELT (Module 1.2)

| | **ETL** (Extract → Transform → Load) | **ELT** (Extract → Load → Transform) |
|---|---|---|
| Où se fait la transformation ? | Sur un serveur ETL, **avant** le chargement | **Dans l'entrepôt**, après chargement |
| Données brutes conservées ? | Souvent non | Oui (couche bronze/raw) |
| Langage | Outil graphique / code propriétaire | **SQL** |
| Scalabilité | Limitée par le serveur ETL | Profite de la puissance de l'entrepôt cloud |
| Rôle de dbt | — | **dbt = le « T » de l'ELT** |

> **À retenir** : dbt **n'extrait pas** et **ne charge pas** les données. Il transforme des données **déjà présentes** dans l'entrepôt, en envoyant du SQL à celui-ci. Le calcul est fait par la base, pas par dbt.

### 1.3 La Modern Data Stack (Module 1.3)

```
Sources (ERP, CRM, API, fichiers)
        │  Extract + Load   → Fivetran, Airbyte, Stitch, scripts Python
        ▼
Entrepôt cloud              → Snowflake, BigQuery, Redshift, Databricks (ici : MySQL)
        │  Transform        → dbt
        ▼
BI / consommation           → Power BI, Tableau, Looker, Metabase, notebooks, ML
        ▲
Orchestration               → Airflow, Dagster, Prefect, dbt Cloud jobs
Versioning / CI             → Git, GitHub/GitLab, CI pipelines
```

### 1.4 L'architecture médaillon (aparté du cours)

| Couche | Qualité | Contenu | Dans le TP |
|---|---|---|---|
| **Bronze** (brut) | Faible | Données ingérées telles quelles, peu de transformations | Tables `bronze.customers`, `bronze.orders`, `bronze.orderitems` + vues `view_*` |
| **Silver** (validé) | Moyenne | Nettoyé, harmonisé, historisé, enrichi en métadonnées → data science / ML | `models/silver/*` |
| **Gold** (enrichi) | Haute | Modélisé, agrégé selon les besoins métier → rapports, dashboards | `models/gold/*` |

**Correspondance avec le vocabulaire dbt Labs** (à connaître, c'est celui des offres d'emploi) :

| Médaillon | dbt Labs | Ce qu'on y fait | Ce qu'on n'y fait **pas** |
|---|---|---|---|
| Bronze | **staging** (`stg_`) | Renommage, typage, nettoyage léger, 1 modèle = 1 table source | Jointures, agrégations, règles métier |
| Silver | **intermediate** (`int_`) — optionnelle | Jointures, pré-agrégations, filtres, flags, calculs intermédiaires | Exposition aux utilisateurs finaux |
| Gold | **marts** (`fct_`, `dim_`) | Datamarts exposés, jointures, agrégations, règles de gestion (`case`) | — |

### 1.5 L'Analytics Engineer (Module 1.4)

Profil entre le Data Engineer et le Data Analyst : il **fournit des jeux de données propres aux utilisateurs finaux** en appliquant les **pratiques du génie logiciel** au code analytique : **contrôle de version (Git), tests automatisés, documentation, CI/CD, revue de code**. dbt est son outil principal.

---

## 2. dbt en une page

- **dbt (data build tool)** : outil open-source né en **2016** chez Fishtown Analytics (devenu **dbt Labs**).
- **dbt Core** : la CLI open-source en Python (ce que tu utilises).
- **dbt Cloud** : offre SaaS payante construite sur dbt Core : IDE dans le navigateur, planification de jobs, CI, environnements, Semantic Layer, Explorer.
- **Principe** : tu écris des `SELECT` (+ du Jinja) dans des fichiers `.sql`. dbt :
  1. **compile** le Jinja en SQL pur,
  2. **construit le DAG** des dépendances grâce à `ref()` et `source()`,
  3. **exécute** les modèles dans le bon ordre en les encapsulant dans du DDL (`CREATE VIEW AS`, `CREATE TABLE AS`, `MERGE`…),
  4. **teste** et **documente**.

Ce que dbt apporte (Module 2.1) : automatisation des transformations SQL, collaboration en équipe, tests de qualité, documentation et lineage, compatibilité multi-entrepôts via des **adaptateurs** (Snowflake, BigQuery, Redshift, Postgres, Databricks, MySQL…), extensibilité (packages, macros), grosse communauté.

> **Phrase d'entretien** : « dbt permet d'écrire les transformations en SQL modulaire, versionné, testé et documenté, et laisse l'entrepôt faire le calcul. »

---

## 3. Installation et configuration

### 3.1 Installation (Windows / PowerShell), comme dans le lab du Module 2

```powershell
# 1. Créer et activer un environnement virtuel Python
python -m venv dbt_venv
.\dbt_venv\Scripts\Activate.ps1
# Si PowerShell bloque le script : Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

# 2. Installer dbt-core + l'adaptateur de ta base (installe dbt-core automatiquement)
pip install dbt-mysql          # en entreprise : dbt-snowflake, dbt-bigquery, dbt-postgres, dbt-databricks...

# 3. Vérifier
dbt --version

# 4. Créer un projet (assistant interactif : nom, adaptateur, connexion)
dbt init TP_BI_dbt

# 5. Tester la connexion à la base
dbt debug
```

Outils du cours : Python, VS Code + extensions **Python** et **Power User for dbt**, MySQL, Git + compte GitHub.

### 3.2 `profiles.yml` : la connexion

Il vit **hors du projet** dans `C:\Users\<toi>\.dbt\profiles.yml` (car il contient des identifiants). Le projet le désigne via la clé `profile:` de `dbt_project.yml`.

```yaml
TP_BI_dbt:                 # = valeur de "profile:" dans dbt_project.yml
  target: dev              # cible par défaut
  outputs:
    dev:
      type: mysql
      server: localhost
      port: 3306
      schema: bronze       # schéma (= base, sous MySQL) par défaut
      database: bronze     # sous MySQL, database = schema
      username: root
      password: "{{ env_var('DBT_MYSQL_PASSWORD') }}"   # mieux qu'un mot de passe en clair
      driver: MySQL ODBC 8.0 ANSI Driver
    prod:
      type: mysql
      server: mon-serveur-prod
      schema: analytics
      ...
```

```powershell
$env:DBT_MYSQL_PASSWORD = "xxxx"   # variable d'environnement pour la session PowerShell
dbt run --target prod              # utiliser une autre cible
```

> **Point MySQL** : dans MySQL, « schema » et « database » sont la même chose. Sur Snowflake/BigQuery/Postgres, il y a 3 niveaux : `database.schema.table`.

### 3.3 `dbt_project.yml` : la configuration du projet

Ton fichier, commenté :

```yaml
name: 'TP_BI_dbt'            # nom du projet (minuscules + underscores conseillés)
version: '1.0.0'
profile: 'TP_BI_dbt'         # quel bloc de profiles.yml utiliser

model-paths: ["models"]      # où chercher chaque type de ressource
seed-paths: ["seeds"]
snapshot-paths: ["snapshots"]
macro-paths: ["macros"]
test-paths: ["tests"]
analysis-paths: ["analyses"]

clean-targets: ["target", "dbt_packages"]   # supprimés par `dbt clean`

models:
  TP_BI_dbt:                 # configuration par dossier ; le "+" = config héritée
    example:
      +materialized: view
    silver:
      +schema: silver
    gold:
      +schema: gold
      +materialized: table

vars:                        # variables du projet, lues avec var('...')
  eur_rate_us: 0.8906
```

---

## 4. Arborescence d'un projet dbt

```
TP_BI_dbt/
├── dbt_project.yml      # config du projet (obligatoire)
├── packages.yml         # dépendances (packages)
├── package-lock.yml     # versions exactes installées (à committer)
├── models/              # les modèles .sql + fichiers .yml (sources, tests, docs)
├── seeds/               # fichiers CSV statiques (dbt seed)
├── snapshots/           # historisation SCD2 (dbt snapshot)
├── macros/              # fonctions Jinja réutilisables
├── tests/               # tests singuliers (.sql) et tests/generic/
├── analyses/            # requêtes compilées mais jamais matérialisées
├── target/              # GÉNÉRÉ : SQL compilé, manifest.json, run_results.json, docs
├── dbt_packages/        # GÉNÉRÉ : packages téléchargés par dbt deps
└── logs/                # GÉNÉRÉ : dbt.log
```

> `target/`, `dbt_packages/` et `logs/` sont **générés** : ils ne doivent pas être versionnés (voir §19).

Fichiers de `target/` utiles à connaître :

| Fichier | Contenu |
|---|---|
| `target/compiled/...` | Le SQL après résolution du Jinja (le `SELECT` seul) |
| `target/run/...` | Le SQL réellement exécuté (avec le `CREATE TABLE AS ...`) |
| `manifest.json` | Toute la description du projet (nœuds, DAG, configs) : sert au Slim CI et aux outils tiers |
| `run_results.json` | Résultat de la dernière commande (statut, durée de chaque nœud) |
| `catalog.json` | Métadonnées des colonnes, produit par `dbt docs generate` |

---

## 5. Le TP : carte du projet et lineage

### 5.1 Ce que contient chaque fichier

| Fichier | Lab | Matérialisation | Rôle |
|---|---|---|---|
| `models/view_customers.sql` | M3 | view | `firstname` en majuscules + `full_name` = concat prénom/nom |
| `models/view_orders.sql` | M3 | view | Ajoute `StatusDescription` (01 En cours, 02 Terminée, 03 Annulée) |
| `models/view_orders_items.sql` | M3 | view | Ajoute `TotalPrice = quantity * unitprice` |
| `models/silver/customers.sql` | M4 | table | Copie de `view_customers` en silver |
| `models/silver/orders.sql` | M4 | table | Sélection des colonnes de `view_orders` |
| `models/silver/orders_item.sql` | M4 | table | Lignes de commande, filtre `TotalPrice != 0` |
| `models/gold/table_fact_orders.sql` | M4 | table | Table de faits : nb et somme des commandes par client / employé / magasin / statut |
| `models/gold/customer_revenu.sql` | M4 | table | Dépense totale par client avec son nom complet |
| `models/gold/revenue_par_magasin.sql` | M11 | table | Revenu par magasin |
| `seeds/salestarget.csv` | M5 | seed | Objectifs de ventes par magasin |
| `models/gold/store_performance.sql` | M5 | table | Revenu réel vs objectif (`Delta`) par magasin, avec CTE |
| `snapshots/customer_snapshot.sql` | M6 | snapshot | Historique SCD2 des clients (stratégie `timestamp`) |
| `macros/generate_profit_model.sql` | M7 | macro | Génère le SQL d'agrégation des profits |
| `models/gold/profit_us/uk/india.sql` | M7 | table | Appellent la macro avec un taux EUR différent |
| `models/sources.yml` | M7 | — | Déclare la source `training` (`sales_us`, `sales_uk`, `sales_in`) |
| `packages.yml` | M8 | — | `dbt-labs/dbt_utils` 1.4.1 |
| `models/gold/orderitems_unique.sql` | M8 | table | Dédoublonnage avec `dbt_utils.deduplicate` |
| `macros/snapshot_hash_arguments.sql` | — | macro | Surcharge de la macro de l'adaptateur MySQL (voir §9.5) |
| `models/example/*` | — | — | Exemples générés par `dbt init` (à supprimer à terme) |

### 5.2 Lineage (DAG) du projet

```
SOURCES / BRUT                BRONZE (vues)          SILVER (tables)        GOLD (tables)
──────────────                ─────────────          ───────────────        ─────────────
bronze.customers ───────────► view_customers ──────► customers ─────────────────────┐
                                    │                                                ▼
                                    └──► customer_snapshot (schéma snapshots)   customer_revenu
                                                                                     ▲
bronze.orders ──────────────► view_orders ─────────► orders ───────┬──► table_fact_orders ──► store_performance
                                                                   │          ▲                     ▲
bronze.orderitems ──────────► view_orders_items ───► orders_item ──┤          │                     │
                                    │                              └──► revenue_par_magasin   seed salestarget
                                    └──────────────────────────────────► orderitems_unique

source('training','sales_us') ──► generate_profit_model() ──► profit_us, profit_uk, profit_india
```

Pour le voir en interactif : `dbt docs generate` puis `dbt docs serve`, bouton du graphe en bas à droite (ou l'onglet Lineage de l'extension Power User for dbt).

### 5.3 Ordre d'exécution complet du TP

```powershell
dbt deps          # installe dbt_utils
dbt seed          # charge salestarget.csv
dbt run           # construit vues puis tables (ordre du DAG)
dbt snapshot      # historise les clients
dbt test          # lance les tests
# ou tout en une fois, dans l'ordre du DAG, avec les tests au fil de l'eau :
dbt build
```

---

## 6. Modèles et matérialisations (Module 3)

### 6.1 Qu'est-ce qu'un modèle ?

- Un fichier `.sql` dans `models/` contenant **un seul `SELECT`**.
- **1 modèle = 1 objet** en base (vue ou table), **du même nom que le fichier** : `store_performance.sql` → `gold.store_performance`.
- **Pas de `;` à la fin**, car dbt enveloppe ton SELECT dans `CREATE ... AS (ton select)`.
- Pas de `CREATE`/`INSERT`/`DROP` écrits à la main : dbt génère le DDL/DML.
- Règles de nommage : minuscules, underscores, noms uniques dans tout le projet.

### 6.2 CTE (Common Table Expressions)

Requête temporaire nommée avec `WITH`, qui découpe une requête complexe en étapes lisibles. C'est **le style standard dbt** :

```sql
with commandes as (            -- étape 1
    select storeid, sum(somme_commande) as revenu
    from {{ ref('table_fact_orders') }}
    group by storeid
),
targets as (                   -- étape 2
    select StoreID as storeid, sum(SalesTarget) as target
    from {{ ref('salestarget') }}
    group by StoreID
)
select                         -- résultat final
    t.storeid,
    t.target                         as SalesTarget,
    coalesce(c.revenu, 0)            as actualRevenu,
    coalesce(c.revenu, 0) - t.target as Delta
from targets t
left join commandes c on t.storeid = c.storeid
```
(c'est ton `store_performance.sql`)

**Convention dbt Labs** : des « import CTEs » en haut (`with orders as (select * from {{ ref('...') }})`), puis des « logical CTEs », puis un `final` et `select * from final`.

### 6.3 Matérialisations (Module 3.3)

| Matérialisation | Ce que dbt crée | Avantages | Inconvénients | Quand l'utiliser |
|---|---|---|---|---|
| **view** (défaut) | `CREATE VIEW` | Pas de stockage, données toujours à jour | Recalculée à chaque lecture | Staging, transformations légères |
| **table** | `CREATE TABLE AS` (reconstruite entièrement à chaque run) | Rapide à interroger | Reconstruction longue sur gros volumes | Marts/gold interrogés par la BI |
| **incremental** | Table, puis seulement les nouvelles lignes ou celles modifiées | Ne traite que le delta, donc rapide et peu coûteux | Config en plus, logique plus subtile | Gros volumes (événements, logs, faits) |
| **ephemeral** | **Rien** en base : injecté comme CTE dans les modèles enfants | DRY, pas de stockage inutile | Débogage difficile, non référençable par une macro `run_query` | Petites étapes intermédiaires |
| **materialized_view** | Vue matérialisée de la base | Performance, rafraîchie par la base | Support variable selon la base | Postgres, Snowflake (dynamic tables), BigQuery… |
| Autres / custom | `snapshot`, dynamic tables, transient… ou matérialisations maison | — | — | Spécifique à l'entrepôt |

> **Le détail technique** : pour une `table`, dbt crée d'abord `ma_table__dbt_tmp`, renomme l'ancienne en `ma_table__dbt_backup`, met la nouvelle en place puis supprime le backup. Tu le vois dans `logs/dbt.log` du TP (`bronze_silver.orders__dbt_tmp`, `__dbt_backup`).

### 6.4 Configurer un modèle : 3 endroits, hiérarchie (Module 3.4)

**Le plus précis l'emporte sur le plus global** :

```
dbt_project.yml (projet → dossier)   <   fichier .yml (propriétés du modèle)   <   {{ config() }} dans le .sql
        le moins prioritaire                                                       le plus prioritaire
```

```yaml
# 1) dbt_project.yml : par dossier
models:
  TP_BI_dbt:
    gold:
      +materialized: table
      +schema: gold
```
```yaml
# 2) models/gold/_gold.yml : par modèle
models:
  - name: store_performance
    config:
      materialized: table
      tags: ['daily', 'finance']
```
```sql
-- 3) dans le modèle lui-même
{{ config(materialized='table', schema='gold', tags=['finance']) }}
select ...
```

Configs courantes : `materialized`, `schema`, `alias` (nom de l'objet ≠ nom du fichier), `tags`, `enabled`, `pre_hook`/`post_hook`, `unique_key`, `incremental_strategy`, `persist_docs`, `contract`, `grants`.

### 6.5 Tags (Module 3.5)

Des étiquettes pour **sélectionner** des groupes de modèles :

```yaml
# dbt_project.yml
models:
  TP_BI_dbt:
    gold:
      +tags: ['gold', 'daily']
```
```powershell
dbt run --select tag:daily
dbt build --select tag:finance --exclude tag:deprecated
```

### 6.6 Question du lab 3 : « Renommez votre modèle et ré-exécutez. Qu'observez-vous ? »

dbt crée un **nouvel objet** avec le nouveau nom, mais **l'ancien objet reste en base** : dbt ne supprime jamais les objets qu'il ne gère plus. Ces objets « orphelins » doivent être nettoyés à la main (ou par une macro de nettoyage). Les modèles qui faisaient `ref('ancien_nom')` cassent à la compilation : dbt le signale tout de suite.

---

## 7. Sources, `ref` et DAG (Module 4)

### 7.1 Sources : déclarer les tables brutes

Une **source** = une table brute **non créée par dbt** (chargée par un outil EL). On la déclare en YAML :

```yaml
# models/sources.yml (ton fichier)
version: 2
sources:
  - name: training          # nom logique utilisé dans source('training', ...)
    schema: training        # vrai schéma en base
    tables:
      - name: sales_us
      - name: sales_uk
      - name: sales_in
```

Puis dans un modèle :

```sql
select * from {{ source('training', 'sales_us') }}
-- compilé en : select * from `training`.`sales_us`
```

Bonnes pratiques (Module 4.2) :
- un `sources.yml` par système source, avec **descriptions** des tables et colonnes ;
- l'utilisateur dbt doit avoir les **droits de lecture** sur ces tables ;
- ajouter des **tests** sur les sources (§12) et la **fraîcheur** :

```yaml
sources:
  - name: bronze
    schema: bronze
    loaded_at_field: updated_at
    freshness:
      warn_after:  {count: 12, period: hour}
      error_after: {count: 24, period: hour}
    tables:
      - name: customers
        description: "Clients bruts issus de l'ERP"
```
```powershell
dbt source freshness
```

### 7.2 `ref()` : référencer un autre modèle (ou un seed, ou un snapshot)

```sql
select * from {{ ref('view_orders') }}
-- compilé en : select * from `bronze`.`view_orders`
```

`ref()` fait **trois choses** :
1. remplace le nom par le **bon schéma/table** selon l'environnement (dev vs prod) ;
2. **enregistre une dépendance** dans le DAG ;
3. garantit que le parent est **construit avant** l'enfant.

> **Règle d'or** : **jamais de nom de table écrit en dur** dans un modèle. Toujours `source()` pour les données brutes, `ref()` pour tout ce que dbt construit.

### 7.3 Le DAG

- **DAG** = Directed Acyclic Graph : graphe orienté **sans cycle** des dépendances.
- Construit automatiquement à partir des `ref()`/`source()`.
- **Pas de dépendance circulaire possible** (A → B → A est interdit : erreur à la compilation).
- Permet l'exécution en parallèle (`threads`) des branches indépendantes.

### 7.4 Schémas personnalisés et `generate_schema_name` (lab 4, étape 1)

Par défaut, quand tu mets `+schema: gold`, dbt crée **`<schéma_du_profil>_gold`** et non `gold`.
**C'est exactement ce qui s'est passé dans ton TP** : les logs montrent `bronze_silver.orders` et `bronze_gold.table_fact_orders`, parce que le profil a `schema: bronze`.

Ce comportement est voulu : en équipe, chaque dev a son schéma (`dbt_walid`), et les modèles « gold » de chacun vont dans `dbt_walid_gold` sans écraser ceux des collègues.

Le lab demande de surcharger la macro pour utiliser le nom exact. Fichier à créer `macros/generate_schema_name.sql` :

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

Variante courante en entreprise : nom exact **en prod** uniquement, préfixe **en dev** :

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' and custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- elif custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

---

## 8. Seeds (Module 5)

- **Seed** = fichier **CSV** dans `seeds/`, chargé en table par **`dbt seed`**.
- Pour des **données statiques, petites, qui changent rarement** : correspondances codes pays ↔ noms, e-mails de test à exclure, objectifs de ventes, listes d'ID employés.
- Avantages : simple, réutilisable, testable, **versionné dans Git**.
- **Pas** pour charger de gros volumes ou des données métier qui bougent (c'est le rôle des outils EL).
- Référencé comme un modèle : `{{ ref('salestarget') }}`.
- Configurable **uniquement en YAML** (`dbt_project.yml` ou fichier de propriétés) :

```yaml
# dbt_project.yml
seeds:
  TP_BI_dbt:
    +schema: referentiel
    salestarget:
      +column_types:
        StoreID: int
        SalesTarget: decimal(12,2)
```

```powershell
dbt seed                              # charge tous les CSV
dbt seed --select salestarget         # un seul
dbt seed --full-refresh               # recrée la table (si les colonnes du CSV ont changé)
```

---

## 9. Snapshots et SCD type 2 (Module 6)

### 9.1 Le principe

Un **snapshot** capture l'état d'une table à chaque exécution et **conserve l'historique des modifications** : il implémente une **SCD de type 2** (Slowly Changing Dimension).

Rappel des types de SCD :
- **Type 1** : on écrase l'ancienne valeur (pas d'historique).
- **Type 2** : on **ajoute une nouvelle ligne** à chaque changement, avec dates de validité (historique complet). C'est le cas dbt.
- (Type 3 : colonne « valeur précédente », plus rare.)

Usages : audit et conformité, analyses historiques (« quelle était l'adresse du client au moment de la commande ? »), suivi des changements.

### 9.2 Ton snapshot

```sql
{% snapshot customer_snapshot %}
{{
    config(
      target_schema='snapshots',   -- schéma dédié (bonne pratique)
      unique_key='customerid',     -- clé qui identifie une ligne
      strategy='timestamp',
      updated_at='updated_at'      -- colonne qui indique la dernière modif
    )
}}
select * from {{ ref('view_customers') }}
{% endsnapshot %}
```

### 9.3 Colonnes ajoutées par dbt

| Colonne | Sens |
|---|---|
| `dbt_scd_id` | Identifiant unique de la version (hash) |
| `dbt_updated_at` | Valeur de `updated_at` utilisée pour la version |
| `dbt_valid_from` | Début de validité de la version |
| `dbt_valid_to` | Fin de validité ; **`NULL` = version courante** |

Version courante d'un client : `where dbt_valid_to is null`.

### 9.4 Stratégies

| Stratégie | Fonctionnement | Quand | Config |
|---|---|---|---|
| **timestamp** (recommandée) | Si `updated_at` est plus récent que lors du dernier snapshot, l'ancienne ligne est fermée et une nouvelle est insérée | La source a un `updated_at` fiable | `strategy='timestamp', updated_at='updated_at'` |
| **check** | Compare les valeurs des colonnes listées | Pas de `updated_at` fiable | `strategy='check', check_cols=['status','email']` (ou `'all'`) |

**Suppressions** : par défaut, un snapshot ne capte que les **insertions et mises à jour**. Avec `invalidate_hard_deletes=True`, une ligne disparue de la source voit son `dbt_valid_to` rempli (depuis dbt 1.9 : `hard_deletes: 'invalidate'` ou `'new_record'`).

**Bonnes pratiques** : schéma dédié (protège d'un `--full-refresh` accidentel), snapshot **sur la source** (ou un staging très léger), jamais de logique métier dans le snapshot, lancer `dbt snapshot` régulièrement (une modification intermédiaire entre deux runs est perdue).

### 9.5 Lab 6 : résultat attendu

1. `dbt snapshot`, puis vérifier `snapshots.customer_snapshot` : 1 ligne par client, `dbt_valid_to = NULL`.
2. Modifier un téléphone/e-mail **et `updated_at`** dans `bronze.customers`.
3. Relancer `dbt snapshot` : l'ancienne ligne reçoit un `dbt_valid_to`, une **nouvelle ligne** est insérée avec `dbt_valid_to = NULL`.
4. Si tu oublies de changer `updated_at` avec la stratégie `timestamp`, **rien ne change** : c'est le piège classique.

> **Le correctif `snapshot_hash_arguments.sql` du TP** : l'adaptateur MySQL calcule `dbt_scd_id` avec `md5(...)`, qui plantait sur ton serveur (« 1046 No database selected »). Le projet définit `mysql__snapshot_hash_arguments` qui utilise `sha2(..., 256)`.
> **Concept clé derrière** : le **dispatch** des macros. dbt cherche d'abord une macro `<adaptateur>__<nom>` **dans ton projet** avant celle de l'adaptateur, ce qui permet de **surcharger le comportement d'un adaptateur sans le modifier**.

---

## 10. Jinja, macros et variables (Module 7)

### 10.1 Syntaxe Jinja

| Syntaxe | Rôle | Exemple |
|---|---|---|
| `{{ ... }}` | **Expression** : affiche une valeur | `{{ ref('orders') }}`, `{{ var('eur_rate_us') }}` |
| `{% ... %}` | **Instruction** : logique (if, for, set, macro) | `{% if target.name == 'prod' %}` |
| `{# ... #}` | **Commentaire** (n'apparaît pas dans le SQL compilé) | `{# TODO #}` |
| `{%- ... -%}` | Supprime les espaces/retours à la ligne autour | Pour un SQL compilé propre |

**Conditions** :
```sql
select * from {{ ref('orders') }}
{% if target.name == 'dev' %}
where orderdate >= '2024-01-01'     -- moins de données en dev, donc plus rapide
{% endif %}
```

**Boucles** (exemple classique : pivot) :
```sql
{% set statuts = ['01', '02', '03'] %}
select
    customerid,
    {% for s in statuts %}
    sum(case when status = '{{ s }}' then 1 else 0 end) as nb_statut_{{ s }}
    {%- if not loop.last %},{% endif %}
    {% endfor %}
from {{ ref('orders') }}
group by customerid
```

**Variables Jinja** : `{% set taux = 0.89 %}`.

**Objets/fonctions utiles** : `ref`, `source`, `var`, `env_var`, `config`, `this` (l'objet en cours de construction), `target` (`target.name`, `target.schema`), `is_incremental()`, `run_query()`, `log()`, `execute`.

> **Toujours vérifier le SQL compilé** : `dbt compile -s mon_modele` puis ouvrir `target/compiled/...`, ou directement `dbt show -s mon_modele`.

### 10.2 Macros

Une **macro** = une **fonction Jinja réutilisable**, définie dans `macros/*.sql`. Elle sert à appliquer le principe DRY (Don't Repeat Yourself).

```sql
-- macros/cents_to_euros.sql
{% macro cents_to_euros(col, decimales=2) %}
    round({{ col }} / 100, {{ decimales }})
{% endmacro %}
```
```sql
-- dans un modèle
select {{ cents_to_euros('amount_cents') }} as amount_eur from ...
```

Ta macro du TP (Module 7) génère **tout un modèle** :
```sql
{% macro generate_profit_model(table_name, rate_var='eur_rate_us') %}
{% set eur_rate = var(rate_var, 1) %}
SELECT
    sales_date,
    SUM(quantity_sold * unit_sell_price)                          AS total_revenue,
    SUM(quantity_sold * unit_purchase_cost)                       AS total_cost,
    SUM(quantity_sold * (unit_sell_price - unit_purchase_cost))   AS total_profit,
    ROUND(SUM(quantity_sold * (unit_sell_price - unit_purchase_cost)) * {{ eur_rate }}, 2) AS total_profit_eur
FROM {{ source('training', 'sales_us') }}     -- ⚠ bug : voir §19
GROUP BY sales_date
{% endmacro %}
```
```sql
-- models/gold/profit_uk.sql
{{ generate_profit_model('training.sales_uk', 'eur_rate_uk') }}
```

Exécuter une macro seule (opérations d'administration : grants, nettoyage…) :
```powershell
dbt run-operation ma_macro --args "{param: valeur}"
```

### 10.3 Variables de projet (`var`)

```yaml
# dbt_project.yml
vars:
  eur_rate_us: 0.8906
  eur_rate_uk: 1.1777
  eur_rate_in: 0.00926
```
```sql
select montant * {{ var('eur_rate_us') }} as montant_eur ...
select ... {{ var('date_debut', '2024-01-01') }}   -- avec valeur par défaut
```
```powershell
# Surcharger en ligne de commande (format YAML, plus simple à passer sous PowerShell que du JSON)
dbt run --vars "{eur_rate_us: 0.95}"
dbt run --vars "{eur_rate_us: 0.95, date_debut: '2025-01-01'}"
```

| | `var()` | `env_var()` |
|---|---|---|
| Défini dans | `dbt_project.yml` ou `--vars` | Variables d'environnement de l'OS |
| Usage | Paramètres métier/techniques | Secrets, valeurs propres à l'environnement |
| Exemple | Taux de change, date de début | Mot de passe, nom du serveur |

---

## 11. Packages (Module 8)

Un **package** = un projet dbt réutilisable (macros, tests, modèles). Catalogue : **hub.getdbt.com**.

```yaml
# packages.yml (au même niveau que dbt_project.yml)
packages:
  - package: dbt-labs/dbt_utils             # depuis le dbt Hub
    version: 1.4.1
  - git: "https://github.com/calogica/dbt-expectations.git"   # depuis Git (lab 9)
    revision: 0.10.4
  - local: ../mon_autre_projet              # chemin local
```
```powershell
dbt deps     # télécharge dans dbt_packages/ et écrit package-lock.yml
```

> Note : le dépôt `calogica/dbt-expectations` n'est plus maintenu ; le fork actif est maintenu par Metaplane (`metaplane/dbt-expectations` sur le Hub). Bon réflexe en entreprise : vérifier qu'un package est maintenu et compatible avec ta version de dbt.

### `dbt_utils.deduplicate` (ton `orderitems_unique.sql`)

```sql
{{ config(materialized='table') }}
{{ dbt_utils.deduplicate(
    relation=ref('view_orders_items'),
    partition_by='orderid, orderitemid',   -- clé métier
    order_by='updated_at desc'             -- on garde la version la plus récente
) }}
```
Ce que ça fait en SQL (à savoir réécrire, c'est une question d'entretien classique) :
```sql
select * from (
    select *, row_number() over (partition by orderid, orderitemid order by updated_at desc) as rn
    from bronze.view_orders_items
) t
where rn = 1
```

### Macros `dbt_utils` les plus utilisées

| Macro | Usage |
|---|---|
| `generate_surrogate_key(['col1','col2'])` | Clé technique (hash) à partir de plusieurs colonnes |
| `star(from=ref('x'), except=['col'])` | `select` de toutes les colonnes sauf certaines |
| `deduplicate(...)` | Dédoublonnage |
| `pivot(...)`, `unpivot(...)` | Pivot / dépivot |
| `union_relations([...])` | UNION de tables aux colonnes différentes |
| `date_spine(...)` | Générer une table calendrier |
| `get_column_values(...)` | Récupérer les valeurs distinctes d'une colonne (pour boucler dessus) |
| Tests : `unique_combination_of_columns`, `expression_is_true`, `accepted_range`, `not_empty_string`, `recency`, `equal_rowcount` | Voir §12 |

---

## 12. Tests (Module 9)

### 12.1 Le principe

Un test dbt est une **requête SQL qui renvoie les lignes en erreur** : **0 ligne = PASS**, **≥1 ligne = FAIL** (ou WARN selon `severity`).

Deux familles de tests de données (+ les tests unitaires, plus récents) :

| Type | Où | Description |
|---|---|---|
| **Generic** (génériques) | Déclarés dans les `.yml` | Tests paramétrés réutilisables. 4 intégrés : `unique`, `not_null`, `accepted_values`, `relationships` |
| **Singular** (singuliers) | `tests/*.sql` | Une requête SQL ad hoc ; nom du test = nom du fichier |
| **Custom generic** | `tests/generic/*.sql` ou `macros/` | Tes propres tests paramétrés (`{% test %}`) |
| **Unit tests** (dbt ≥ 1.8) | `.yml` | Valident la **logique** d'un modèle sur des données d'entrée fictives |

### 12.2 Tests génériques sur ce projet (lab 9)

Le projet n'a pas encore de source `bronze` déclarée (§19). Voici à quoi ressemblerait le `models/bronze/_sources.yml` avec les 4 tests du cours :

```yaml
version: 2

sources:
  - name: bronze
    schema: bronze
    tables:
      - name: customers
        columns:
          - name: customerid
            tests:                       # "data_tests:" à partir de dbt 1.8
              - unique
              - not_null
      - name: orders
        columns:
          - name: orderid
            tests: [unique, not_null]
          - name: status
            tests:
              - accepted_values:
                  values: ['01', '02', '03']
          - name: customerid
            tests:
              - relationships:           # clé étrangère : chaque customerid existe dans customers
                  to: source('bronze', 'customers')
                  field: customerid
      - name: orderitems
        tests:                           # test au niveau de la table
          - dbt_utils.unique_combination_of_columns:
              combination_of_columns: ['orderid', 'orderitemid']
        columns:
          - name: quantity
            tests:
              - dbt_utils.accepted_range:
                  min_value: 0
```

Et sur un modèle gold :

```yaml
models:
  - name: store_performance
    columns:
      - name: storeid
        tests: [unique, not_null]
      - name: SalesTarget
        tests:
          - not_null:
              config:
                severity: warn       # WARN au lieu de FAIL
```

### 12.3 Test singulier

```sql
-- tests/assert_store_performance_revenu_positif.sql
-- Renvoie les magasins avec un revenu négatif : doit renvoyer 0 ligne
select *
from {{ ref('store_performance') }}
where actualRevenu < 0
```

### 12.4 Test générique personnalisé : « au moins N lignes » (lab 9, étape 3)

```sql
-- tests/generic/min_row_count.sql
{% test min_row_count(model, min_rows) %}
    select count(*) as nb_lignes
    from {{ model }}
    having count(*) < {{ min_rows }}
{% endtest %}
```
```yaml
sources:
  - name: bronze
    tables:
      - name: customers
        tests:
          - min_row_count:
              min_rows: 10
```
`model` (et `column_name` pour un test de colonne) sont **passés automatiquement** par dbt.
Avec dbt-expectations : `dbt_expectations.expect_table_row_count_to_be_between: {min_value: 10}`.

### 12.5 Tests unitaires (dbt ≥ 1.8)

```yaml
unit_tests:
  - name: test_total_price_calcul
    model: view_orders_items
    given:
      - input: source('bronze', 'orderitems')
        rows:
          - {orderid: 1, orderitemid: 1, quantity: 2, unitprice: 10}
          - {orderid: 1, orderitemid: 2, quantity: 0, unitprice: 5}
    expect:
      rows:
        - {orderid: 1, orderitemid: 1, TotalPrice: 20}
        - {orderid: 1, orderitemid: 2, TotalPrice: 0}
```

> ⚠ **Sur ton installation** : dbt-mysql s'arrête à la version 1.7, donc **pas de tests unitaires** (ni `data_tests:`) possibles ici. Sur Snowflake/BigQuery/Postgres en entreprise, oui. Ils exigent aussi que le modèle utilise `ref()`/`source()` (pas de table en dur).

### 12.6 Commandes et options

```powershell
dbt test                                 # tous les tests
dbt test --select store_performance      # tests d'un modèle
dbt test --select source:bronze          # tests des sources bronze
dbt test --select test_type:singular     # seulement les singuliers
dbt test --store-failures                # stocke les lignes en erreur dans une table (débogage)
dbt build                                # run + test dans l'ordre du DAG : un test KO saute les enfants
```

Options de config d'un test : `severity: warn|error`, `warn_if: ">10"`, `error_if: ">100"`, `where: "orderdate > '2024-01-01'"`, `limit`, `store_failures: true`.

---

## 13. Documentation et lineage (Module 10)

### 13.1 Documenter en YAML

```yaml
# models/gold/_gold.yml
version: 2
models:
  - name: store_performance
    description: "Performance des magasins : revenu réel comparé à l'objectif de ventes (seed salestarget)."
    columns:
      - name: storeid
        description: "Identifiant du magasin. Clé primaire."
        tests: [unique, not_null]
      - name: SalesTarget
        description: "Objectif de ventes total du magasin."
      - name: actualRevenu
        description: "Somme des TotalPrice des commandes du magasin (0 si aucune)."
      - name: Delta
        description: "actualRevenu - SalesTarget. Négatif = objectif non atteint."
```

Descriptions longues ou réutilisées : **doc blocks** dans un `.md` :
```markdown
{% docs statut_commande %}
| Code | Signification |
|------|---------------|
| 01   | En cours      |
| 02   | Terminée      |
| 03   | Annulée       |
{% enddocs %}
```
```yaml
      - name: status
        description: '{{ doc("statut_commande") }}'
```

### 13.2 Générer et consulter

```powershell
dbt docs generate              # produit target/index.html, manifest.json, catalog.json
dbt docs serve                 # serveur local (http://localhost:8080)
dbt docs serve --port 8081     # si le port 8080 est pris
```

### 13.3 Le lineage

Le **lineage** montre d'où vient chaque donnée et ce qui en dépend. Il sert à :
- l'**analyse d'impact** : « si je modifie `orders`, qu'est-ce qui casse ? » → `dbt ls -s orders+` ;
- le **débogage** : remonter à la source d'un chiffre faux ;
- la **gouvernance** : savoir quel dashboard (exposure) utilise quelle table.

---

## 14. Analyses, hooks et exposures (Module 11)

### 14.1 Analyses

Fichier `.sql` dans `analyses/` : **compilé** (Jinja résolu, `ref` remplacés) mais **jamais matérialisé** ni exécuté par `dbt run`. Pour les requêtes ad hoc, les audits, ou le SQL à copier dans un outil BI.

```sql
-- analyses/revenu_par_magasin.sql (lab 11)
select ord.storeid, sum(it.TotalPrice) as revenu
from {{ ref('orders') }} ord
join {{ ref('orders_item') }} it on ord.orderid = it.orderid
group by ord.storeid
```

**Question du lab : « Différence entre `dbt compile` et `dbt run --select <projet>` ? »**
- `dbt compile` : génère le SQL compilé de **tout** (modèles, tests, **analyses**) dans `target/compiled/`, **sans rien exécuter** en base.
- `dbt run` : **exécute** les modèles (crée vues/tables). Les **analyses sont ignorées** : il faut copier leur SQL compilé et l'exécuter soi-même.
- Dans le cours le projet s'appelle `formation_isima` ; ici l'équivalent est `dbt run --select TP_BI_dbt` (sélectionne tous les modèles du projet).

### 14.2 Hooks

SQL exécuté **avant** (`pre-hook`) ou **après** (`post-hook`) un modèle, un seed ou un snapshot ; ou au début/fin de toute la commande (`on-run-start` / `on-run-end`). Usages : logs d'exécution, `GRANT`, index, nettoyage, optimisation de tables.

Lab 11 adapté à MySQL :

```sql
-- 1) Créer la table de logs (une fois, à la main)
create table training.dbt_logs (
    id          int auto_increment primary key,
    model_name  varchar(255),
    action      varchar(10),           -- 'start' / 'end'
    inserted_at timestamp default current_timestamp
);
```
```yaml
# 2) dbt_project.yml : hooks sur TOUS les modèles du projet
models:
  TP_BI_dbt:
    +pre-hook:  "insert into training.dbt_logs (model_name, action, inserted_at) values ('{{ this.name }}', 'start', now())"
    +post-hook: "insert into training.dbt_logs (model_name, action, inserted_at) values ('{{ this.name }}', 'end', now())"

# Hooks globaux (une fois par commande)
on-run-start: "insert into training.dbt_logs (model_name, action) values ('RUN', 'start')"
on-run-end:   "insert into training.dbt_logs (model_name, action) values ('RUN', 'end')"
```
```powershell
dbt run --select TP_BI_dbt
# puis : select * from training.dbt_logs order by id;
```

Hook dans un modèle : `{{ config(post_hook="grant select on {{ this }} to 'reporting'@'%'") }}`.

### 14.3 Exposures

Déclarent les **usages en aval** (dashboard, application, notebook ML) pour les faire apparaître **dans le lineage et la doc**. Elles ne s'exécutent pas.

```yaml
# models/exposures.yml
version: 2
exposures:
  - name: dashboard_performance_magasins
    type: dashboard                  # dashboard | notebook | analysis | ml | application
    maturity: high
    url: https://powerbi.example.com/reports/performance
    description: "Suivi revenu vs objectifs par magasin"
    depends_on:
      - ref('store_performance')
      - ref('customer_revenu')
    owner:
      name: Équipe BI
      email: bi@example.com
```
```powershell
dbt build --select +exposure:dashboard_performance_magasins   # reconstruit tout ce dont dépend le dashboard
```

---

## 15. Versioning, déploiement, variables d'environnement, Git (Module 12)

### 15.1 Versions de modèles

Quand un changement **casse** les consommateurs (colonne supprimée/renommée), on publie une nouvelle version tout en gardant l'ancienne pour laisser le temps de migrer :

```yaml
models:
  - name: dim_customers
    latest_version: 2
    versions:
      - v: 1                 # fichier dim_customers_v1.sql
        deprecation_date: 2026-12-31
      - v: 2                 # fichier dim_customers_v2.sql
```
```sql
select * from {{ ref('dim_customers', v=1) }}   -- version précise ; sans v = latest
```
Bénéfices : historique, stabilité, traçabilité.

### 15.2 Environnements et déploiement

| Environnement | Schéma typique | Qui / quand |
|---|---|---|
| **dev** | `dbt_<prenom>` | Chaque développeur, sur sa branche |
| **CI / QA** | `dbt_ci_pr_123` | Automatiquement à chaque Pull Request |
| **prod** | `analytics`, `gold`… | Job planifié sur la branche `main` |

Le même code tourne partout ; seul le **target** change (`--target prod`), donc `ref()` pointe vers le bon schéma. Orchestration : **dbt Cloud jobs**, Airflow, Dagster, ou une GitHub Action / tâche cron.

### 15.3 Variables d'environnement

```yaml
# profiles.yml
password: "{{ env_var('DBT_PASSWORD') }}"
schema:   "{{ env_var('DBT_SCHEMA', 'dbt_dev') }}"        # valeur par défaut
```
```sql
-- dans un modèle
{% if env_var('DBT_ENV', 'dev') == 'prod' %} ... {% endif %}
```
```powershell
$env:DBT_PASSWORD = "secret"                                          # session courante
[Environment]::SetEnvironmentVariable("DBT_ENV", "dev", "User")       # permanent (utilisateur)
```
Dans dbt Cloud, les variables commençant par `DBT_ENV_SECRET_` sont masquées dans les logs. Bénéfices : flexibilité, **sécurité** (pas de secret dans Git), cohérence entre environnements.

### 15.4 Workflow Git (indispensable en entreprise)

```powershell
git checkout main
git pull
git checkout -b feature/store-performance-tests     # 1 branche par tâche

# ... développer, puis :
dbt build --select state:modified+ --state ./prod_artifacts   # ou au minimum : dbt build -s mon_modele+
git add models/gold/store_performance.sql models/gold/_gold.yml
git commit -m "Ajoute tests et docs sur store_performance"
git push -u origin feature/store-performance-tests
# → ouvrir une Pull Request, la CI lance dbt build, un collègue relit, merge dans main
# → le job de prod tourne sur main
```

Modèles vus dans le cours : **one branch** (tout sur `main`, petites équipes), ou branches de fonctionnalité + environnement **QA** entre dev et prod.

**Slim CI** : en CI, on ne reconstruit que ce qui a changé et ses enfants, en comparant au `manifest.json` de prod :
```powershell
dbt build --select state:modified+ --defer --state ./prod_artifacts
```
`--defer` : les parents non modifiés sont lus **depuis la prod** au lieu d'être reconstruits.

---

## 16. Contracts, constraints, semantic layer, orchestration (Module 13)

### 16.1 Contracts

Un **contrat** garantit la **forme** d'un modèle (noms et types de colonnes). Si le SQL produit autre chose, **le build échoue avant de créer la table**. Utile pour les modèles consommés par d'autres équipes.

```yaml
models:
  - name: store_performance
    config:
      contract:
        enforced: true
    columns:
      - name: storeid
        data_type: int
        constraints:
          - type: not_null
          - type: primary_key
      - name: SalesTarget
        data_type: decimal(12,2)
      - name: actualRevenu
        data_type: decimal(12,2)
      - name: Delta
        data_type: decimal(12,2)
```

### 16.2 Constraints

`not_null`, `unique`, `primary_key`, `foreign_key`, `check` : traduites en **contraintes DDL** dans la base. Elles **exigent un contrat appliqué**. Attention : beaucoup d'entrepôts cloud (Snowflake, BigQuery) **n'appliquent pas** réellement PK/FK/unique (purement informatif), d'où l'intérêt des **tests** dbt en complément.

| | Test | Contrainte |
|---|---|---|
| Quand | **Après** la construction | **Pendant/avant** (DDL) |
| Effet | Signale le problème | Empêche la création |
| Support | Toutes les bases | Variable selon la base |

### 16.3 Semantic Layer (dbt Cloud, MetricFlow)

Définir **une seule fois** les métriques métier (« chiffre d'affaires », « panier moyen ») pour que tous les outils BI calculent **la même chose**. Bénéfices : accessibilité pour les non-techniciens, cohérence des définitions, self-service.

```yaml
semantic_models:
  - name: orders
    model: ref('table_fact_orders')
    entities:
      - name: customer
        type: foreign
        expr: customerid
    measures:
      - name: revenu
        agg: sum
        expr: somme_commande
    dimensions:
      - name: status
        type: categorical

metrics:
  - name: revenu_total
    label: "Revenu total"
    type: simple
    type_params:
      measure: revenu
```

### 16.4 Orchestration

Planifier et enchaîner les traitements (EL puis dbt, puis rafraîchissement BI, puis alertes) : **dbt Cloud jobs** (déclenchables via l'**API**, avec **webhooks** en fin de job), **Airflow** (ex. via Astronomer Cosmos), **Dagster**, **Prefect**.

---

## 17. Modèles incrémentaux (hors labs, indispensable en entreprise)

Le cours les cite dans les matérialisations ; en entreprise ils sont **partout** dès que les volumes grossissent.

```sql
-- models/silver/orders_item_incremental.sql
{{ config(
    materialized='incremental',
    unique_key=['orderid', 'orderitemid']     -- pour mettre à jour les lignes existantes
) }}

select orderid, orderitemid, productid, quantity, unitprice, quantity * unitprice as TotalPrice, updated_at
from {{ ref('view_orders_items') }}

{% if is_incremental() %}
  -- uniquement les lignes nouvelles/modifiées depuis le dernier run
  where updated_at > (select max(updated_at) from {{ this }})
{% endif %}
```

- **1er run** (ou `--full-refresh`) : `is_incremental()` vaut faux, donc la table est construite entièrement.
- **Runs suivants** : seules les lignes filtrées sont traitées, puis fusionnées.
- **Stratégies** (`incremental_strategy`) : `append`, `merge`, `delete+insert`, `insert_overwrite`, `microbatch` (≥1.9) ; le support dépend de l'adaptateur.
- `on_schema_change` : `ignore` (défaut), `append_new_columns`, `sync_all_columns`, `fail`.
- Reconstruction complète : `dbt run -s orders_item_incremental --full-refresh`.

---

## 18. Cheat-sheet des commandes

### 18.1 Commandes principales

| Commande | Ce qu'elle fait |
|---|---|
| `dbt --version` | Version de dbt-core et des adaptateurs |
| `dbt init <projet>` | Crée un nouveau projet (assistant) |
| `dbt debug` | Vérifie `profiles.yml`, `dbt_project.yml`, connexion, Git |
| `dbt deps` | Installe les packages de `packages.yml` |
| `dbt clean` | Supprime `target/` et `dbt_packages/` (clean-targets) |
| `dbt parse` | Analyse le projet et vérifie la syntaxe/YAML sans toucher la base |
| `dbt compile` | Génère le SQL compilé dans `target/compiled/` (rien n'est exécuté) |
| `dbt run` | Construit les **modèles** |
| `dbt seed` | Charge les **CSV** |
| `dbt snapshot` | Exécute les **snapshots** |
| `dbt test` | Lance les **tests** |
| `dbt build` | **seed + run + snapshot + test** dans l'ordre du DAG (la commande à privilégier) |
| `dbt show -s <modele>` | Exécute le modèle et **affiche un aperçu** du résultat (sans créer d'objet) |
| `dbt show --inline "select ..."` | Prévisualise une requête ad hoc (Jinja accepté) |
| `dbt ls -s <selecteur>` | **Liste** les nœuds sélectionnés (pour vérifier une sélection avant de lancer) |
| `dbt docs generate` / `dbt docs serve` | Génère / sert la documentation |
| `dbt source freshness` | Vérifie la fraîcheur des sources |
| `dbt run-operation <macro> --args "{...}"` | Exécute une macro seule |
| `dbt retry` | Relance la dernière commande **à partir des nœuds en échec** |
| `dbt clone` | Clone des objets d'un autre environnement (zero-copy clone si supporté) |

### 18.2 Sélection de nœuds (`--select` / `-s`, `--exclude`)

| Syntaxe | Sélectionne |
|---|---|
| `-s store_performance` | Un modèle |
| `-s store_performance customer_revenu` | Plusieurs (espace = **union**) |
| `-s +store_performance` | Le modèle et **tous ses parents** (amont) |
| `-s store_performance+` | Le modèle et **tous ses enfants** (aval) |
| `-s +store_performance+` | Amont + aval |
| `-s 1+store_performance` | Parents directs seulement (profondeur 1) |
| `-s @orders` | Le modèle, ses enfants **et tous les parents de ses enfants** (utile en CI) |
| `-s models/gold` ou `-s path:models/gold` | Tout un dossier |
| `-s tag:daily` | Par tag |
| `-s tag:daily,tag:finance` | Virgule = **intersection** (les deux tags) |
| `-s source:bronze+` | Tout ce qui dépend des sources bronze |
| `-s config.materialized:table` | Par config |
| `-s resource_type:snapshot` / `--resource-type test` | Par type de ressource |
| `-s test_type:singular` | Tests singuliers |
| `-s state:modified+ --state <dossier>` | Ce qui a changé par rapport à un manifest (Slim CI) |
| `-s result:error+ --state target` | Ce qui a échoué au dernier run, et l'aval |
| `--exclude models/example` | Exclure |
| `-s exposure:mon_dashboard` | Une exposure (avec `+` pour ses dépendances) |

### 18.3 Options utiles

| Option | Effet |
|---|---|
| `--target prod` / `-t prod` | Utilise une autre cible de `profiles.yml` |
| `--vars "{cle: valeur}"` | Surcharge des variables |
| `--full-refresh` | Reconstruit entièrement les incrémentaux et les seeds |
| `--threads 8` | Parallélisme |
| `--fail-fast` / `-x` | S'arrête à la première erreur |
| `--debug` / `-d` | Logs détaillés (requêtes SQL) |
| `--warn-error` | Les warnings deviennent des erreurs (CI stricte) |
| `--profiles-dir <dossier>` | Autre emplacement de `profiles.yml` |
| `--project-dir <dossier>` | Lancer dbt depuis un autre dossier |
| `--defer --state <dossier>` | Lire les parents non construits depuis un autre environnement |
| `--store-failures` | (test) Stocke les lignes en échec dans une table |
| `--empty` (≥1.8) | Construit les modèles avec 0 ligne (valide le SQL rapidement) |

### 18.4 Recettes du quotidien

```powershell
# Je travaille sur un modèle : je le construis avec ses parents, puis je teste ses enfants
dbt build -s +store_performance
dbt build -s store_performance+

# Je veux voir le SQL généré par ma macro
dbt compile -s profit_uk
Get-Content target\compiled\TP_BI_dbt\models\gold\profit_uk.sql

# Aperçu rapide du résultat
dbt show -s store_performance --limit 20

# Un run a échoué au milieu : je relance seulement ce qui a échoué
dbt retry

# Repartir de zéro (packages + artefacts)
dbt clean; dbt deps; dbt build

# Quel est l'impact si je modifie orders ?
dbt ls -s orders+
```

---

## 19. Revue critique du TP : bugs et améliorations

Relire son propre code d'un œil critique est **exactement** ce qu'on attend en revue de code (Pull Request). Voici ce qu'il faudrait corriger :

### 🔴 Bug 1 : la macro de profit ignore son paramètre `table_name`
`macros/generate_profit_model.sql` lit toujours `source('training', 'sales_us')`. Résultat : **`profit_uk` et `profit_india` contiennent les ventes US**. De plus `profit_india` passe `'training.sales_india'` alors que la source s'appelle `sales_in`.

```sql
-- correction de la macro
{% macro generate_profit_model(table_name, rate_var) %}
{% set eur_rate = var(rate_var, 1) %}
select
    sales_date,
    sum(quantity_sold * unit_sell_price)                         as total_revenue,
    sum(quantity_sold * unit_purchase_cost)                      as total_cost,
    sum(quantity_sold * (unit_sell_price - unit_purchase_cost))  as total_profit,
    round(sum(quantity_sold * (unit_sell_price - unit_purchase_cost)) * {{ eur_rate }}, 2) as total_profit_eur
from {{ source('training', table_name) }}
group by sales_date
{% endmacro %}
```
```sql
-- models/gold/profit_us.sql
{{ generate_profit_model('sales_us', 'eur_rate_us') }}
-- models/gold/profit_uk.sql
{{ generate_profit_model('sales_uk', 'eur_rate_uk') }}
-- models/gold/profit_india.sql
{{ generate_profit_model('sales_in', 'eur_rate_in') }}
```

### 🔴 Bug 2 : taux de change faux
`dbt_project.yml` a `0.08906` pour les trois pays (un zéro en trop, et la même valeur partout). Valeurs du lab : `eur_rate_us: 0.8906`, `eur_rate_uk: 1.1777`, `eur_rate_in: 0.00926`.

### 🟠 Tables en dur au lieu de `source()`
`view_customers`, `view_orders` et `view_orders_items` lisent `bronze.customers` en dur. Conséquences : pas de lien avec les sources dans le lineage, pas de tests de source possibles, pas de tests unitaires, code non portable entre environnements. Il faut déclarer une source `bronze` (cf. §12.2) et écrire `from {{ source('bronze', 'customers') }}`.

### 🟠 `generate_schema_name` non surchargé
Les objets sont créés dans `bronze_silver` et `bronze_gold` au lieu de `silver` et `gold` (cf. §7.4). Le lab 4 demande de créer `macros/generate_schema_name.sql`.

### 🟠 Organisation des dossiers
- Les vues `view_*` sont à la racine de `models/`, alors que `dbt_project.yml` prévoit une config pour un dossier `bronze/` qui n'existe pas. Les déplacer dans `models/bronze/` (ou `models/staging/`).
- La config `training:` dans `dbt_project.yml` ne correspond à aucun dossier.
- Les modèles `models/example/` de `dbt init` peuvent être supprimés.
- Convention dbt Labs : `stg_bronze__customers`, `stg_bronze__orders`, `fct_orders`, `dim_customers`…

### 🟡 `count(it.orderid)` compte des lignes, pas des commandes
Dans `table_fact_orders`, une commande à 3 articles compte pour 3. Pour un « nombre de commandes » : `count(distinct ord.orderid)`.

### 🟡 Portabilité SQL
- Les chaînes entre guillemets doubles (`"En cours"`, `" "`) fonctionnent en MySQL, mais **pas** en Postgres/Snowflake/BigQuery (où `"..."` désigne un identifiant). Toujours utiliser des **guillemets simples** pour les chaînes.
- `concat(firstname, ' ', lastname)` renvoie `NULL` si un des deux est `NULL` : préférer `concat_ws(' ', firstname, lastname)`.

### 🟡 Pas de tests ni de documentation
Labs 9 et 10 à faire : ajouter des `.yml` avec descriptions et tests (cf. §12 et §13).

### 🟡 Hygiène Git
`dbt_packages/` est versionné (cf. `git ls-files`). Ajouter un `.gitignore` :
```gitignore
target/
dbt_packages/
logs/
.venv/
dbt_venv/
```
puis retirer du suivi sans supprimer les fichiers locaux :
```powershell
git rm -r --cached dbt_packages
git commit -m "Retire dbt_packages du suivi Git"
```
Garder `package-lock.yml` versionné (il fige les versions des packages).

### 🟡 Commentaires `-- SQLBook: Code`
Ajoutés par une extension VS Code ; inutiles dans le code, à retirer.

---

## 20. Bonnes pratiques en entreprise

### Code et structure
- **Jamais de nom de table en dur** : `source()` pour le brut, `ref()` pour le reste.
- **Staging** : 1 modèle par table source, renommage/typage seulement, matérialisé en `view`.
- **Marts** : tables (ou incrémentaux), nommés par entité métier (`fct_orders`, `dim_customers`), organisés par domaine (`marts/finance/`, `marts/marketing/`).
- **Un fichier YAML par dossier** (`_stg_bronze__models.yml`, `_bronze__sources.yml`).
- **Définir le grain** de chaque modèle : « une ligne = un client », « une ligne = une ligne de commande ». Le tester avec `unique` sur la clé.
- CTE en haut, un `final` en bas, **mots-clés SQL en minuscules**, une colonne par ligne, alias explicites.
- Ne pas faire `select *` dans les marts : lister les colonnes (le schéma reste stable).

### Qualité
- **Au minimum** : `unique` + `not_null` sur chaque clé primaire, `relationships` sur les clés étrangères, `accepted_values` sur les codes/statuts.
- Tests de source + `source freshness` pour détecter les problèmes **en amont**.
- `severity: warn` pour ce qui ne doit pas bloquer la prod.

### Collaboration
- **Une branche par tâche**, Pull Request, relecture par un collègue, CI qui lance `dbt build` sur les modèles modifiés.
- Messages de commit clairs, PR petites et ciblées.
- `profiles.yml` et les secrets **jamais dans Git** : `env_var()`.
- Documenter **en même temps** que le code (description de modèle + colonnes clés).

### Performance et coûts (entrepôts cloud facturés au calcul)
- Vues pour le léger, tables pour ce que la BI interroge, incrémental pour les gros volumes.
- En dev, limiter les données (`{% if target.name == 'dev' %} where date >= ... {% endif %}`).
- `dbt build -s state:modified+` plutôt que tout reconstruire.

### Les connaissances SQL attendues d'un junior
`JOIN` (inner/left/full), `GROUP BY` / `HAVING`, `CASE WHEN`, CTE, **fonctions de fenêtre** (`row_number`, `rank`, `lag`, `sum() over`), `COALESCE`, gestion des `NULL`, dédoublonnage, dates. Côté modélisation : **schéma en étoile** (faits/dimensions), **grain**, **SCD 1/2**, clés naturelles vs clés techniques (surrogate keys).

---

## 21. Dépannage : erreurs fréquentes

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Could not find profile named 'X'` | Nom de `profile:` ≠ clé dans `profiles.yml`, ou fichier mal placé | Vérifier `~/.dbt/profiles.yml`, lancer `dbt debug` |
| `dbt` non reconnu | venv non activé | `.\dbt_venv\Scripts\Activate.ps1` |
| Script d'activation bloqué | Politique d'exécution PowerShell | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `Model 'x' depends on a node named 'y' which was not found` | Faute de frappe dans `ref()`, ou modèle désactivé/supprimé | Vérifier le nom du fichier (sans `.sql`) |
| `dbt_utils is undefined` | Packages non installés | `dbt deps` |
| `Found a cycle` | Dépendance circulaire | Revoir les `ref()` : extraire la partie commune dans un modèle intermédiaire |
| Erreur de syntaxe SQL obscure | Jinja mal compilé, `;` en fin de modèle | `dbt compile -s modele` et lire `target/compiled/...` |
| Tables créées dans `bronze_gold` au lieu de `gold` | Comportement par défaut de `generate_schema_name` | Surcharger la macro (§7.4) |
| Le snapshot n'enregistre pas le changement | `updated_at` non modifié (stratégie timestamp) | Mettre à jour `updated_at` ou passer en stratégie `check` |
| Seed qui plante après modification du CSV | Colonnes changées | `dbt seed --full-refresh` |
| Incrémental qui ne prend pas une nouvelle colonne | `on_schema_change: ignore` par défaut | `--full-refresh` ou `on_schema_change='append_new_columns'` |
| `--vars` mal interprété sous PowerShell | Guillemets JSON mangés par PowerShell | Utiliser le format YAML : `--vars "{cle: valeur}"` |
| Port 8080 déjà utilisé (`docs serve`) | Autre service | `dbt docs serve --port 8081` |

Réflexe général : **lire `logs/dbt.log`**, relancer avec `--debug`, regarder `target/run/...` pour le SQL exact envoyé.

---

## 22. Questions d'entretien (avec réponses)

**1. C'est quoi dbt ?**
Un outil de transformation (le « T » de l'ELT) qui permet d'écrire des transformations en SQL + Jinja, de les organiser en DAG, de les tester, de les documenter et de les versionner. Le calcul est exécuté par l'entrepôt.

**2. ETL vs ELT ?**
ETL transforme avant le chargement sur un serveur dédié ; ELT charge le brut dans l'entrepôt puis transforme dedans, en SQL. ELT profite de la puissance de l'entrepôt cloud et conserve le brut.

**3. Différence entre `ref()` et `source()` ?**
`source()` pointe vers une table brute non gérée par dbt (déclarée en YAML) ; `ref()` pointe vers un objet construit par dbt (modèle, seed, snapshot). Les deux créent des dépendances dans le DAG et résolvent le bon schéma.

**4. Les matérialisations et quand les utiliser ?**
View (léger, toujours à jour), table (rapide à lire, reconstruite à chaque run), incremental (gros volumes, ne traite que le delta), ephemeral (CTE injectée, pas d'objet), materialized view.

**5. Comment fonctionne un modèle incrémental ?**
Au premier run, table complète. Ensuite `is_incremental()` est vrai : on filtre les lignes nouvelles (ex. `updated_at > max(updated_at) from {{ this }}`) et on les insère/fusionne via `unique_key`. `--full-refresh` pour reconstruire.

**6. C'est quoi un snapshot ? Stratégies ?**
Historisation SCD type 2 : chaque changement crée une nouvelle ligne avec `dbt_valid_from` / `dbt_valid_to`. Stratégies `timestamp` (colonne `updated_at`) et `check` (comparaison de colonnes).

**7. Seed vs source ?**
Seed = petit CSV statique versionné dans le projet, chargé par dbt. Source = table brute chargée par un outil externe.

**8. Comment marche un test dbt ?**
C'est une requête qui renvoie les lignes en erreur ; 0 ligne = succès. Génériques (`unique`, `not_null`, `accepted_values`, `relationships`) en YAML, singuliers en `.sql`, tests unitaires depuis 1.8.

**9. `dbt run` vs `dbt build` ?**
`run` ne construit que les modèles. `build` fait seeds + modèles + snapshots + tests dans l'ordre du DAG, et saute les enfants d'un nœud dont un test échoue.

**10. C'est quoi une macro ? Un exemple ?**
Une fonction Jinja réutilisable. Ex. : convertir des centimes en euros, générer un modèle par pays (`generate_profit_model`), surcharger `generate_schema_name`.

**11. Pourquoi mes tables vont dans `dev_gold` et pas `gold` ?**
`generate_schema_name` concatène par défaut le schéma du target et le schéma custom, pour isoler les développeurs. On la surcharge si on veut un autre comportement.

**12. Comment sélectionner un modèle et tout ce qui en dépend ?**
`dbt build -s mon_modele+` ; ses parents : `+mon_modele`.

**13. C'est quoi le Slim CI ?**
En CI, ne construire que les modèles modifiés et leurs enfants (`state:modified+`) en comparant au `manifest.json` de prod, avec `--defer` pour lire les parents depuis la prod.

**14. Contrat vs test ?**
Le contrat vérifie la structure (colonnes, types) **avant** de créer l'objet et bloque la création ; le test vérifie les données **après** construction.

**15. Comment dédoublonner une table ?**
`row_number() over (partition by <clé> order by updated_at desc) = 1`, ou `dbt_utils.deduplicate`.

**16. Comment gérer les secrets ?**
Jamais dans Git : `env_var('DBT_PASSWORD')` dans `profiles.yml`, variables d'environnement ou coffre-fort de secrets (dbt Cloud, CI).

**17. Qu'est-ce que le grain d'une table ?**
Ce que représente une ligne (« une ligne par commande et par jour »). On le garantit avec un test `unique` sur la clé correspondante.

**18. Un modèle prend 40 min, que fais-tu ?**
Regarder le SQL compilé et le plan d'exécution, passer en incrémental, matérialiser en table des étapes intermédiaires coûteuses, partitionner/clusteriser (selon l'entrepôt), réduire les données lues, éviter les `select *` et les jointures inutiles.

**19. Que se passe-t-il si je renomme un modèle ?**
dbt crée l'objet sous le nouveau nom ; l'ancien reste en base (à nettoyer à la main) ; les `ref()` vers l'ancien nom cassent à la compilation.

**20. dbt Core vs dbt Cloud ?**
Core : CLI open-source gratuite, l'orchestration est à ta charge. Cloud : SaaS payant avec IDE web, planification, CI intégrée, environnements, Semantic Layer, Explorer.

---

## 23. Glossaire

| Terme | Définition |
|---|---|
| **Adaptateur** | Plugin qui permet à dbt de parler à une base (dbt-mysql, dbt-snowflake…) |
| **Analytics Engineer** | Rôle qui applique le génie logiciel aux transformations analytiques |
| **Artefacts** | Fichiers générés dans `target/` (`manifest.json`, `run_results.json`, `catalog.json`) |
| **CTE** | Sous-requête nommée avec `WITH` |
| **DAG** | Graphe orienté acyclique des dépendances entre nœuds |
| **Defer** | Utiliser les objets d'un autre environnement pour les parents non construits |
| **Exposure** | Déclaration d'un usage aval (dashboard, app) dans le lineage |
| **Grain** | Ce que représente une ligne d'une table |
| **Hook** | SQL exécuté avant/après un nœud ou une commande |
| **Jinja** | Moteur de templates utilisé par dbt pour rendre le SQL dynamique |
| **Lineage** | Traçabilité des données de la source jusqu'à la consommation |
| **Macro** | Fonction Jinja réutilisable |
| **Matérialisation** | Façon dont un modèle est persisté (view, table, incremental, ephemeral…) |
| **Modèle** | Fichier `.sql` contenant un `SELECT` ; devient un objet en base |
| **Nœud** | Toute ressource du DAG : modèle, seed, snapshot, test, source, exposure |
| **Package** | Projet dbt réutilisable installé via `dbt deps` |
| **Profile / Target** | Configuration de connexion / environnement choisi (dev, prod) |
| **SCD** | Slowly Changing Dimension : gestion de l'historique d'une dimension |
| **Seed** | CSV statique chargé en table |
| **Semantic Layer** | Couche de définition centralisée des métriques (MetricFlow) |
| **Snapshot** | Table d'historique SCD2 gérée par dbt |
| **Source** | Table brute déclarée en YAML, non construite par dbt |
| **Surrogate key** | Clé technique (souvent un hash) qui remplace une clé naturelle composite |

---

## 24. Ressources

- Documentation officielle : https://docs.getdbt.com
- Structure de projet recommandée : https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview
- Syntaxe de sélection : https://docs.getdbt.com/reference/node-selection/syntax
- Matérialisations : https://docs.getdbt.com/docs/build/materializations
- Snapshots : https://docs.getdbt.com/docs/build/snapshots
- Tests : https://docs.getdbt.com/docs/build/data-tests · Tests unitaires : https://docs.getdbt.com/docs/build/unit-tests
- Schémas personnalisés : https://docs.getdbt.com/docs/build/custom-schemas
- Packages : https://hub.getdbt.com
- Cours gratuits **dbt Learn** (dbt Fundamentals, etc.) : https://learn.getdbt.com
- Certification **dbt Analytics Engineering** : un vrai plus sur un CV junior
- Communauté : Slack dbt (https://www.getdbt.com/community), Discourse (https://discourse.getdbt.com)
- Dépôt du cours : https://github.com/cedricbthelio/formation_dbt

---

### Plan de révision express (la veille)

1. Savoir redessiner le **DAG du TP** (§5.2) et expliquer chaque couche bronze/silver/gold.
2. Connaître par cœur : **matérialisations**, **`ref` vs `source`**, **hiérarchie de config**, **les 4 tests génériques**, **les 2 stratégies de snapshot**.
3. Savoir écrire de tête : un modèle avec CTE + `config`, un `sources.yml` avec tests, une macro simple, un snapshot, un modèle incrémental.
4. Maîtriser les commandes : `deps`, `seed`, `run`, `test`, `build`, `snapshot`, `compile`, `docs generate/serve`, `show`, et la sélection `+modele+`, `tag:`, `path:`.
5. Pouvoir expliquer **les bugs du §19** : c'est le genre de chose qu'on attend en revue de code.

# Système d’extraction automatisée (Données Multimodales : Texte + Image)

Dans ce projet nous concevons un **système d’extraction automatisée** permettant de récupérer des publications (articles ou posts) incluant à la fois du **texte** et des **images**, à partir de sources accessibles (flux RSS/HTML, API REST JSON et dataset), puis de les valider, nettoyer et sauvegarder dans des formats structurés (**JSON** et **CSV**).

---

## 1. Sources de données identifiées (Étape 1)

| Source | Type | Modalités | Format natif | Langue(s) | Qualité des labels | Méthode d'extraction | Statut pipeline |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **FakeNewsNet** | Dataset | Texte, Images, Métadonnées sociales | CSV + JSON | Anglais | **Très élevée** (PolitiFact, GossipCop) | Script Python officiel + API / Scraping ciblé |  |
| **Fakeddit** | Dataset (Reddit / Kaggle) | Texte (titres, commentaires), Images | TSV + URLs d'images | Anglais | **Élevée** (labels 2, 3 et 6 classes) | Lecture streaming TSV + Reservoir Sampling + `requests` | **Implémenté (`fakeddit`)** |
| **NewsData.io** | API d'actualités | Texte, Images, Métadonnées | JSON (API REST) | Multilingue (dont FR) | **Moyenne** (non labellisé fake/vrai par défaut) | API REST (`requests`) | **Implémenté (`newsdata_api`)** |
| **Flux RSS Fact-Checking (AFP Factuel / Les Décodeurs)** | Flux médias officiels | Texte, Images, URLs | XML / RSS + HTML | Français | **Très élevée** (journalistes fact-checkers) | `feedparser` + `BeautifulSoup` | **Implémenté (`rss_les_decodeurs`, `rss_afp_factuel`)** |
| **Reddit (via API officielle)** | Réseau social | Texte, Images, Vidéos, Métadonnées | JSON (API REST) | Multilingue (maj. EN) | **Variable** (faible supervision par subreddit) | API REST officielle via `PRAW` |  |

---

## 2. Architecture du pipeline 

Le code suit une séparation stricte des responsabilités (**connexion → parsing → nettoyage → vérification d'images → sauvegarde**) :

```text
src/data_extractor/
├── domain/
│   ├── exceptions.py         # Exceptions métier et configuration (ValidationError, ConfigurationError)
│   ├── models.py             # Modèles extraction : MultimodalRecord, ImageAsset, ExtractionConfig
│   ├── validators.py         # Allowlists (regex CLI, domaines, MIME images) et protection anti-SSRF
│   ├── cleaner.py            # Nettoyage HTML/texte, normalisation ISO-8601 UTC, hachage PII SHA-256
│   ├── transform_models.py   # Modèles transformation : TransformedRecord, TransformConfig, TransformReport
│   ├── transformers.py       # Fonctions modulaires : nettoie_texte(), normalise_date(), mappe_label(), valide_image()...
│   └── kpi.py                # Moteur KPI (Précision, Rapidité, Coût) et seuils d'alerte
├── infrastructure/
│   ├── env.py                # Chargement sécurisé .env et contrôle de PII_HASH_SALT
│   ├── logging_config.py     # Logs structurés avec masquage automatique des secrets (apikey, Bearer) et PII
│   ├── http_client.py        # Client HTTP (retries, timeouts, rate limiting, robots.txt, redirections anti-SSRF)
│   ├── crypto.py             # Chiffrement applicatif authentifié (Fernet : AES + HMAC-SHA256)
│   ├── db_loader.py          # Chargeur PostgreSQL 18 (requêtes 100 % paramétrées, batching, idempotent)
│   ├── kpi_reader.py         # Lecture KPI en lecture seule (PostgreSQL ml_reader + pg_database_size + local)
│   ├── extractors/
│   │   ├── base.py             # Interface commune BaseExtractor (connect -> parse -> clean)
│   │   ├── factory.py          # Fabrique unique d'extracteurs partagée entre CLI et Airflow
│   │   ├── rss_factcheck.py    # Extracteur RSS + HTML (Les Décodeurs / AFP Factuel) avec fallback og:image
│   │   ├── newsdata_api.py     # Extracteur API REST NewsData.io (clé env, pagination nextPage contrôlée)
│   │   └── fakeddit_dataset.py # Extracteur streaming TSV Fakeddit (Reservoir Sampling stratifié 50/50)
│   ├── storage.py            # Exports extraction (JSON audit + CSV aplati sécurisé)
│   └── transform_io.py       # Lecture sécurisée (JSON/CSV) et export reproductible (JSON + CSV)
├── application/
│   ├── pipeline.py           # Orchestrateur extraction multi-sources tolérant aux pannes
│   ├── transform_pipeline.py # Orchestrateur transformation en 3 étapes : lecture -> traitement -> export
│   └── etl_tasks.py          # Tâches modulaires appelées par les PythonOperator d'Airflow
├── cli.py                    # CLI extraction (`data-extractor`)
└── transform_cli.py          # CLI transformation (`data-transformer`)
.github/
└── workflows/ci.yml          # Pipeline CI GitHub Actions (pytest, mypy, pip-audit, docker compose)
.streamlit/
└── config.toml               # Mode viewer (bouton Deploy masqué, showErrorDetails=none)
dags/
└── multimodal_etl_dag.py     # DAG Apache Airflow (Extract -> Transform -> Quality Gate -> Load PostgreSQL 18)
dashboard/
└── app.py                    # Tableau de bord exécutif Streamlit + Plotly (lisible pour public non technique)
docker/
├── airflow/Dockerfile        # Image Apache Airflow 2.10.4 non-root avec dépendances épinglées
└── postgres/init/01_init_rbac.sh # Schéma physique + rôles RBAC (etl_writer / ml_reader)
docker-compose.yml            # Stack locale isolée Airflow + PostgreSQL 18 (SCRAM-SHA-256, no-new-privileges)
docs/
├── schema_conceptuel.md      # Modèle Conceptuel de Données (MCD Mermaid) + dictionnaire métier & rôle IA
└── plan_monitoring.md        # Plan de monitoring en production (KPI, seuils d'alerte, fréquences, runbook)
```

---

## 3. Installation et Configuration

### Prérequis
- Python **3.12+** (testé en local sur **3.15** et dans Docker Airflow sur **3.12**) et **`uv`** (dépendances strictement épinglées dans `pyproject.toml` et exportées exhaustivement dans `requirements.txt`).

```powershell
# Synchroniser l'environnement virtuel
uv sync
```

### Variables d'environnement (aucun secret codé en dur)
Copiez `.env.example` en `.env` (ce dernier est ignoré par `.gitignore`) :

```powershell
Copy-Item .env.example .env
```

Renseignez les 3 blocs décrits dans `.env.example` :
- **Extraction & Transformation** : `NEWSDATA_API_KEY` *(optionnel)*, `PII_HASH_SALT`, `LOG_LEVEL`, `EXTRACTOR_USER_AGENT`.
- **Chiffrement & PostgreSQL 18 (RBAC)** : `DATA_ENCRYPTION_KEY` (clé Fernet), `POSTGRES_ADMIN_*`, `POSTGRES_DB`, `ETL_WRITER_*`, `ML_READER_*`, `DB_*`.
- **Apache Airflow UI** : `AIRFLOW_FERNET_KEY`, `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_EMAIL`.

---

## 4. Utilisation automatisée (CLI)

Le pipeline est conçu pour tourner **sans aucune intervention manuelle** (terminal, cron, Planificateur de tâches Windows ou CI/CD).

```powershell
# 1. Extraction par défaut : flux RSS Fact-Checking publics (sans clé API)
uv run data-extractor

# 2. Extraction RSS + téléchargement local des images valides (uniquement les articles avec image exploitable)
uv run data-extractor `
  --sources rss_les_decodeurs rss_afp_factuel `
  --max-items 15 `
  --download-images `
  --only-with-accessible-image `
  --output-dir data/factcheck_run

# 3. Extraction multi-sources complète (RSS + API NewsData.io + Fakeddit si présent)
uv run data-extractor `
  --sources all `
  --language fr `
  --query "désinformation" `
  --max-items 10 `
  --download-images

# 4. Extraction supervisée Fakeddit (échantillonnage stratifié 50% fake / 50% real reproductible)
uv run data-extractor `
  --sources fakeddit `
  --fakeddit-split validate `
  --max-items 20 `
  --seed 42 `
  --only-with-accessible-image `
  --output-dir data/output_fakeddit

# 5. Gros volume Fakeddit (ex. 5 000 articles ou --max-items 0 pour tout le split, sans requêtes HEAD HTTP)
uv run data-extractor `
  --sources fakeddit `
  --fakeddit-split validate `
  --max-items 5000 `
  --skip-image-check `
  --output-dir data/output_large
```

*(Dans Airflow UI, cliquez sur **Trigger DAG w/ config** sur `multimodal_etl_pipeline` et passez par exemple `{"sources": ["rss_les_decodeurs", "fakeddit"], "max_items": 2000, "skip_image_check": true}` pour charger des milliers de lignes par lots dans PostgreSQL 18.)*

### Structure des sorties générées
Dans le dossier `--output-dir` (par défaut `data/output/`) :
- **`dataset.json`** : schéma versionné (`schema_version: "1.0"`), horodatage UTC, rapport d'audit par source (`sources_summary`) et liste complète des `records` avec toutes les métadonnées d'images (`url`, `accessible`, `status_code`, `content_type`, `content_length`, `local_path`, `error`).
- **`dataset.csv`** : vue tabulaire prête pour l'analyse exploratoire (`pandas`, tableurs), avec protection contre l'injection de formules CSV.
- **`images/`** *(si `--download-images`)* : images téléchargées en streaming, nommées de façon déterministe (`<record_id>_<index>.<ext>`) avec plafond strict de taille (`10 Mio` par image).
- **`logs/extraction.log`** : journal d'audit expurgé des clés API, jetons Bearer et adresses e-mail.

### Pipeline de transformation 

Une fois les données brutes extraites, lancez le pipeline de transformation (`data-transformer`) :

```powershell
# Transformation complète (nettoyage, normalisation, mapping, génération de colonnes, contrôle texte-image)
uv run data-transformer --input data/output/dataset.json --output-dir data/processed

# Filtrer uniquement les publications avec couple texte-image valide (prêt pour entraînement multimodal)
uv run data-transformer `
  --input data/output/dataset.json `
  --output-dir data/processed `
  --only-multimodal `
  --min-text-words 5
```

Sorties générées dans `--output-dir` (`data/processed/`) :
- **`dataset_transformed.json`** : schéma versionné, `reproducibility_hash` (SHA-256 déterministe), rapport d'audit qualité (`taux_association_texte_image_valide`, `repartition_labels`, doublons, rejets) et enregistrements transformés.
- **`dataset_transformed.csv`** : table de 28 colonnes normalisées en français (protection anti-injection CSV).
- **`logs/transformation.log`** : journalisation complète des 3 étapes (lecture, traitement, export).

### Modèle Conceptuel de Données (MCD)
Le schéma conceptuel complet en Mermaid (entités métier, cardinalités, règles d'intégrité, flux de transformation et dictionnaire des 28 champs aligné sur l'usage IA) est documenté dans **[docs/schema_conceptuel.md](docs/schema_conceptuel.md)**.

### Orchestration ETL Apache Airflow & PostgreSQL 18 sécurisé 

Le DAG **[dags/multimodal_etl_dag.py](dags/multimodal_etl_dag.py)** (`multimodal_etl_pipeline`) automatise l'ensemble du flux en **4 `PythonOperator` modulaires** :
1. **`extract_multimodal_data`** : exécute l'extraction (par défaut `rss_les_decodeurs` + `fakeddit`, personnalisable via `dag_run.conf` pour inclure `newsdata_api`).
2. **`transform_and_validate_data`** : réutilise directement `TransformationPipeline` de l'Étape 3 (`lecture` → `traitement` → `export`).
3. **`quality_gate_check`** : contrôle qualité bloquant avant écriture en base.
4. **`load_to_postgres_db`** : chiffre les colonnes sensibles (`url_article_enc`, `auteur_hash_enc`) via Fernet (`cryptography`) et charge les tables `sources_media`, `publications` et `executions_etl` de façon idempotente (`ON CONFLICT DO UPDATE`) avec le rôle à moindre privilège **`etl_writer`**.

#### Démarrage local (Docker Compose)
1. Complétez votre `.env` à partir de `.env.example` (générez 2 clés Fernet distinctes pour `DATA_ENCRYPTION_KEY` et `AIRFLOW_FERNET_KEY`) :
   ```powershell
   uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
2. Démarrez la stack sécurisée (**PostgreSQL 18** + **Airflow 2.10.4**) :
   ```powershell
   docker compose up -d --build
   ```
3. Ouvrez **Airflow UI** sur **http://localhost:8080** (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`), activez et déclenchez `multimodal_etl_pipeline` (captures d'écran & logs).
4. Vérifiez le contrôle d'accès **RBAC** et le chiffrement dans PostgreSQL 18 :
   ```powershell
   # Le rôle ml_reader peut lire les publications (et constater le chiffrement Fernet gAAAAA...)
   docker compose exec postgres_warehouse psql -U ml_reader -d multimodal_warehouse -c "SELECT id_publication, label_normalise, LEFT(url_article_enc, 12) AS url_enc FROM publications LIMIT 5;"

   # Vérification sécurité : ml_reader se voit refuser toute écriture/suppression (permission denied)
   docker compose exec postgres_warehouse psql -U ml_reader -d multimodal_warehouse -c "DELETE FROM publications;"
   ```

### Tableau de bord KPI (Streamlit) & Plan de Monitoring (Étape 5)

Le tableau de bord **[dashboard/app.py](dashboard/app.py)** (Streamlit + Plotly) présente les KPI **Précision**, **Rapidité** et **Coût** dans une interface conçue pour un **public non technique** (feu tricolore global, jauges, graphiques interactifs). Il se connecte automatiquement à PostgreSQL 18 via le rôle **lecture seule `ml_reader`** (sans jamais lire les colonnes chiffrées) ou bascule sur les fichiers locaux (`data/airflow_runs/`, `data/processed/`) si Docker est arrêté.

```powershell
# Lancer le tableau de bord KPI en local (http://localhost:8501)
uv run streamlit run dashboard/app.py
```

La stratégie complète de supervision en production (catalogue KPI, seuils 🟢/🟠/🔴, fréquences de contrôle, gestion des erreurs et runbook d'incident) est documentée dans **[docs/plan_monitoring.md](docs/plan_monitoring.md)**.

---

## 5. Qualité, Tests hors-ligne & Sécurité (DevSecOps)

### Tests unitaires et d'intégration (100 % hors-ligne, zéro coût API)
Tous les appels réseau (XML/RSS, HTML, JSON, réponses d'images, `robots.txt`) sont isolés via des mocks :

```powershell
# Exécuter la suite de tests TDD
.venv\Scripts\pytest.exe -v

# Vérification du typage statique strict (code, tests, DAG Airflow et dashboard)
.venv\Scripts\mypy.exe src tests dags dashboard
```

### Intégration Continue (GitHub Actions)
À chaque `push` ou `pull_request` sur GitHub, la pipeline **[.github/workflows/ci.yml](.github/workflows/ci.yml)** (`permissions: contents: read`) exécute automatiquement :
1. **Tests & Typage** sur **Python 3.12** (Airflow) et **Python 3.15** (local) : `uv sync --locked`, `pytest -v` (115 tests hors-ligne) et `mypy src tests dags dashboard`.
2. **Sécurité & Docker** : audit SCA `uvx pip-audit -r requirements.txt`, vérification LF de `01_init_rbac.sh` et validation syntaxique de `docker-compose.yml`.

### Mesures de sécurité & conformité implémentées
- **Légalité & éthique de collecte** : consultation et mise en cache de `robots.txt`, *rate limiting* par domaine (`--rate-limit`), *retries* exponentiels respectant l'en-tête `Retry-After`, et `User-Agent` explicite.
- **Protection anti-SSRF & TLS** : seules les URLs `https://` publiques sont acceptées ; les hôtes locaux (`localhost`, `127.0.0.1`, `169.254.169.254`, plages privées RFC 1918) et domaines hors liste blanche sont bloqués avant tout appel réseau.
- **Vérification sûre des images** : requête `HEAD` (avec repli `GET` en streaming si `403/405`), liste blanche de types MIME bitmap (`jpeg`, `png`, `webp`, `gif` — `svg+xml` exclu), et contrôle strict de la taille maximale en mémoire et sur disque.
- **Vie privée (RGPD) & secrets** : aucun secret codé en dur, pseudonymisation SHA-256 salée des auteurs, filtre de logs `SensitiveDataFilter`, neutralisation anti-injection CSV et sérialisation sûre (JSON/CSV uniquement, zéro `pickle`).
- **Audit SCA des dépendances** : vérifiez régulièrement les vulnérabilités connues avec :
  ```powershell
  uvx pip-audit -r requirements.txt
  ```

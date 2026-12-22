# Plan de Monitoring & Observabilité en Production — Pipeline ETL Multimodal

Ce document définit la stratégie de surveillance opérationnelle, qualité et sécurité du pipeline automatisé **Apache Airflow (`multimodal_etl_pipeline`, planifié `@daily`) → PostgreSQL 18 (`multimodal_warehouse`) → Tableau de bord Streamlit (`dashboard/app.py`)**.

---

## 1. Architecture d'observabilité (alignée sur les automatisations)

```mermaid
flowchart LR
    AF["Airflow Scheduler (@daily, retries=1, max_active_runs=1)"] --> T1["1. extract_multimodal_data"]
    T1 --> T2["2. transform_and_validate_data"]
    T2 --> T3["3. quality_gate_check (bloquant)"]
    T3 --> T4["4. load_to_postgres_db (role etl_writer + Fernet)"]
    T1 & T2 & T3 & T4 --> LOG["Logs sanitises (SensitiveDataFilter : 0 secret/PII)"]
    T4 --> PG["PostgreSQL 18 (table executions_etl JSONB + publications)"]
    PG -- "Role lecture seule ml_reader" --> ST["Tableau de bord KPI Streamlit (dashboard/app.py)"]
    T3 -- "QualityGateError / Echec tache" --> AL["Alerting (Airflow UI / Email / Slack / Webhook)"]
    ST --> AL
```

### Principes clés d'alignement avec nos automatisations
- **Planification** : DAG Airflow `multimodal_etl_pipeline` cadencé en **`@daily`** avec `catchup=False`, `max_active_runs=1` et `retries=1` (délai `2 min`).
- **Barrière qualité automatisée** : la tâche `quality_gate_check` lève `QualityGateError` et **bloque le chargement PostgreSQL** si un lot est vide ou dégradé.
- **Audit immuable** : chaque exécution réussie écrit une ligne d'audit dans `executions_etl` contenant `run_id`, `reproducibility_hash` (SHA-256), volumes, `task_durations` et le rapport JSONB complet.
- **Sécurité des journaux & accès** : `SensitiveDataFilter` masque systématiquement clés API, jetons Bearer et e-mails avant écriture ; le tableau de bord Streamlit utilise exclusivement le rôle lecture seule **`ml_reader`** sans jamais lire les colonnes chiffrées (`url_article_enc`, `auteur_hash_enc`).

---

## 2. Catalogue des KPI, Seuils d'Alerte et Actions

Les seuils ci-dessous sont **identiques** à ceux codés dans `src/data_extractor/domain/kpi.py` (`KpiThresholds`) et affichés en temps réel dans le tableau de bord Streamlit :

| Axe | Indicateur (KPI) | Source de mesure | 🟢 Sain (OK) | 🟠 Attention (Warning) | 🔴 Critique (Critical) | Action automatique / humaine |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **Précision** | Taux de données valides (`total_transformes / total_lus`) | `executions_etl` | `>= 90 %` | `75 % – 89 %` | `< 75 %` | Vérifier changements HTML/JSON sur les sources ; inspecter `erreurs` dans `rapport_json` |
| **Précision** | Taux d'association texte-image valide (`multimodaux_complets / total_transformes`) | `executions_etl` | `>= 80 %` | `60 % – 79 %` | `< 60 %` | Vérifier accessibilité CDN / *link rot* ; activer `--only-multimodal` pour les datasets IA |
| **Précision** | Taux d'erreurs / rejets (`rejets_erreurs / total_lus`) | `executions_etl` | `<= 5 %` | `5 % – 15 %` | `> 15 %` | Isoler la source fautive via `logs/extraction.log` ; adapter le parseur correspondant |
| **Rapidité** | Durée totale du cycle ETL (`Extract + Transform + Quality + Load`) | `rapport_json.task_durations` | `<= 60 s` | `61 s – 180 s` | `> 180 s` | Identifier l'étape lente dans l'onglet *Rapidité* ; ajuster `--rate-limit`, timeouts ou taille de lot |
| **Rapidité** | Fraîcheur des données (SLA `@daily`) | `NOW() - MAX(executed_at)` | `<= 26 h` | `26 h – 36 h` | `> 36 h` | Vérifier santé du scheduler Airflow (`docker compose ps`) et relancer manuellement |
| **Coût** | Consommation quota API NewsData.io | Compteur d'appels / `200 req/j` | `<= 70 %` | `70 % – 90 %` | `> 90 %` | Basculer le DAG sur sources gratuites (`rss_les_decodeurs` + `fakeddit`), plafonner `size <= 10` |
| **Coût** | Empreinte stockage disque (`data/` + volume PG) | Taille disque / `pg_database_size` | `<= 500 Mo` | `500 Mo – 2 Go` | `> 2 Go` | Archiver ou purger les anciens dossiers `data/airflow_runs/` (> 30 jours) |
| **Sécurité** | Échecs d'authentification / violations RBAC | Logs PostgreSQL 18 | `0` | `1 – 3 / jour` | `> 3 / jour` | Auditer l'origine des connexions ; vérifier qu'aucune clé n'a fuité |

---

## 3. Fréquence des vérifications & Gouvernance

| Fréquence | Contrôle effectué | Outil / Mécanisme | Responsable |
| :--- | :--- | :--- | :--- |
| **À chaque exécution (`@daily`)** | Succès des 4 tâches Airflow, passage de `quality_gate_check`, insertion `executions_etl` | Apache Airflow Scheduler + logs sanitisés *(alerte externe `on_failure_callback` en évolution section 5)* | Automatique |
| **Quotidienne (matin, 2 min)** | Revue du feu tricolore global (🟢/🟠/🔴) et de la fraîcheur (< 26 h) | Tableau de bord Streamlit (`http://localhost:8501`) + Airflow UI (`http://localhost:8080`) | Data Engineer / Ops |
| **Hebdomadaire** | Analyse de la dérive des labels (`desinformation` / `fiable` / `verifie_factcheck`), taux de liens morts par source, revue des warnings `logs/` | Onglets *Qualité* & *Historique* du dashboard + `logs/airflow/` | Data Engineer + Data Scientist |
| **Mensuelle** | Audit SCA des vulnérabilités (`uvx pip-audit -r requirements.txt`), test de restauration sauvegarde `pg_dump`, revue des accès RBAC, rotation planifiée des clés (`DATA_ENCRYPTION_KEY`, `PII_HASH_SALT`) | CLI sécurité + Docker / PostgreSQL 18 | Data Engineer / AppSec |

---

## 4. Gestion des erreurs et escalade (Runbook opérationnel)

### Cas 1 — Échec isolé d'une source externe (ex. `rss_afp_factuel` en `HTTPError`)
- **Comportement automatisé** : `MultimodalExtractionPipeline` isole l'exception (`try/except`), consigne l'erreur dans `sources_summary` et poursuit les autres sources (**tolérance aux pannes**).
- **Gravité** : 🟠 **Warning** (non bloquant si les autres sources alimentent le lot).
- **Action** : vérifier si le site cible a modifié son URL RSS ou activé une protection anti-bot ; ne jamais contourner un CAPTCHA ou `robots.txt`.

### Cas 2 — Échec de `quality_gate_check` (`QualityGateError`)
- **Comportement automatisé** : Airflow marque le DAG en **échec**, **aucune donnée corrompue n'est chargée** dans PostgreSQL (`load_to_postgres_db` n'est pas exécutée).
- **Gravité** : 🔴 **Critique**.
- **Action** :
  1. Ouvrir les logs de `transform_and_validate_data` dans Airflow UI (`http://localhost:8080`).
  2. Inspecter `data/airflow_runs/<date>/processed/dataset_transformed.json` (section `report.erreurs`).
  3. Corriger la règle de parsing/nettoyage avec un test de non-régression TDD (`pytest`), puis relancer le DAG.

### Cas 3 — Échec de `load_to_postgres_db` (connexion / clé Fernet / RBAC)
- **Comportement automatisé** : transaction PostgreSQL annulée automatiquement (*rollback* atomique — zéro écriture partielle) + 1 retry automatique après 2 minutes.
- **Gravité** : 🔴 **Critique**.
- **Action** :
  1. Vérifier `docker compose ps` (`postgres_warehouse` doit être `healthy`).
  2. Vérifier que `DATA_ENCRYPTION_KEY`, `ETL_WRITER_USER` et `ETL_WRITER_PASSWORD` sont bien présents dans `.env`.
  3. Relancer uniquement la tâche `load_to_postgres_db` (*Clear task* dans Airflow UI) : le chargement étant **idempotent (`ON CONFLICT DO UPDATE`)**, la reprise est totalement sûre sans doublon.

### Cas 4 — Saturation du quota API NewsData.io (> 90 %)
- **Comportement automatisé** : `NewsDataExtractor` borne déjà `size <= 10` (1 crédit/appel) et le DAG n'active pas NewsData.io par défaut.
- **Action** : conserver `sources: ["rss_les_decodeurs", "fakeddit"]` jusqu'au renouvellement quotidien du quota (minuit UTC).

---

## 5. Évolution vers la production Cloud (pistes de passage à l'échelle)
1. **Alerting actif** : brancher `on_failure_callback` dans `dags/multimodal_etl_dag.py` vers Slack / Microsoft Teams / PagerDuty ou SMTP sécurisé.
2. **Métriques système** : exposer Airflow via **StatsD / Prometheus + Grafana** pour suivre CPU/RAM des workers en complément du dashboard métier Streamlit.
3. **Gestion des secrets** : migrer `.env` vers **HashiCorp Vault** ou **AWS Secrets Manager / Azure Key Vault** avec rotation automatique des identifiants `etl_writer` et de `DATA_ENCRYPTION_KEY`.
4. **Haute disponibilité** : migrer du `LocalExecutor` vers `CeleryExecutor` ou `KubernetesExecutor` avec sauvegarde quotidienne chiffrée de PostgreSQL (`pg_dump` + KMS AES-256).

#!/bin/sh
set -eu

# Script d'initialisation PostgreSQL 18 :
# 1. Crée la base interne isolée pour les métadonnées Apache Airflow (airflow_meta)
# 2. Crée le schéma physique aligné sur le MCD dans la base entrepôt (POSTGRES_DB)
# 3. Applique le contrôle d'accès RBAC à moindre privilège (etl_writer & ml_reader)

: "${ETL_WRITER_USER:?Variable ETL_WRITER_USER requise}"
: "${ETL_WRITER_PASSWORD:?Variable ETL_WRITER_PASSWORD requise}"
: "${ML_READER_USER:?Variable ML_READER_USER requise}"
: "${ML_READER_PASSWORD:?Variable ML_READER_PASSWORD requise}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    SELECT 'CREATE DATABASE airflow_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec
EOSQL

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -v etl_writer_user="$ETL_WRITER_USER" \
     -v etl_writer_pass="$ETL_WRITER_PASSWORD" \
     -v ml_reader_user="$ML_READER_USER" \
     -v ml_reader_pass="$ML_READER_PASSWORD" <<-'EOSQL'
    -- Durcissement du schéma public (principe du moindre privilège)
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;

    CREATE TABLE IF NOT EXISTS sources_media (
        nom_source VARCHAR(100) PRIMARY KEY,
        type_source VARCHAR(50) NOT NULL,
        domaine_source VARCHAR(255) NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS publications (
        id_publication VARCHAR(64) PRIMARY KEY,
        empreinte_contenu CHAR(64) NOT NULL UNIQUE,
        nom_source VARCHAR(100) NOT NULL REFERENCES sources_media(nom_source),
        url_article_enc TEXT NOT NULL,
        auteur_hash_enc TEXT,
        date_extraction TIMESTAMPTZ,
        titre TEXT NOT NULL,
        contenu TEXT NOT NULL,
        texte_complet TEXT NOT NULL,
        langue VARCHAR(16) NOT NULL,
        nb_mots_titre INTEGER NOT NULL CHECK (nb_mots_titre >= 0),
        nb_mots_texte INTEGER NOT NULL CHECK (nb_mots_texte >= 0),
        longueur_texte INTEGER NOT NULL CHECK (longueur_texte >= 0),
        date_publication TIMESTAMPTZ,
        annee_publication SMALLINT,
        mois_publication SMALLINT CHECK (mois_publication BETWEEN 1 AND 12),
        image_url TEXT,
        image_format VARCHAR(16),
        image_accessible BOOLEAN NOT NULL DEFAULT FALSE,
        image_locale TEXT,
        nb_images_total INTEGER NOT NULL DEFAULT 0 CHECK (nb_images_total >= 0),
        nb_images_valides INTEGER NOT NULL DEFAULT 0 CHECK (nb_images_valides >= 0),
        association_texte_image_valide BOOLEAN NOT NULL DEFAULT FALSE,
        statut_modalite VARCHAR(32) NOT NULL,
        label_brut VARCHAR(128),
        label_normalise VARCHAR(64) NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    CREATE INDEX IF NOT EXISTS idx_publications_label ON publications (label_normalise);
    CREATE INDEX IF NOT EXISTS idx_publications_modalite ON publications (statut_modalite);
    CREATE INDEX IF NOT EXISTS idx_publications_annee ON publications (annee_publication);

    CREATE TABLE IF NOT EXISTS executions_etl (
        execution_id BIGSERIAL PRIMARY KEY,
        run_id VARCHAR(255) NOT NULL,
        reproducibility_hash CHAR(64) NOT NULL,
        total_lus INTEGER NOT NULL DEFAULT 0,
        total_transformes INTEGER NOT NULL DEFAULT 0,
        multimodaux_complets INTEGER NOT NULL DEFAULT 0,
        rapport_json JSONB NOT NULL,
        executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    -- Création sécurisée des rôles RBAC (aucun droit SUPERUSER / CREATEDB / CREATEROLE)
    SELECT format(
        'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
        :'etl_writer_user',
        :'etl_writer_pass'
    )
    WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'etl_writer_user')\gexec

    SELECT format(
        'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
        :'ml_reader_user',
        :'ml_reader_pass'
    )
    WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ml_reader_user')\gexec

    -- Permissions minimales pour etl_writer (SELECT, INSERT, UPDATE uniquement — zéro DELETE/DROP/TRUNCATE)
    SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'etl_writer_user')\gexec
    SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'etl_writer_user')\gexec
    SELECT format(
        'GRANT SELECT, INSERT, UPDATE ON TABLE sources_media, publications, executions_etl TO %I',
        :'etl_writer_user'
    )\gexec
    SELECT format(
        'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO %I',
        :'etl_writer_user'
    )\gexec

    -- Permissions strictement lecture seule pour ml_reader (Data Science / notebooks IA)
    SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'ml_reader_user')\gexec
    SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'ml_reader_user')\gexec
    SELECT format(
        'GRANT SELECT ON TABLE sources_media, publications, executions_etl TO %I',
        :'ml_reader_user'
    )\gexec
EOSQL

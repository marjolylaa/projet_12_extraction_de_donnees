"""Tableau de bord exécutif Streamlit — Suivi KPI & Monitoring du pipeline ETL multimodal.

Exécution locale :
    uv run streamlit run dashboard/app.py
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from data_extractor.domain.kpi import (
    KpiSummary,
    KpiThresholds,
    RunMetrics,
    compute_kpi_summary,
)
from data_extractor.infrastructure.db_loader import DatabaseConfig
from data_extractor.infrastructure.env import load_dotenv_file
from data_extractor.infrastructure.kpi_reader import (
    load_metrics_from_local_files,
    load_metrics_from_postgres,
)

STATUS_BADGE: dict[str, tuple[str, str]] = {
    "OK": ("🟢 Pipeline sain", "Tous les indicateurs clés sont dans les seuils cibles."),
    "WARNING": (
        "🟠 Surveillance renforcée",
        "Un ou plusieurs indicateurs approchent des seuils d'alerte.",
    ),
    "CRITICAL": (
        "🔴 Action requise",
        "Un seuil critique est dépassé — consultez l'onglet Alertes & Coûts.",
    ),
}

LEVEL_ICON: dict[str, str] = {
    "OK": "🟢 Sain",
    "WARNING": "🟠 Attention",
    "CRITICAL": "🔴 Critique",
}

LABEL_FRIENDLY_NAMES: dict[str, str] = {
    "desinformation": "Désinformation (Fake)",
    "fiable": "Fiable (Vrai)",
    "verifie_factcheck": "Vérifié Fact-Checking",
    "non_labellise": "Actualités non labellisées",
    "autre": "Autre",
}


def _build_ml_reader_config() -> DatabaseConfig | None:
    """Construit une config PostgreSQL strictement lecture seule (ml_reader) depuis l'env."""
    load_dotenv_file()
    user = os.environ.get("ML_READER_USER", "ml_reader").strip()
    password = os.environ.get("ML_READER_PASSWORD", "").strip()
    if not password:
        return None
    host = os.environ.get("DASHBOARD_DB_HOST", "127.0.0.1").strip()
    port = int(os.environ.get("DASHBOARD_DB_PORT") or os.environ.get("POSTGRES_HOST_PORT", "5434"))
    dbname = os.environ.get("POSTGRES_DB", "multimodal_warehouse").strip()
    sslmode = os.environ.get("DB_SSLMODE", "prefer").strip()
    return DatabaseConfig(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        sslmode=sslmode,
    )


def _make_gauge(title: str, value: float, ok_threshold: float, warn_threshold: float) -> go.Figure:
    """Crée une jauge Plotly lisible immédiatement par un public non technique."""
    fig = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=value,
            number={"suffix": " %", "font": {"size": 30}},
            title={"text": title, "font": {"size": 16}},
            gauge={
                "axis": {"range": [0, 100]},
                "bar": {"color": "#1f77b4"},
                "steps": [
                    {"range": [0, warn_threshold], "color": "#f8d7da"},
                    {"range": [warn_threshold, ok_threshold], "color": "#fff3cd"},
                    {"range": [ok_threshold, 100], "color": "#d1e7dd"},
                ],
                "threshold": {
                    "line": {"color": "#198754", "width": 3},
                    "thickness": 0.75,
                    "value": ok_threshold,
                },
            },
        )
    )
    fig.update_layout(height=260, margin={"t": 50, "b": 10, "l": 20, "r": 20})
    return fig


def _render_header(summary: KpiSummary, source_label: str) -> None:
    st.title("📊 Pilotage du Pipeline Multimodal (Texte + Image)")
    st.caption(
        f"Source de suivi active : **{source_label}** • "
        f"{summary.nb_executions} exécution(s) analysée(s) • "
        "Accès strictement en lecture seule (données sensibles masquées)."
    )

    badge_title, badge_desc = STATUS_BADGE[summary.global_status]
    if summary.global_status == "OK":
        st.success(f"**{badge_title}** — {badge_desc}")
    elif summary.global_status == "WARNING":
        st.warning(f"**{badge_title}** — {badge_desc}")
    else:
        st.error(f"**{badge_title}** — {badge_desc}")

    col1, col2, col3, col4 = st.columns(4)
    col1.metric(
        "Données exploitables",
        f"{summary.taux_donnees_valides_pct:.1f} %",
        help="Part des publications collectées qui passent tous les contrôles de qualité.",
    )
    col2.metric(
        "Couples Texte + Image valides",
        f"{summary.taux_multimodal_pct:.1f} %",
        help="Part des publications possédant un texte nettoyé et une image accessible.",
    )
    col3.metric(
        "Temps moyen d'exécution",
        f"{summary.duree_moyenne_totale_s:.1f} s",
        help="Durée moyenne d'un cycle complet Extraction → Transformation → Chargement.",
    )
    col4.metric(
        "Coût mensuel (local / cloud)",
        f"{summary.cout_mensuel_local_eur:.2f} €",
        delta=f"~{summary.cout_mensuel_cloud_estime_eur:.2f} €/mois en cloud",
        delta_color="off",
        help="0 € en local Docker ; estimation transparente d'un déploiement cloud équivalent.",
    )


def _render_precision_tab(summary: KpiSummary, thresholds: KpiThresholds) -> None:
    st.subheader("Précision et qualité des données collectées")
    st.write(
        "Ces indicateurs mesurent la fiabilité du jeu de données produit pour l'entraînement "
        "des modèles d'IA (analyse de texte NLP et analyse d'images)."
    )

    g1, g2 = st.columns(2)
    with g1:
        st.plotly_chart(
            _make_gauge(
                "Taux de données valides",
                summary.taux_donnees_valides_pct,
                thresholds.valid_data_ok_pct,
                thresholds.valid_data_warn_pct,
            ),
            width="stretch",
        )
    with g2:
        st.plotly_chart(
            _make_gauge(
                "Association Texte + Image valide",
                summary.taux_multimodal_pct,
                thresholds.multimodal_ok_pct,
                thresholds.multimodal_warn_pct,
            ),
            width="stretch",
        )

    c1, c2 = st.columns(2)
    with c1:
        mod_df = pd.DataFrame(
            [
                {"Statut": k, "Publications": v}
                for k, v in summary.repartition_modalites.items()
                if v > 0
            ]
        )
        if not mod_df.empty:
            fig_mod = px.pie(
                mod_df,
                names="Statut",
                values="Publications",
                hole=0.45,
                title="Complétude multimodale (dernier lot)",
                color_discrete_sequence=px.colors.qualitative.Set2,
            )
            st.plotly_chart(fig_mod, width="stretch")

    with c2:
        lbl_df = pd.DataFrame(
            [
                {"Catégorie": LABEL_FRIENDLY_NAMES.get(k, k), "Publications": v}
                for k, v in summary.repartition_labels.items()
            ]
        )
        if not lbl_df.empty:
            fig_lbl = px.bar(
                lbl_df,
                x="Catégorie",
                y="Publications",
                title="Répartition des catégories (labels IA)",
                text_auto=True,
                color="Catégorie",
            )
            fig_lbl.update_layout(showlegend=False)
            st.plotly_chart(fig_lbl, width="stretch")

    if summary.repartition_sources:
        src_df = pd.DataFrame(
            [{"Source": k, "Publications": v} for k, v in summary.repartition_sources.items()]
        )
        fig_src = px.bar(
            src_df,
            x="Source",
            y="Publications",
            title="Volume de publications par source",
            text_auto=True,
            color_discrete_sequence=["#0d6efd"],
        )
        st.plotly_chart(fig_src, width="stretch")


def _render_speed_tab(runs: list[RunMetrics], summary: KpiSummary) -> None:
    st.subheader("Rapidité et historique des exécutions automatisées")
    st.write(
        "Suivi du temps passé sur chaque étape du pipeline Airflow et de la stabilité "
        "des volumes traités au fil des exécutions."
    )

    m1, m2, m3 = st.columns(3)
    m1.metric("Débit moyen", f"{summary.debit_items_par_seconde:.2f} articles/s")
    m2.metric(
        "Fraîcheur des données",
        f"{summary.fraicheur_heures:.1f} h" if summary.fraicheur_heures is not None else "N/A",
        help="Objectif : moins de 26 heures pour un pipeline quotidien (@daily).",
    )
    m3.metric("Exécutions enregistrées", str(summary.nb_executions))

    stage_df = pd.DataFrame(
        [
            {"Étape ETL": "1. Extraction", "Durée moyenne (s)": summary.duree_moyenne_extract_s},
            {"Étape ETL": "2. Transformation", "Durée moyenne (s)": summary.duree_moyenne_transform_s},
            {"Étape ETL": "3. Contrôle Qualité", "Durée moyenne (s)": summary.duree_moyenne_quality_s},
            {"Étape ETL": "4. Chargement Base", "Durée moyenne (s)": summary.duree_moyenne_load_s},
        ]
    )
    fig_stage = px.bar(
        stage_df,
        x="Étape ETL",
        y="Durée moyenne (s)",
        title="Temps moyen par étape du pipeline (en secondes)",
        text_auto=".2f",
        color="Étape ETL",
    )
    fig_stage.update_layout(showlegend=False)
    st.plotly_chart(fig_stage, width="stretch")

    hist_df = pd.DataFrame(
        [
            {
                "Exécution": r.run_id,
                "Date (UTC)": r.executed_at[:19].replace("T", " "),
                "Articles traités": r.total_transformes,
                "Texte + Image (%)": r.multimodal_pct,
                "Durée totale (s)": r.total_duration_s,
                "Empreinte reproductibilité": r.reproducibility_hash[:12],
            }
            for r in runs
        ]
    )
    if not hist_df.empty:
        fig_hist = px.line(
            hist_df,
            x="Exécution",
            y="Texte + Image (%)",
            markers=True,
            title="Évolution du taux multimodal par exécution",
            range_y=[0, 105],
        )
        st.plotly_chart(fig_hist, width="stretch")
        st.dataframe(hist_df, width="stretch", hide_index=True)


def _render_cost_and_alerts_tab(summary: KpiSummary, thresholds: KpiThresholds) -> None:
    st.subheader("Maîtrise des coûts, quotas API et règles de surveillance")

    c1, c2, c3 = st.columns(3)
    c1.metric(
        "Quota API NewsData.io utilisé",
        f"{summary.quota_api_utilise_pct:.1f} %",
        help=f"Sur un plafond gratuit de {thresholds.newsdata_daily_quota} appels/jour.",
    )
    c2.metric("Espace disque utilisé", f"{summary.stockage_total_mo:.2f} Mo")
    c3.metric(
        "Projection Cloud équivalente",
        f"{summary.cout_mensuel_cloud_estime_eur:.2f} € / mois",
        help="Estimation transparente pour 1 exécution quotidienne sur infrastructure managée.",
    )

    st.markdown("### État en temps réel des règles de monitoring")
    alerts_df = pd.DataFrame(
        [
            {
                "Statut": LEVEL_ICON[a.level],
                "Axe": a.category,
                "Indicateur": a.kpi_name,
                "Valeur actuelle": a.value_display,
                "Cible": a.target_display,
                "Explication métier": a.message_metier,
            }
            for a in summary.alerts
        ]
    )
    st.dataframe(alerts_df, width="stretch", hide_index=True)


def main() -> None:
    """Point d'entrée principal de l'application Streamlit."""
    st.set_page_config(
        page_title="Monitoring Pipeline ETL Multimodal",
        page_icon="📊",
        layout="wide",
    )

    with st.sidebar:
        st.header("⚙️ Paramètres de lecture")
        data_source = st.radio(
            "Source des métriques",
            options=("Automatique (PostgreSQL → Local)", "Fichiers locaux uniquement", "PostgreSQL 18 (ml_reader)"),
            index=0,
        )
        st.divider()
        st.markdown(
            "**Sécurité active :**\n"
            "- Connexion DB via le rôle **lecture seule `ml_reader`**.\n"
            "- Aucune colonne chiffrée (`*_enc`) n'est affichée."
        )

    runs: list[RunMetrics] = []
    active_source_label = "Fichiers locaux (data/)"

    if data_source in ("Automatique (PostgreSQL → Local)", "PostgreSQL 18 (ml_reader)"):
        pg_cfg = _build_ml_reader_config()
        if pg_cfg is not None:
            try:
                runs = load_metrics_from_postgres(pg_cfg)
                active_source_label = f"PostgreSQL 18 ({pg_cfg.host}:{pg_cfg.port}, rôle ml_reader)"
            except Exception:
                if data_source == "PostgreSQL 18 (ml_reader)":
                    st.warning(
                        "Impossible de joindre PostgreSQL 18 en lecture seule. "
                        "Vérifiez que `docker compose up -d` est démarré."
                    )

    if not runs and data_source != "PostgreSQL 18 (ml_reader)":
        runs = load_metrics_from_local_files(Path("data"))
        active_source_label = "Fichiers locaux (data/airflow_runs & data/processed)"

    thresholds = KpiThresholds()
    summary = compute_kpi_summary(runs, thresholds=thresholds)

    _render_header(summary, active_source_label)

    tab_prec, tab_speed, tab_cost = st.tabs(
        [
            "🎯 Qualité & Précision",
            "⏱️ Rapidité & Historique",
            "💰 Coûts & Alertes Monitoring",
        ]
    )
    with tab_prec:
        _render_precision_tab(summary, thresholds)
    with tab_speed:
        _render_speed_tab(runs, summary)
    with tab_cost:
        _render_cost_and_alerts_tab(summary, thresholds)


if __name__ == "__main__":
    main()

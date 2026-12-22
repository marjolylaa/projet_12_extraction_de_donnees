"""Moteur pur et testable de calcul des KPI ETL (Précision, Rapidité, Coût) et d'alertes."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Literal

AlertLevel = Literal["OK", "WARNING", "CRITICAL"]


@dataclass(frozen=True, slots=True)
class KpiThresholds:
    """Seuils opérationnels alignés sur docs/plan_monitoring.md."""

    # Précision (%)
    valid_data_ok_pct: float = 90.0
    valid_data_warn_pct: float = 75.0
    multimodal_ok_pct: float = 80.0
    multimodal_warn_pct: float = 60.0
    error_rate_ok_pct: float = 5.0
    error_rate_warn_pct: float = 15.0

    # Rapidité
    duration_ok_s: float = 60.0
    duration_warn_s: float = 180.0
    freshness_ok_h: float = 26.0
    freshness_warn_h: float = 36.0

    # Coût & Quotas
    newsdata_daily_quota: int = 200
    quota_ok_pct: float = 70.0
    quota_warn_pct: float = 90.0
    storage_ok_mb: float = 500.0
    storage_warn_mb: float = 2048.0


@dataclass(frozen=True, slots=True)
class RunMetrics:
    """Métriques consolidées d'une exécution du pipeline ETL."""

    run_id: str
    executed_at: str
    total_lus: int
    total_transformes: int
    multimodaux_complets: int
    texte_seul: int = 0
    image_seule: int = 0
    incomplets: int = 0
    rejets_erreurs: int = 0
    doublons_ignores: int = 0
    extract_s: float = 0.0
    transform_s: float = 0.0
    quality_s: float = 0.0
    load_s: float = 0.0
    storage_bytes: int = 0
    api_calls: int = 0
    reproducibility_hash: str = ""
    repartition_labels: dict[str, int] = field(default_factory=dict)
    repartition_sources: dict[str, int] = field(default_factory=dict)

    @property
    def total_duration_s(self) -> float:
        """Durée totale de l'exécution (somme des 4 tâches ETL)."""
        return round(self.extract_s + self.transform_s + self.quality_s + self.load_s, 3)

    @property
    def valid_data_pct(self) -> float:
        """Pourcentage d'entrées brutes transformées avec succès."""
        return round((self.total_transformes / self.total_lus) * 100.0, 2) if self.total_lus > 0 else 0.0

    @property
    def multimodal_pct(self) -> float:
        """Pourcentage de publications disposant d'un couple texte-image valide."""
        return (
            round((self.multimodaux_complets / self.total_transformes) * 100.0, 2)
            if self.total_transformes > 0
            else 0.0
        )


@dataclass(frozen=True, slots=True)
class AlertStatus:
    """État d'une règle de monitoring lisible par un public non technique."""

    kpi_name: str
    category: Literal["Précision", "Rapidité", "Coût"]
    value_display: str
    target_display: str
    level: AlertLevel
    message_metier: str


@dataclass(frozen=True, slots=True)
class KpiSummary:
    """Synthèse exécutive des KPI pour le tableau de bord Streamlit et le monitoring."""

    nb_executions: int
    global_status: AlertLevel
    # Précision
    taux_donnees_valides_pct: float
    taux_multimodal_pct: float
    taux_erreurs_pct: float
    taux_doublons_pct: float
    total_publications_dernier_run: int
    # Rapidité
    duree_moyenne_totale_s: float
    duree_moyenne_extract_s: float
    duree_moyenne_transform_s: float
    duree_moyenne_quality_s: float
    duree_moyenne_load_s: float
    debit_items_par_seconde: float
    fraicheur_heures: float | None
    # Coût
    quota_api_utilise_pct: float
    stockage_total_mo: float
    cout_mensuel_local_eur: float
    cout_mensuel_cloud_estime_eur: float
    # Répartitions & alertes
    repartition_labels: dict[str, int]
    repartition_sources: dict[str, int]
    repartition_modalites: dict[str, int]
    alerts: tuple[AlertStatus, ...]


def estimate_monthly_cost_eur(
    *,
    runs_per_month: int = 30,
    avg_storage_mb: float = 50.0,
    api_calls_per_run: int = 1,
    daily_free_api_quota: int = 200,
) -> tuple[float, float]:
    """Estime (coût local Docker €/mois, équivalent cloud géré €/mois) de manière transparente."""
    local_cost = 0.0
    # Estimation cloud équivalente réaliste (petit worker conteneurisé + stockage S3/PG + API)
    compute_eur = runs_per_month * 0.015  # ~0,015 € par exécution courte (< 2 min)
    storage_eur = max(0.05, (avg_storage_mb / 1024.0) * 0.25)  # ~0,25 €/Go/mois
    daily_calls = max(0, api_calls_per_run)
    api_overage_eur = 0.0 if daily_calls <= daily_free_api_quota else 49.0
    cloud_equivalent = round(compute_eur + storage_eur + api_overage_eur, 2)
    return local_cost, cloud_equivalent


def _parse_iso_utc(raw: str) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _eval_higher_is_better(value: float, ok: float, warn: float) -> AlertLevel:
    if value >= ok:
        return "OK"
    if value >= warn:
        return "WARNING"
    return "CRITICAL"


def _eval_lower_is_better(value: float, ok: float, warn: float) -> AlertLevel:
    if value <= ok:
        return "OK"
    if value <= warn:
        return "WARNING"
    return "CRITICAL"


def _empty_kpi_summary() -> KpiSummary:
    empty_alert = AlertStatus(
        kpi_name="Disponibilité des données",
        category="Rapidité",
        value_display="0 exécution",
        target_display=">= 1 exécution / 24h",
        level="WARNING",
        message_metier="Aucune exécution détectée pour le moment. Lancez le DAG Airflow ou data-transformer.",
    )
    return KpiSummary(
        nb_executions=0,
        global_status="WARNING",
        taux_donnees_valides_pct=0.0,
        taux_multimodal_pct=0.0,
        taux_erreurs_pct=0.0,
        taux_doublons_pct=0.0,
        total_publications_dernier_run=0,
        duree_moyenne_totale_s=0.0,
        duree_moyenne_extract_s=0.0,
        duree_moyenne_transform_s=0.0,
        duree_moyenne_quality_s=0.0,
        duree_moyenne_load_s=0.0,
        debit_items_par_seconde=0.0,
        fraicheur_heures=None,
        quota_api_utilise_pct=0.0,
        stockage_total_mo=0.0,
        cout_mensuel_local_eur=0.0,
        cout_mensuel_cloud_estime_eur=0.0,
        repartition_labels={},
        repartition_sources={},
        repartition_modalites={},
        alerts=(empty_alert,),
    )


def _build_alerts(
    *,
    taux_valides: float,
    taux_mm: float,
    taux_err: float,
    avg_total: float,
    fraicheur_h: float | None,
    quota_pct: float,
    latest_api_calls: int,
    stockage_mo: float,
    thresholds: KpiThresholds,
) -> tuple[tuple[AlertStatus, ...], AlertLevel]:
    """Évalue chaque règle KPI contre ses seuils et calcule le statut global."""
    alerts = (
        AlertStatus(
            kpi_name="Taux de données valides",
            category="Précision",
            value_display=f"{taux_valides:.1f} %",
            target_display=f">= {thresholds.valid_data_ok_pct:.0f} %",
            level=_eval_higher_is_better(
                taux_valides, thresholds.valid_data_ok_pct, thresholds.valid_data_warn_pct
            ),
            message_metier="Part des publications brutes correctement nettoyées et exploitables.",
        ),
        AlertStatus(
            kpi_name="Association texte-image",
            category="Précision",
            value_display=f"{taux_mm:.1f} %",
            target_display=f">= {thresholds.multimodal_ok_pct:.0f} %",
            level=_eval_higher_is_better(
                taux_mm, thresholds.multimodal_ok_pct, thresholds.multimodal_warn_pct
            ),
            message_metier="Part des publications disposant à la fois d'un texte riche et d'une image accessible.",
        ),
        AlertStatus(
            kpi_name="Taux d'erreurs / rejets",
            category="Précision",
            value_display=f"{taux_err:.1f} %",
            target_display=f"<= {thresholds.error_rate_ok_pct:.0f} %",
            level=_eval_lower_is_better(
                taux_err, thresholds.error_rate_ok_pct, thresholds.error_rate_warn_pct
            ),
            message_metier="Proportion d'articles rejetés à la transformation (URL manquante ou format cassé).",
        ),
        AlertStatus(
            kpi_name="Temps moyen d'exécution",
            category="Rapidité",
            value_display=f"{avg_total:.1f} s",
            target_display=f"<= {thresholds.duration_ok_s:.0f} s",
            level=_eval_lower_is_better(
                avg_total, thresholds.duration_ok_s, thresholds.duration_warn_s
            ),
            message_metier="Durée moyenne d'un cycle complet Extract -> Transform -> Quality -> Load.",
        ),
        AlertStatus(
            kpi_name="Fraîcheur des données",
            category="Rapidité",
            value_display=f"{fraicheur_h:.1f} h" if fraicheur_h is not None else "Inconnue",
            target_display=f"<= {thresholds.freshness_ok_h:.0f} h",
            level=(
                _eval_lower_is_better(
                    fraicheur_h, thresholds.freshness_ok_h, thresholds.freshness_warn_h
                )
                if fraicheur_h is not None
                else "WARNING"
            ),
            message_metier="Délai depuis la dernière collecte réussie (planification quotidienne @daily).",
        ),
        AlertStatus(
            kpi_name="Quota API NewsData.io",
            category="Coût",
            value_display=f"{quota_pct:.1f} % ({latest_api_calls}/{thresholds.newsdata_daily_quota})",
            target_display=f"<= {thresholds.quota_ok_pct:.0f} %",
            level=_eval_lower_is_better(
                quota_pct, thresholds.quota_ok_pct, thresholds.quota_warn_pct
            ),
            message_metier="Consommation du quota gratuit journalier NewsData.io.",
        ),
        AlertStatus(
            kpi_name="Empreinte stockage",
            category="Coût",
            value_display=f"{stockage_mo:.2f} Mo",
            target_display=f"<= {thresholds.storage_ok_mb:.0f} Mo",
            level=_eval_lower_is_better(
                stockage_mo, thresholds.storage_ok_mb, thresholds.storage_warn_mb
            ),
            message_metier="Espace disque occupé par les lots générés.",
        ),
    )

    if any(a.level == "CRITICAL" for a in alerts):
        return alerts, "CRITICAL"
    if any(a.level == "WARNING" for a in alerts):
        return alerts, "WARNING"
    return alerts, "OK"


def compute_kpi_summary(
    runs: Sequence[RunMetrics],
    *,
    thresholds: KpiThresholds = KpiThresholds(),
    reference_now: datetime | None = None,
) -> KpiSummary:
    """Agrège les exécutions ETL en KPI Précision / Rapidité / Coût et évalue les alertes."""
    if not runs:
        return _empty_kpi_summary()

    ordered = sorted(runs, key=lambda r: r.executed_at)
    latest = ordered[-1]
    n = len(ordered)

    sum_lus = sum(r.total_lus for r in ordered)
    sum_trans = sum(r.total_transformes for r in ordered)
    sum_mm = sum(r.multimodaux_complets for r in ordered)
    sum_err = sum(r.rejets_erreurs for r in ordered)
    sum_dup = sum(r.doublons_ignores for r in ordered)

    taux_valides = round((sum_trans / sum_lus) * 100.0, 2) if sum_lus > 0 else 0.0
    taux_mm = round((sum_mm / sum_trans) * 100.0, 2) if sum_trans > 0 else 0.0
    taux_err = round((sum_err / sum_lus) * 100.0, 2) if sum_lus > 0 else 0.0
    taux_dup = round((sum_dup / sum_lus) * 100.0, 2) if sum_lus > 0 else 0.0

    avg_ext = round(sum(r.extract_s for r in ordered) / n, 2)
    avg_tr = round(sum(r.transform_s for r in ordered) / n, 2)
    avg_qg = round(sum(r.quality_s for r in ordered) / n, 2)
    avg_ld = round(sum(r.load_s for r in ordered) / n, 2)
    avg_total = round(avg_ext + avg_tr + avg_qg + avg_ld, 2)

    total_duration_all = sum(r.total_duration_s for r in ordered)
    debit = round(sum_trans / total_duration_all, 2) if total_duration_all > 0 else 0.0

    now_utc = reference_now or datetime.now(tz=timezone.utc)
    latest_dt = _parse_iso_utc(latest.executed_at)
    fraicheur_h = (
        round(max(0.0, (now_utc - latest_dt).total_seconds() / 3600.0), 2)
        if latest_dt is not None
        else None
    )

    quota_pct = (
        round((latest.api_calls / thresholds.newsdata_daily_quota) * 100.0, 2)
        if thresholds.newsdata_daily_quota > 0
        else 0.0
    )
    stockage_mo = round(sum(r.storage_bytes for r in ordered) / (1024.0 * 1024.0), 3)
    local_eur, cloud_eur = estimate_monthly_cost_eur(
        runs_per_month=30,
        avg_storage_mb=stockage_mo,
        api_calls_per_run=latest.api_calls,
        daily_free_api_quota=thresholds.newsdata_daily_quota,
    )

    alerts, global_status = _build_alerts(
        taux_valides=taux_valides,
        taux_mm=taux_mm,
        taux_err=taux_err,
        avg_total=avg_total,
        fraicheur_h=fraicheur_h,
        quota_pct=quota_pct,
        latest_api_calls=latest.api_calls,
        stockage_mo=stockage_mo,
        thresholds=thresholds,
    )

    modalites = {
        "Multimodal complet (Texte + Image)": latest.multimodaux_complets,
        "Texte seul": latest.texte_seul,
        "Image seule": latest.image_seule,
        "Incomplet": latest.incomplets,
    }

    return KpiSummary(
        nb_executions=n,
        global_status=global_status,
        taux_donnees_valides_pct=taux_valides,
        taux_multimodal_pct=taux_mm,
        taux_erreurs_pct=taux_err,
        taux_doublons_pct=taux_dup,
        total_publications_dernier_run=latest.total_transformes,
        duree_moyenne_totale_s=avg_total,
        duree_moyenne_extract_s=avg_ext,
        duree_moyenne_transform_s=avg_tr,
        duree_moyenne_quality_s=avg_qg,
        duree_moyenne_load_s=avg_ld,
        debit_items_par_seconde=debit,
        fraicheur_heures=fraicheur_h,
        quota_api_utilise_pct=quota_pct,
        stockage_total_mo=stockage_mo,
        cout_mensuel_local_eur=local_eur,
        cout_mensuel_cloud_estime_eur=cloud_eur,
        repartition_labels=dict(latest.repartition_labels),
        repartition_sources=dict(latest.repartition_sources),
        repartition_modalites=modalites,
        alerts=alerts,
    )

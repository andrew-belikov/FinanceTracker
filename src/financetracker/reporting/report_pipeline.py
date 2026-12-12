from __future__ import annotations

import os

from financetracker.common.logging_setup import get_logger
from financetracker.reporting.report_ai import (
    OLLAMA_BASE_URL,
    OLLAMA_ENABLED,
    OLLAMA_KEEP_ALIVE,
    OLLAMA_MAX_INPUT_CHARS,
    OLLAMA_MODEL,
    OLLAMA_NUM_CTX,
    OLLAMA_TIMEOUT_SECONDS,
    build_monthly_report_narrative,
)
from financetracker.reporting.report_payload import create_monthly_report_payload
from financetracker.reporting.report_period import (
    ReportRequestError as ReportRequestError,
    resolve_monthly_report_period as resolve_monthly_report_period,
    resolve_request_period,
)
from financetracker.reporting.report_render import build_monthly_report_artifact
from financetracker.reporting.runtime import TZ_NAME


REPORT_SCHEMA_VERSION = "monthly_report_service.v1"
REPORT_ARTIFACT_SCHEMA_VERSION = "monthly_report_artifact.v1"
REPORT_PDF_ENGINE = os.getenv("REPORT_PDF_ENGINE", "weasyprint").strip() or "weasyprint"
REPORT_DEBUG_SAVE_HTML = os.getenv("REPORT_DEBUG_SAVE_HTML", "false").strip().lower() in {"1", "true", "yes", "on"}
REPORT_DEBUG_SAVE_PAYLOAD = os.getenv("REPORT_DEBUG_SAVE_PAYLOAD", "false").strip().lower() in {"1", "true", "yes", "on"}

logger = get_logger(__name__)


def build_report_health_payload() -> dict:
    return {
        "status": "ok",
        "service": "reporter",
        "schema_version": REPORT_SCHEMA_VERSION,
        "pdf_engine": REPORT_PDF_ENGINE,
        "timezone": TZ_NAME,
        "ollama_enabled": OLLAMA_ENABLED,
        "ollama_base_url": OLLAMA_BASE_URL,
        "ollama_model": OLLAMA_MODEL,
        "ollama_timeout_seconds": OLLAMA_TIMEOUT_SECONDS,
        "ollama_keep_alive": OLLAMA_KEEP_ALIVE,
        "ollama_num_ctx": OLLAMA_NUM_CTX,
        "ollama_max_input_chars": OLLAMA_MAX_INPUT_CHARS,
        "debug_save_html": REPORT_DEBUG_SAVE_HTML,
        "debug_save_payload": REPORT_DEBUG_SAVE_PAYLOAD,
    }


def build_monthly_pdf_stub_response(payload: dict[str, object] | None) -> dict:
    request_payload = payload or {}
    resolved_year, resolved_month = resolve_request_period(request_payload)
    period = f"{resolved_year}-{resolved_month:02d}"
    logger.info(
        "report_pipeline_monthly_stub_requested",
        "Monthly PDF stub request resolved.",
        {
            "period": period,
            "request_keys": sorted(request_payload.keys()),
            "pdf_engine": REPORT_PDF_ENGINE,
            "ollama_enabled": OLLAMA_ENABLED,
        },
    )
    return {
        "status": "not_implemented",
        "report_kind": "monthly_pdf",
        "period": period,
        "schema_version": REPORT_SCHEMA_VERSION,
        "message": "Monthly PDF generation is not implemented yet.",
        "request_keys": sorted(request_payload.keys()),
    }


def build_monthly_report_artifact_for_request(
    payload: dict[str, object] | None,
    *,
    pdf_renderer=None,
) -> dict:
    request_payload = payload or {}
    resolved_year, resolved_month = resolve_request_period(request_payload)
    report_payload = create_monthly_report_payload(
        year=resolved_year,
        month=resolved_month,
    )
    narrative_result = build_monthly_report_narrative(report_payload)
    report_payload["meta"]["has_ai_narrative"] = narrative_result["source"] == "ollama"
    artifact = build_monthly_report_artifact(
        report_payload,
        narrative=narrative_result["narrative"],
        pdf_renderer=pdf_renderer,
    )
    logger.info(
        "report_pipeline_monthly_artifact_built",
        "Built monthly report artifact for reporter request.",
        {
            "period": f"{resolved_year}-{resolved_month:02d}",
            "filename": artifact["filename"],
            "size_bytes": len(artifact["pdf_bytes"]),
            "narrative_source": narrative_result["source"],
        },
    )
    return {
        "schema_version": REPORT_ARTIFACT_SCHEMA_VERSION,
        "report_kind": "monthly_pdf",
        "period": f"{resolved_year}-{resolved_month:02d}",
        "filename": artifact["filename"],
        "html": artifact["html"],
        "pdf_bytes": artifact["pdf_bytes"],
        "payload": artifact["payload"],
        "narrative": artifact["narrative"],
        "narrative_source": narrative_result["source"],
        "ai_input": narrative_result["ai_input"],
        "ai_attempts": narrative_result["attempts"],
        "ai_errors": narrative_result["errors"],
        "ai_telemetry": narrative_result["telemetry"],
        "charts": artifact["charts"],
    }

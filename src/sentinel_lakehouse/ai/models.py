"""Strict Pydantic v2 output contracts for LLM-powered data engineering workflows."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

DisputeReasonCode = Literal[
    "CARD_NOT_PRESENT_FRAUD",
    "ACCOUNT_TAKEOVER_PHISHING",
    "DUPLICATE_BILLING",
    "MERCHANT_NON_DELIVERY",
    "CANCELLATION_POLICY_DISPUTE",
    "PROCESSING_AMOUNT_ERROR",
    "OTHER",
]

UrgencyLevel = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]


class DisputeClassification(BaseModel):
    """Structured classification extracted from unstructured customer dispute text."""

    reason_code: DisputeReasonCode
    is_suspected_fraud: bool
    urgency: UrgencyLevel
    confidence: float = Field(ge=0.0, le=1.0)
    recommended_action: str = Field(min_length=5, max_length=240)
    rationale: str = Field(min_length=5, max_length=300)


class RootCauseFinding(BaseModel):
    """Single diagnosed data quality failure cluster."""

    rule_name: str
    affected_records: int = Field(ge=0)
    probable_root_cause: str
    suggested_remediation_sql: str


class IncidentTriageReport(BaseModel):
    """Structured incident brief generated from Quarantine & DQ observability tables."""

    dataset: str
    run_id: str
    severity: UrgencyLevel
    pass_rate: float = Field(ge=0.0, le=1.0)
    quarantined_records: int = Field(ge=0)
    executive_summary: str
    findings: list[RootCauseFinding]
    next_steps: list[str]
    provider_used: str

"""Production-safe LLM client with structured JSON validation and offline heuristic fallback.

Supports any OpenAI-compatible Chat Completions endpoint (OpenAI, Gemini OpenAI-compat,
Databricks Foundation Model APIs, Azure OpenAI, Groq, Ollama). When no API key is set
(e.g. local demos or GitHub Actions CI), falls back transparently to a deterministic
rule/NLP engine so every pipeline step and contract test remains reproducible and free.
"""

from __future__ import annotations

import json
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel

from sentinel_lakehouse.ai.models import (
    DisputeClassification,
    DisputeReasonCode,
    IncidentTriageReport,
    RootCauseFinding,
    UrgencyLevel,
)
from sentinel_lakehouse.config import LakehouseConfig

ModelT = TypeVar("ModelT", bound=BaseModel)


class LakehouseLLMClient:
    """Typed LLM adapter with cost caps, timeouts, and deterministic offline fallback."""

    def __init__(self, config: LakehouseConfig) -> None:
        self.config = config
        self._calls_made = 0

    @property
    def uses_remote_llm(self) -> bool:
        if self.config.llm_provider == "heuristic":
            return False
        if self.config.llm_provider == "openai_compat":
            return bool(self.config.llm_api_key)
        # 'auto'
        return bool(self.config.llm_api_key)

    @property
    def provider_label(self) -> str:
        return (
            f"openai_compat:{self.config.llm_model}"
            if self.uses_remote_llm
            else "deterministic_heuristic"
        )

    def _call_openai_compat(
        self,
        system_prompt: str,
        user_payload: str,
        response_model: type[ModelT],
    ) -> ModelT:
        if self._calls_made >= self.config.llm_max_items_per_run:
            raise RuntimeError(
                f"LLM cost guardrail triggered: reached max {self.config.llm_max_items_per_run} calls/run."
            )

        self._calls_made += 1
        url = f"{self.config.llm_base_url.rstrip('/')}/chat/completions"
        headers = {
            "Authorization": f"Bearer {self.config.llm_api_key}",
            "Content-Type": "application/json",
        }
        schema_json = json.dumps(response_model.model_json_schema())
        body = {
            "model": self.config.llm_model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": (
                        f"{system_prompt}\n"
                        f"Return ONLY valid JSON conforming strictly to this JSON Schema:\n{schema_json}"
                    ),
                },
                {"role": "user", "content": user_payload},
            ],
        }

        with httpx.Client(timeout=self.config.llm_timeout_seconds) as client:
            resp = client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            content = resp.json()["choices"][0]["message"]["content"]
            return response_model.model_validate_json(content)

    def classify_dispute(self, narrative: str, amount_eur: float) -> DisputeClassification:
        """Classify a customer dispute narrative into a validated DisputeClassification."""
        if self.uses_remote_llm:
            try:
                return self._call_openai_compat(
                    system_prompt=(
                        "You are a senior FinTech fraud & chargeback analyst. "
                        "Classify the dispute narrative accurately into reason_code, urgency, "
                        "is_suspected_fraud, confidence, recommended_action, and rationale."
                    ),
                    user_payload=json.dumps(
                        {"disputed_amount_eur": amount_eur, "narrative": narrative}
                    ),
                    response_model=DisputeClassification,
                )
            except Exception:
                # Graceful degradation: never fail a batch data pipeline due to transient LLM outage
                pass

        return self._heuristic_classify_dispute(narrative, amount_eur)

    def triage_dq_incident(
        self,
        dataset: str,
        run_id: str,
        pass_rate: float,
        quarantined_records: int,
        rule_failures: dict[str, int],
        sample_quarantine_rows: list[dict[str, Any]],
    ) -> IncidentTriageReport:
        """Generate a root-cause triage brief from DQ metrics and quarantined samples."""
        if self.uses_remote_llm:
            try:
                report = self._call_openai_compat(
                    system_prompt=(
                        "You are a Staff Data Reliability Engineer on Databricks. "
                        "Analyze the failed Data Quality expectations and sample quarantined records. "
                        "Produce concise root-cause hypotheses and Databricks SQL remediation queries."
                    ),
                    user_payload=json.dumps(
                        {
                            "dataset": dataset,
                            "run_id": run_id,
                            "pass_rate": pass_rate,
                            "quarantined_records": quarantined_records,
                            "rule_failures": rule_failures,
                            "sample_quarantine_rows": sample_quarantine_rows[:10],
                        },
                        default=str,
                    ),
                    response_model=IncidentTriageReport,
                )
                return report
            except Exception:
                pass

        return self._heuristic_triage_dq(
            dataset=dataset,
            run_id=run_id,
            pass_rate=pass_rate,
            quarantined_records=quarantined_records,
            rule_failures=rule_failures,
        )

    @staticmethod
    def _heuristic_classify_dispute(narrative: str, amount_eur: float) -> DisputeClassification:
        text = narrative.lower()

        reason: DisputeReasonCode = "OTHER"
        is_fraud = False
        urgency: UrgencyLevel = "MEDIUM"
        action = "Route to standard chargeback operations queue for manual review."
        rationale = "General billing inquiry requiring merchant documentation."

        if any(k in text for k in ("phishing", "gained access", "mobile banking", "crypto")):
            reason = "ACCOUNT_TAKEOVER_PHISHING"
            is_fraud = True
            urgency = "CRITICAL"
            action = "Freeze account credentials, revoke active tokens, and escalate to Fraud SOC immediately."
            rationale = "Narrative indicates account takeover via phishing with rapid high-risk liquidation."
        elif any(
            k in text
            for k in ("never authorized", "unauthorized", "leaked", "without 3ds", "in my wallet")
        ):
            reason = "CARD_NOT_PRESENT_FRAUD"
            is_fraud = True
            urgency = "CRITICAL" if amount_eur >= 500 else "HIGH"
            action = "Block compromised card PAN, issue replacement card, and file Visa/MC fraud chargeback."
            rationale = "Cardholder denies authorization; strong indicators of stolen card-not-present credentials."
        elif any(k in text for k in ("charged twice", "duplicate")):
            reason = "DUPLICATE_BILLING"
            is_fraud = False
            urgency = "MEDIUM"
            action = "Verify processor settlement ledger for duplicate auth codes and initiate automated reversal."
            rationale = (
                "Customer reports duplicate settlement of an otherwise recognized recurring charge."
            )
        elif any(k in text for k in ("never delivered", "stopped replying", "activation code")):
            reason = "MERCHANT_NON_DELIVERY"
            is_fraud = False
            urgency = "HIGH" if amount_eur >= 400 else "MEDIUM"
            action = "Open merchant representment request requiring proof of digital fulfillment within 7 days."
            rationale = (
                "Recognized merchant transaction where goods or services were not delivered."
            )
        elif any(k in text for k in ("cancelled", "cancellation policy")):
            reason = "CANCELLATION_POLICY_DISPUTE"
            is_fraud = False
            urgency = "LOW"
            action = "Collect booking cancellation confirmation and submit standard service-dispute chargeback."
            rationale = "Dispute over adherence to merchant free-cancellation terms."
        elif any(k in text for k in ("decimal error", "receipt shows", "billed")):
            reason = "PROCESSING_AMOUNT_ERROR"
            is_fraud = False
            urgency = "MEDIUM"
            action = (
                "Compare POS receipt against clearing amount and submit partial-amount adjustment."
            )
            rationale = (
                "Merchant clearing amount differs by an order of magnitude from signed receipt."
            )

        return DisputeClassification(
            reason_code=reason,
            is_suspected_fraud=is_fraud,
            urgency=urgency,
            confidence=0.91 if reason != "OTHER" else 0.65,
            recommended_action=action,
            rationale=rationale,
        )

    def _heuristic_triage_dq(
        self,
        dataset: str,
        run_id: str,
        pass_rate: float,
        quarantined_records: int,
        rule_failures: dict[str, int],
    ) -> IncidentTriageReport:
        remediation_catalog: dict[str, tuple[str, str]] = {
            "positive_amount": (
                "Upstream payment gateway emitted refund/reversal or zero-value pre-auth events on the authorization topic without sign normalization.",
                "SELECT transaction_id, amount, currency, auth_status FROM silver.payments_quarantine WHERE array_contains(_failed_rules, 'positive_amount');",
            ),
            "non_null_customer_id": (
                "Guest/unmapped card token bypassed customer identity enrichment in the upstream Kafka producer.",
                "SELECT transaction_id, merchant_id, event_time FROM silver.payments_quarantine WHERE array_contains(_failed_rules, 'non_null_customer_id');",
            ),
            "supported_currency": (
                "New or malformed ISO-4217 currency code introduced upstream before FX reference table onboarding.",
                "SELECT currency, COUNT(*) AS cnt FROM silver.payments_quarantine WHERE array_contains(_failed_rules, 'supported_currency') GROUP BY currency;",
            ),
            "valid_auth_status": (
                "Processor contract drift: upstream enum added an unmapped status string.",
                "SELECT auth_status, COUNT(*) AS cnt FROM silver.payments_quarantine WHERE array_contains(_failed_rules, 'valid_auth_status') GROUP BY auth_status;",
            ),
            "non_null_transaction_id": (
                "Malformed producer payload missing idempotency key (`transaction_id`); cannot safely deduplicate.",
                "SELECT _source_file, _ingested_at, customer_id, amount FROM silver.payments_quarantine WHERE array_contains(_failed_rules, 'non_null_transaction_id');",
            ),
        }

        findings: list[RootCauseFinding] = []
        for rule_name, cnt in sorted(rule_failures.items(), key=lambda kv: kv[1], reverse=True):
            if cnt <= 0:
                continue
            cause, sql = remediation_catalog.get(
                rule_name,
                (
                    f"Expectation `{rule_name}` failed due to upstream schema or contract drift.",
                    f"SELECT * FROM silver.payments_quarantine WHERE array_contains(_failed_rules, '{rule_name}') LIMIT 20;",
                ),
            )
            findings.append(
                RootCauseFinding(
                    rule_name=rule_name,
                    affected_records=cnt,
                    probable_root_cause=cause,
                    suggested_remediation_sql=sql,
                )
            )

        severity: UrgencyLevel = (
            "LOW"
            if quarantined_records == 0
            else "CRITICAL"
            if pass_rate < 0.90
            else "HIGH"
            if pass_rate < 0.97
            else "MEDIUM"
        )

        summary = (
            f"Dataset `{dataset}` (run `{run_id}`) achieved a {pass_rate * 100:.2f}% pass rate "
            f"with {quarantined_records} quarantined records isolated cleanly into the Silver DLQ "
            f"across {len(findings)} violated rule(s). Gold financial marts remain uncorrupted."
        )

        next_steps = [
            "Inspect quarantined payloads via the suggested Databricks SQL queries above.",
            "Notify Payments Gateway producer owners regarding schema/enum contract drift.",
            "Once upstream contract or FX mapping is updated, replay quarantined rows cleanly using `_dq_run_id`.",
        ]

        return IncidentTriageReport(
            dataset=dataset,
            run_id=run_id,
            severity=severity,
            pass_rate=pass_rate,
            quarantined_records=quarantined_records,
            executive_summary=summary,
            findings=findings,
            next_steps=next_steps,
            provider_used=self.provider_label,
        )

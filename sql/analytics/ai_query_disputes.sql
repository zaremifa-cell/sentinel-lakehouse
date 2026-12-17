-- =============================================================================
-- Native Databricks SQL `ai_query()` Structured LLM Enrichment
-- Warehouse-native alternative to the Python REST client in `src/sentinel_lakehouse/ai/`
-- Uses Databricks Foundation Model APIs with enforced JSON Schema output.
-- =============================================================================

CREATE OR REPLACE TABLE gold.disputes_enriched_ai_sql AS
SELECT
    d.dispute_id,
    d.transaction_id,
    d.customer_id,
    d.filed_at,
    d.disputed_amount_eur,
    d.narrative,
    ai_query(
        'databricks-meta-llama-3-3-70b-instruct',
        CONCAT(
            'Classify this FinTech payment dispute narrative into strict JSON. ',
            'Disputed EUR amount: ', CAST(d.disputed_amount_eur AS STRING), '. ',
            'Narrative: ', d.narrative
        ),
        responseFormat => '{
            "type": "json_schema",
            "json_schema": {
                "name": "dispute_classification",
                "strict": true,
                "schema": {
                    "type": "object",
                    "properties": {
                        "reason_code": {
                            "type": "string",
                            "enum": [
                                "CARD_NOT_PRESENT_FRAUD",
                                "ACCOUNT_TAKEOVER_PHISHING",
                                "DUPLICATE_BILLING",
                                "MERCHANT_NON_DELIVERY",
                                "CANCELLATION_POLICY_DISPUTE",
                                "PROCESSING_AMOUNT_ERROR",
                                "OTHER"
                            ]
                        },
                        "is_suspected_fraud": { "type": "boolean" },
                        "urgency": { "type": "string", "enum": ["LOW", "MEDIUM", "HIGH", "CRITICAL"] },
                        "recommended_action": { "type": "string" }
                    },
                    "required": ["reason_code", "is_suspected_fraud", "urgency", "recommended_action"]
                }
            }
        }'
    ) AS llm_classification_json,
    CURRENT_TIMESTAMP() AS _enriched_at
FROM bronze.disputes_raw d;

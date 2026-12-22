"""Data-quality rules as SQL expressions over typed columns. A row must pass every rule.

A rule that evaluates to NULL counts as failed, so a missing value can never slip through.
"""

VPA = "RLIKE '^[^@ ]+@[^@ ]+$'"

PAYMENT_RULES = {
    "parseable": "_corrupt_record IS NULL",
    "has_txn_id": "txn_id <> ''",
    "valid_event_ts": "event_ts IS NOT NULL",
    # Small clock differences are normal. A payment from tomorrow is not.
    "not_in_the_future": "event_ts <= _ingested_at + INTERVAL 10 MINUTES",
    # Rs 10 lakh is the highest UPI limit for any category
    "valid_amount": "amount > 0 AND amount <= 1000000",
    "valid_payer": f"payer_vpa {VPA}",
    "valid_payee": f"payee_vpa {VPA}",
    "different_parties": "payer_vpa <> payee_vpa",
    "has_device": "device_id <> ''",
    "known_txn_type": "txn_type IN ('PAY', 'COLLECT')",
    "known_payee_type": "payee_type IN ('PERSON', 'MERCHANT')",
    "known_status": "status IN ('SUCCESS', 'FAILED')",
    # A payment without a location is allowed. Half a location, or an impossible one, is not.
    "valid_location": "(lat IS NULL AND lon IS NULL)"
    " OR (lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180)",
}

_PROFILE_RULES = {
    "parseable": "_corrupt_record IS NULL",
    "valid_vpa": f"vpa {VPA}",
    "valid_version": "version >= 1",
    "valid_updated_at": "updated_at IS NOT NULL",
}

CUSTOMER_RULES = _PROFILE_RULES | {
    "has_customer_id": "customer_id <> ''",
    "known_kyc_level": "kyc_level IN ('MIN', 'FULL')",
}

MERCHANT_RULES = _PROFILE_RULES | {
    "has_merchant_id": "merchant_id <> ''",
    "valid_onboarded_at": "onboarded_at IS NOT NULL",
}

---
name: input-sanitization
description: Maintain normalization and sanitization of external Apify job content before storage.
---

# External job content

[Guardrails](../../rules/guardrails.md) own the enforceable trust boundary.
Read [the storage sanitizer](../../../services/normalizers/sanitization.py) and
[the Apify normalizer](../../../services/normalizers/apify_career_scraper.py)
before editing either. Preserve the current escape-before-cap-before-pattern-strip
order, per-field caps, optional-field handling and normalized output shape.
Do not add prompt wrappers to stored titles, companies, descriptions or worker
embedding inputs. The intelligence repository owns later prompt construction.

Validate with [sanitizer tests](../../../tests/services/test_ingestion_sanitization.py),
[normalizer tests](../../../tests/services/test_apify_career_scraper.py) and the
guarded offline suite. Check delimiter breakouts, long fields, optional values,
and stable normalization/deduplication results. Sanitization is defense in depth;
do not describe it as guaranteeing safe model behavior.

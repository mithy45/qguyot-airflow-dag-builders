-- Quality check for the ingested table: fail the flow if it came out empty.
SELECT COUNT(*) > 0
FROM `data-platform-prod.crm_raw.customers`

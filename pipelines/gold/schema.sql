
CREATE TABLE IF NOT EXISTS investigations (

    incident_id UUID PRIMARY KEY,

    repository_url TEXT,

    commit_sha TEXT,

    error TEXT,

    suspected_root_cause TEXT,

    affected_file TEXT,

    recommended_change TEXT,

    supporting_log_lines JSONB,

    proposed_change JSONB,

    report_json JSONB NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()

);


CREATE TABLE IF NOT EXISTS repair_decisions (

    proposal_id TEXT PRIMARY KEY,

    incident_id UUID NOT NULL
        REFERENCES investigations(incident_id),

    repository_url TEXT,

    commit_sha TEXT,

    affected_file TEXT,

    proposed_change JSONB NOT NULL,

    implemented_change JSONB,

    status TEXT NOT NULL
        CHECK (status IN ('applied', 'rejected')),

    source_verified BOOLEAN NOT NULL,

    repair_tested BOOLEAN NOT NULL,

    explanation TEXT,

    output_location TEXT,

    patched_sha256 TEXT,

    decided_at TIMESTAMPTZ NOT NULL

);


CREATE INDEX IF NOT EXISTS idx_repair_incident
ON repair_decisions(incident_id);


CREATE OR REPLACE VIEW investigation_gold AS

SELECT

    i.incident_id,

    i.repository_url,

    i.commit_sha,

    i.error,

    i.suspected_root_cause,

    i.affected_file,

    i.recommended_change,

    i.supporting_log_lines,

    i.proposed_change,

    d.proposal_id,

    d.implemented_change,

    CASE
        WHEN d.status IS NOT NULL THEN d.status
        WHEN i.proposed_change IS NULL THEN 'diagnosis_only'
        ELSE 'pending'
    END AS status,

    COALESCE(d.source_verified, FALSE)
        AS source_verified,

    COALESCE(d.repair_tested, FALSE)
        AS repair_tested,

    d.output_location,

    i.processed_at,

    d.decided_at

FROM investigations i

LEFT JOIN LATERAL (

    SELECT *

    FROM repair_decisions r

    WHERE r.incident_id = i.incident_id

        AND r.repository_url
            IS NOT DISTINCT FROM i.repository_url

        AND r.commit_sha
            IS NOT DISTINCT FROM i.commit_sha

        AND r.affected_file
            IS NOT DISTINCT FROM i.affected_file

        AND r.proposed_change ->> 'original_code'
            = i.proposed_change ->> 'original_code'

        AND r.proposed_change ->> 'replacement_code'
            = i.proposed_change ->> 'replacement_code'

    ORDER BY r.decided_at DESC

    LIMIT 1

) d ON TRUE;

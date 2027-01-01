-- Keep the source identity without retaining the study after the live owner drains.
ALTER TABLE adaptive_profiles ADD COLUMN archived_source_study_id bigint;
UPDATE adaptive_profiles SET archived_source_study_id=source_study_id, source_study_id=NULL
WHERE kind='manual' AND deleted_at IS NOT NULL AND source_study_id IS NOT NULL;

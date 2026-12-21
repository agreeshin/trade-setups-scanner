-- Preserve the published name on both upgrade paths. The fenced controller
-- reinitializes incompatible state without losing admission or other versions.
SELECT 1;

-- Keep manual FIFO selection and active-slot accounting independent of terminal history.
CREATE INDEX replay_runs_manual_queued ON replay_runs(id)
    WHERE origin='manual' AND status='queued';
CREATE INDEX replay_runs_manual_active ON replay_runs(id)
    WHERE origin='manual' AND status IN ('running','cancel_requested');

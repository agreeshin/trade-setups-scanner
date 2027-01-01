//! Constant-space cursors survive turns; latency slices admit work, never abort IO.
use super::*;

#[derive(Default)]
pub(super) struct ColdSchedule {
    ready: Option<String>,
    waiting: Option<String>,
    turn: u8,
}
impl ColdSchedule {
    pub fn select(&mut self, plans: &[SymbolPlan], count: usize) -> Vec<usize> {
        let (ready, waiting): (Vec<_>, Vec<_>) = (0..plans.len()).partition(|&index| {
            plans[index].specs.iter().any(|spec| !spec.pending && !spec.waiting)
        });
        let mut selected = Vec::with_capacity(count.min(plans.len()));
        for _ in 0..count.min(plans.len()) {
            // Three priority pages, then a reserved waiting page, even when a
            // turn admits only one page. Neither cursor resets on a retry.
            let priority = self.turn != 3;
            self.turn = (self.turn + 1) % 4;
            let (first, second, first_cursor, second_cursor) = if priority {
                (&ready, &waiting, &mut self.ready, &mut self.waiting)
            } else {
                (&waiting, &ready, &mut self.waiting, &mut self.ready)
            };
            let next = take_next(plans, first, first_cursor, &selected)
                .or_else(|| take_next(plans, second, second_cursor, &selected));
            if let Some(index) = next { selected.push(index); }
        }
        selected
    }
}
fn take_next(plans: &[SymbolPlan], indices: &[usize], cursor: &mut Option<String>, selected: &[usize]) -> Option<usize> {
    // cold_plans is ordered by epoch. Completed plans can disappear between waves.
    let start = cursor.as_ref().map_or(0, |key| indices.partition_point(|&i| &plans[i].epoch <= key));
    let &index = indices[start..].iter().chain(&indices[..start]).find(|i| !selected.contains(i))?;
    *cursor = Some(plans[index].epoch.clone());
    Some(index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adaptive::state::tests::fixture;
    fn plans() -> Vec<SymbolPlan> {
        let f = fixture();
        (0..822).map(|index| {
            let mut spec = f.spec.clone();
            spec.waiting = index < 810;
            SymbolPlan { epoch: format!("{index:03}"), instrument: f.instrument.clone(),
                catalog_id: index, specs: vec![spec], slots: BTreeMap::new() }
        }).collect()
    }
    #[test]
    fn completed_neighbor_does_not_skip_the_last_ready_plan() {
        let mut plans = plans();
        plans.truncate(814);
        let mut schedule = ColdSchedule::default();
        assert_eq!(schedule.select(&plans, 4), [810, 811, 812, 0]);
        plans.remove(811);
        let ids = schedule.select(&plans, 4).into_iter().map(|i| plans[i].catalog_id).collect::<Vec<_>>();
        assert_eq!(ids, [813, 810, 812, 1]);
    }
    #[test]
    fn restart_prioritizes_durable_ready_and_reserves_waiting_progress_across_single_page_turns() {
        let plans = plans();
        let mut schedule = ColdSchedule::default();
        let mut visited = BTreeSet::new();
        for turn in 0..3240 {
            let selected = schedule.select(&plans, 1);
            let index = selected[0];
            assert_eq!(index >= 810, turn % 4 != 3);
            visited.insert(index);
        }
        assert_eq!(visited.len(), 822, "the last waiting instrument must get a turn");
    }
    #[test]
    fn bounded_batches_are_distinct_and_survive_empty_or_shrinking_cohorts() {
        let mut schedule = ColdSchedule::default();
        let mut plans = plans();
        for _ in 0..20 {
            let selected = schedule.select(&plans, 4);
            assert_eq!(selected.len(), 4);
            assert_eq!(selected.iter().collect::<BTreeSet<_>>().len(), 4);
        }
        plans.truncate(2);
        assert_eq!(schedule.select(&plans, 4).len(), 2);
        plans.clear();
        assert!(schedule.select(&plans, 4).is_empty());
    }
}

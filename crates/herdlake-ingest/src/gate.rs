//! Skips periodic lake work while the lake has not changed.

/// Remembers the state (such as the lake version) that work last covered
/// completely.
#[derive(Debug)]
pub(crate) struct Gate<K> {
    done: Option<K>,
}

impl<K> Default for Gate<K> {
    fn default() -> Self {
        Self { done: None }
    }
}

impl<K: PartialEq> Gate<K> {
    /// Whether the work has to run at the state `now`; an unknown state
    /// always runs it.
    pub(crate) fn due(&self, now: &Option<K>) -> bool {
        now.is_none() || self.done != *now
    }

    /// The work ran. `seen` is the state read before it began, so what was
    /// written meanwhile brings it back; so does work left over
    /// (`complete` false).
    pub(crate) fn finish(&mut self, seen: Option<K>, complete: bool) {
        self.done = if complete { seen } else { None };
    }
}

#[cfg(test)]
mod tests {
    use super::Gate;

    #[test]
    fn work_runs_until_it_covered_the_current_state() {
        let mut g = Gate::default();
        assert!(g.due(&Some(1)), "nothing done yet");
        g.finish(Some(1), true);
        assert!(!g.due(&Some(1)));
        // Written while the work ran: the state read before it is older.
        assert!(g.due(&Some(2)));
        g.finish(Some(2), false);
        assert!(g.due(&Some(2)), "left over or failed work runs again");
        g.finish(Some(2), true);
        assert!(!g.due(&Some(2)));
        assert!(g.due(&None), "an unknown state always runs");
        g.finish(None, true);
        assert!(g.due(&None));
        assert!(g.due(&Some(2)));
    }
}

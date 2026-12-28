//! Dynamic task tree (spec 01, §6).
//!
//! The pipeline fetches a flat URL list; §6 grows it into a tree whose
//! levels are discovered at runtime. A **generator** yields children
//! lazily (C# `yield return` semantics: pull-based, suspension state), a
//! **seen-set** dedupes against cyclic citation graphs, a **crawl budget**
//! bounds the expansion, and **TaskError** carries the failure narrative.
//!
//! "Is this likely to change?" lens (Jason, 2026-12-28): the generator
//! shape, the seen-set, and the error carrier are the stable core; the
//! error *policy*, the *budget*, and the *expansion site* are parameters
//! that will move — so they stay enums/structs, not baked-in logic.

use std::collections::HashSet;

use serde::Serialize;

// ------------------------------------------------------------------ error

/// The error carrier (spec §6.7). Deliberately minimal: the task populates
/// it with whatever it wants, per the orchestrator's instructions, and the
/// model classifies (incidental / transient / systemic) by *reading* the
/// message. Rust's default error (`Box<dyn Error>` / `anyhow`) is an
/// erased narrative with no structured class — fine for the story, not for
/// the policy. This may grow a structured class/kind field later if
/// mechanical classification is ever needed; classify before erasing.
#[derive(Debug, Clone, Serialize)]
pub struct TaskError {
    pub error_message: String,
}

impl TaskError {
    pub fn new(error_message: impl Into<String>) -> Self {
        Self {
            error_message: error_message.into(),
        }
    }
}

/// The error policy, set per enqueue (`on_error`). Spec §6.7: a line, not a
/// switch — fail-fast ← errors-as-items ← tripwire.
///
/// * [`ErrorPolicy::Continue`] — a failed fetch publishes as an item; the
///   queue continues (the current mpsc-mcp behavior, and the default for a
///   plain URL enqueue so the 986-URL case keeps flowing).
/// * [`ErrorPolicy::FailFast`] — the first error cancels the generation.
///   The declared-job default in spirit; the orchestrator's judgment still
///   governs crawl-level continuation.
/// * [`ErrorPolicy::Tripwire`] — opt-in for crawl-shaped jobs: pause (not
///   cancel) once `tripwire_errors` errors accumulate, so one bad page
///   doesn't cascade. The model wakes, reads the trip, decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ErrorPolicy {
    #[default]
    Continue,
    FailFast,
    Tripwire,
}

// ------------------------------------------------------------------ child

/// One lazily-yielded child of the tree (spec §6.3). `depth` is the blast
/// radius knob (§6.7): a depth-0 generator that fails orphans the whole
/// crawl, a deep one orphans only its own subtree.
#[derive(Debug, Clone)]
pub struct ChildItem {
    pub url: String,
    pub doi: Option<String>,
    /// Levels below the root (0 = root). Bounds the crawl + scales blast
    /// radius.
    pub depth: usize,
    /// The job id that yielded this child, once known.
    pub parent_id: Option<i64>,
}

impl ChildItem {
    pub fn url(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            doi: None,
            depth: 0,
            parent_id: None,
        }
    }

    pub fn doi(mut self, doi: impl Into<String>) -> Self {
        self.doi = Some(doi.into());
        self
    }

    pub fn depth(mut self, depth: usize) -> Self {
        self.depth = depth;
        self
    }

    pub fn parent_id(mut self, id: i64) -> Self {
        self.parent_id = Some(id);
        self
    }
}

// -------------------------------------------------------------- generator

/// A generator: a **manual state machine** that yields children lazily
/// (spec §6.3). It is an [`Iterator`] — pull-based, with suspension state
/// preserved between yields — and the drain pulls `next()` and enqueues.
///
/// Why a named state machine and not an adapter-closure chain: Rust's
/// native `yield` generators are still unstable, so a hand-written
/// `impl Iterator` is the stable path to the same semantics; and the
/// suspension state must be *inspectable and parkable* (one value you can
/// hold, log, snapshot, resume) for the pause semantics in §6.7. An adapter
/// chain fragments that state across anonymous adapters. Adapter composition
/// (`filter`/`take`) still composes on top for per-item transforms.
pub trait Generator: Iterator<Item = ChildItem> + Send {}

impl<T: Iterator<Item = ChildItem> + Send> Generator for T {}

// ---------------------------------------------------------------- seen-set

/// Per-crawl cycle detection (spec §6.5.1). Citation graphs are cyclic —
/// A cites B and B cites A — so children are checked against a seen-set
/// keyed on **both DOI and URL**: a child is a duplicate if it matches
/// either. Scope is per-crawl (reset with the generation).
#[derive(Debug, Default)]
pub struct SeenSet {
    dois: HashSet<String>,
    urls: HashSet<String>,
}

impl SeenSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record the child's keys. Returns `true` if it was new (neither its
    /// DOI nor URL had been seen) and is now recorded; `false` if it was a
    /// duplicate (and is left unrecorded).
    pub fn insert_if_new(&mut self, item: &ChildItem) -> bool {
        let url_seen = self.urls.contains(&item.url);
        let doi_seen = item
            .doi
            .as_ref()
            .map(|d| self.dois.contains(d))
            .unwrap_or(false);
        if url_seen || doi_seen {
            return false;
        }
        self.urls.insert(item.url.clone());
        if let Some(d) = &item.doi {
            self.dois.insert(d.clone());
        }
        true
    }

    pub fn len(&self) -> usize {
        self.urls.len()
    }

    pub fn is_empty(&self) -> bool {
        self.urls.is_empty()
    }

    pub fn clear(&mut self) {
        self.dois.clear();
        self.urls.clear();
    }
}

// ------------------------------------------------------------------ budget

/// Crawl-local budget (spec §6.5.2). One budget governs the whole crawl —
/// not reset per generation or per enqueue — and the depth cap is
/// model-decided: the orchestrator ranks which branches are worth the
/// fetch. `None` = unbounded on that axis.
#[derive(Debug, Clone, Copy, Default)]
pub struct CrawlBudget {
    /// Maximum depth a child may occupy (model-decided).
    pub max_depth: Option<usize>,
    /// Maximum total children the crawl may enqueue.
    pub max_children: Option<usize>,
}

impl CrawlBudget {
    pub fn new() -> Self {
        Self::default()
    }

    /// Does this child fit the budget, given `spent` children already
    /// enqueued?
    pub fn allows(&self, item: &ChildItem, spent: usize) -> bool {
        if let Some(d) = self.max_depth {
            if item.depth > d {
                return false;
            }
        }
        if let Some(m) = self.max_children {
            if spent >= m {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_error_carries_message() {
        let e = TaskError::new("auth/403 from doi.org");
        assert_eq!(e.error_message, "auth/403 from doi.org");
    }

    #[test]
    fn error_policy_defaults_to_continue() {
        assert_eq!(ErrorPolicy::default(), ErrorPolicy::Continue);
    }

    #[test]
    fn seen_set_dedupes_on_url() {
        let mut s = SeenSet::new();
        let a = ChildItem::url("http://x/a");
        assert!(s.insert_if_new(&a), "first a is new");
        assert!(!s.insert_if_new(&a), "second a is a dup");
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn seen_set_dedupes_on_doi_even_when_url_differs() {
        let mut s = SeenSet::new();
        let a = ChildItem::url("http://x/a").doi("10.1/abc");
        let b = ChildItem::url("http://mirror/a").doi("10.1/abc");
        assert!(s.insert_if_new(&a));
        assert!(!s.insert_if_new(&b), "same DOI, different URL → dup");
    }

    #[test]
    fn seen_set_allows_same_doi_different_url_when_neither_seen() {
        let mut s = SeenSet::new();
        // Two distinct papers, distinct DOI and URL.
        let a = ChildItem::url("http://x/a").doi("10.1/a");
        let b = ChildItem::url("http://x/b").doi("10.1/b");
        assert!(s.insert_if_new(&a));
        assert!(s.insert_if_new(&b));
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn seen_set_clear_resets() {
        let mut s = SeenSet::new();
        s.insert_if_new(&ChildItem::url("http://x/a"));
        assert!(!s.is_empty());
        s.clear();
        assert!(s.is_empty());
        assert!(s.insert_if_new(&ChildItem::url("http://x/a")));
    }

    #[test]
    fn budget_depth_cap() {
        let b = CrawlBudget {
            max_depth: Some(2),
            max_children: None,
        };
        assert!(b.allows(&ChildItem::url("x").depth(2), 0));
        assert!(!b.allows(&ChildItem::url("x").depth(3), 0));
    }

    #[test]
    fn budget_children_cap() {
        let b = CrawlBudget {
            max_depth: None,
            max_children: Some(3),
        };
        assert!(b.allows(&ChildItem::url("x"), 2));
        assert!(!b.allows(&ChildItem::url("x"), 3));
    }

    #[test]
    fn budget_unbounded_by_default() {
        let b = CrawlBudget::new();
        assert!(b.allows(&ChildItem::url("x").depth(99), 999));
    }

    /// A sample state-machine generator: yields a fixed list, one at a time
    /// (the manual-`impl Iterator` shape §6.3 calls for).
    struct ListGen {
        items: std::vec::IntoIter<ChildItem>,
    }
    impl Iterator for ListGen {
        type Item = ChildItem;
        fn next(&mut self) -> Option<ChildItem> {
            self.items.next()
        }
    }

    #[test]
    fn generator_is_a_pull_based_state_machine() {
        let mut g = ListGen {
            items: vec![
                ChildItem::url("a"),
                ChildItem::url("b"),
                ChildItem::url("c"),
            ]
            .into_iter(),
        };
        // Pull one at a time — suspension between yields.
        assert_eq!(g.next().unwrap().url, "a");
        assert_eq!(g.next().unwrap().url, "b");
        assert_eq!(g.next().unwrap().url, "c");
        assert!(g.next().is_none());
    }

    #[test]
    fn generator_satisfies_the_trait() {
        fn takes<G: Generator>(mut g: G) -> Vec<String> {
            g.by_ref().map(|c| c.url).collect()
        }
        let g = ListGen {
            items: vec![ChildItem::url("x"), ChildItem::url("y")].into_iter(),
        };
        assert_eq!(takes(g), vec!["x".to_string(), "y".to_string()]);
    }
}
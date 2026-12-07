//! Serving tool calls from an item's recorded mocks (RFC 0017, "Tool mocks").

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Mutex, MutexGuard, PoisonError};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{MockMatcher, MockResult, ToolMock, UnmockedToolPolicy};
use crate::experiment::{ItemFailure, ItemFailureKind};
use crate::id::ToolName;

/// Most differing keys a `mock_mismatch` message names.
const MAX_NAMED_KEYS: usize = 8;

/// The mocks of one item, with their use state. Shared (in an `Arc`) by the tool loop,
/// which calls [`take`](Self::take) for each tool call, and the experiment runner, which
/// reads [`report`](Self::report) and [`failure`](Self::failure) after the run.
///
/// Matching, for each call:
///
/// 1. Among the unused mocks of the tool, in item order, the first
///    [`MockMatcher::Arguments`] mock whose arguments equal the call's, else the first
///    [`MockMatcher::Any`] mock. A mock serves one call.
/// 2. No match while the tool has mocks: `mock_exhausted` when all were used, else
///    `mock_mismatch`, naming the keys where the closest mock differs.
/// 3. The tool has no mock: [`UnmockedToolPolicy::Allow`] runs it live, any other policy
///    fails with `tool_not_mocked`.
///
/// A mock whose matcher or result this version cannot read must never turn into a live
/// call: a set holding one starts failed with `mock_mismatch`, so
/// [`failure`](Self::failure) tells the runner to fail the item before its target runs,
/// and every [`take`](Self::take) fails.
///
/// ```
/// use krusta_core::dataset::{MockDecision, MockMatcher, MockResult, MockSet, ToolMock, UnmockedToolPolicy};
/// use krusta_core::experiment::ItemFailureKind;
/// use krusta_core::id::ToolName;
/// use serde_json::json;
///
/// let search = ToolName::try_from("search")?;
/// let mock = ToolMock::new(
///     search.clone(),
///     MockMatcher::Any,
///     MockResult::Output { output: json!(["a result"]) },
/// );
/// let mocks = MockSet::new(vec![mock], UnmockedToolPolicy::Deny);
///
/// assert!(matches!(mocks.take(&search, &json!({"q": "x"})), MockDecision::Mocked(_)));
/// // The only mock is used up.
/// assert!(matches!(mocks.take(&search, &json!({"q": "x"})), MockDecision::Fail(_)));
/// assert_eq!(mocks.failure().map(|f| f.kind), Some(ItemFailureKind::MockExhausted));
/// assert_eq!(mocks.report().used, vec![0]);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub struct MockSet {
    mocks: Vec<ToolMock>,
    policy: UnmockedToolPolicy,
    /// Never held across an `.await`: every method locks, updates and returns.
    state: Mutex<MockState>,
}

#[derive(Debug, Default)]
struct MockState {
    /// Indexes of used mocks, in call order.
    used: Vec<usize>,
    live_calls: Vec<ToolName>,
    /// The first failure; every later `take` returns it again.
    failure: Option<ItemFailure>,
}

impl MockState {
    fn is_used(&self, index: usize) -> bool {
        self.used.contains(&index)
    }

    fn fail(&mut self, kind: ItemFailureKind, message: String) -> MockDecision {
        let failure = ItemFailure::new(kind, message);
        self.failure.get_or_insert_with(|| failure.clone());
        MockDecision::Fail(failure)
    }
}

impl MockSet {
    /// The mocks of one item, none used yet, with the item's effective policy for tools
    /// without mocks. Starts failed when a mock has a matcher or result this version
    /// cannot read.
    pub fn new(mocks: Vec<ToolMock>, policy: UnmockedToolPolicy) -> Self {
        let unreadable = mocks.iter().position(|mock| {
            mock.matcher == MockMatcher::Unknown || mock.result == MockResult::Unknown
        });
        let failure = unreadable.map(|index| {
            ItemFailure::new(
                ItemFailureKind::MockMismatch,
                format!(
                    "mock {index} of `{}` has a matcher or result type this version cannot read",
                    mocks[index].tool
                ),
            )
        });
        Self {
            mocks,
            policy,
            state: Mutex::new(MockState {
                failure,
                ..MockState::default()
            }),
        }
    }

    /// The item's mocks, in item order.
    pub fn mocks(&self) -> &[ToolMock] {
        &self.mocks
    }

    /// What tools without mocks do.
    pub const fn policy(&self) -> UnmockedToolPolicy {
        self.policy
    }

    /// The decision for one call of `tool` with `arguments`; uses the matched mock and
    /// records the call in the report. The tool loop calls it for every call of one model
    /// response in the order the response lists them, before running any.
    ///
    /// Once a call has failed, the run is over: every later call returns the first
    /// failure again and uses no mock.
    pub fn take(&self, tool: &ToolName, arguments: &Value) -> MockDecision {
        let mut state = self.lock();
        if let Some(failure) = &state.failure {
            return MockDecision::Fail(failure.clone());
        }
        let mut has_mocks = false;
        let mut has_unused = false;
        let mut by_arguments = None;
        let mut any = None;
        for (index, mock) in self.mocks.iter().enumerate() {
            if &mock.tool != tool {
                continue;
            }
            has_mocks = true;
            if state.is_used(index) {
                continue;
            }
            has_unused = true;
            match &mock.matcher {
                MockMatcher::Arguments { .. } if mock.matcher.matches(arguments) => {
                    by_arguments = Some(index);
                    break;
                }
                MockMatcher::Any => {
                    any.get_or_insert(index);
                }
                MockMatcher::Arguments { .. } | MockMatcher::Unknown => {}
            }
        }
        if let Some(index) = by_arguments.or(any) {
            state.used.push(index);
            // `new` failed the set if any result were `Unknown`.
            return MockDecision::Mocked(self.mocks[index].result.clone());
        }
        if !has_mocks {
            if self.policy.allows_live_calls() {
                state.live_calls.push(tool.clone());
                return MockDecision::RunLive;
            }
            return state.fail(
                ItemFailureKind::ToolNotMocked,
                format!("`{tool}` has no mock and unmocked tools are denied"),
            );
        }
        if !has_unused {
            return state.fail(
                ItemFailureKind::MockExhausted,
                format!("every mock of `{tool}` was already used"),
            );
        }
        let message = self.mismatch_message(&state, tool, arguments);
        state.fail(ItemFailureKind::MockMismatch, message)
    }

    /// Records that a call of `tool` would make the run wait (an approval). A run served
    /// from mocks never waits, since a resumed run carries no mocks (RFC 0017): the set fails with
    /// `wait_in_experiment` unless it already failed, and returns its first failure. The
    /// runner that serves mocks then fails the run.
    ///
    /// ```
    /// use krusta_core::dataset::{MockSet, UnmockedToolPolicy};
    /// use krusta_core::experiment::ItemFailureKind;
    /// use krusta_core::id::ToolName;
    ///
    /// let mocks = MockSet::new(Vec::new(), UnmockedToolPolicy::Allow);
    /// let failure = mocks.refuse_wait(&ToolName::try_from("refund")?);
    /// assert_eq!(failure.kind, ItemFailureKind::WaitInExperiment);
    /// assert_eq!(mocks.failure(), Some(failure));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn refuse_wait(&self, tool: &ToolName) -> ItemFailure {
        self.refuse(format!(
            "`{tool}` needs approval, and an experiment run never waits"
        ))
    }

    /// Records that the run suspended for `reason` with no tool call known to wait for:
    /// like [`refuse_wait`](Self::refuse_wait), for a runner whose suspension names no
    /// tool.
    ///
    /// ```
    /// use krusta_core::dataset::{MockSet, UnmockedToolPolicy};
    /// use krusta_core::experiment::ItemFailureKind;
    ///
    /// let mocks = MockSet::new(Vec::new(), UnmockedToolPolicy::Deny);
    /// let failure = mocks.refuse_suspension("rate limited");
    /// assert_eq!(failure.kind, ItemFailureKind::WaitInExperiment);
    /// assert!(failure.message.contains("rate limited"));
    /// ```
    pub fn refuse_suspension(&self, reason: &str) -> ItemFailure {
        self.refuse(format!(
            "the run suspended ({reason}), and an experiment run never waits"
        ))
    }

    /// Fails the set with `wait_in_experiment` unless it already failed; its first failure.
    fn refuse(&self, message: String) -> ItemFailure {
        let mut state = self.lock();
        state
            .failure
            .get_or_insert_with(|| ItemFailure::new(ItemFailureKind::WaitInExperiment, message))
            .clone()
    }

    /// Which mocks were used, which were left, and which calls were allowed to run for real.
    pub fn report(&self) -> ToolMockReport {
        let state = self.lock();
        let used = state.used.iter().copied().map(index_u32).collect();
        let unused = (0..self.mocks.len())
            .filter(|index| !state.is_used(*index))
            .map(index_u32)
            .collect();
        ToolMockReport {
            used,
            unused,
            live_calls: state.live_calls.clone(),
        }
    }

    /// The first failure, if any: an unreadable mock found by [`new`](Self::new) (the
    /// item fails before its target runs), or the first one [`take`](Self::take)
    /// returned. The runner copies it to the item's result.
    pub fn failure(&self) -> Option<ItemFailure> {
        self.lock().failure.clone()
    }

    /// The state stays consistent at every step, so a panic elsewhere while it was locked
    /// leaves nothing half done: a poisoned lock is used as is.
    fn lock(&self) -> MutexGuard<'_, MockState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Names the keys where the closest unused `Arguments` mock of `tool` differs from the
    /// call's arguments, never their values (they may hold secrets).
    fn mismatch_message(&self, state: &MockState, tool: &ToolName, arguments: &Value) -> String {
        let closest = self
            .mocks
            .iter()
            .enumerate()
            .filter(|(index, mock)| &mock.tool == tool && !state.is_used(*index))
            .filter_map(|(_, mock)| match &mock.matcher {
                MockMatcher::Arguments {
                    arguments: expected,
                } => differing_keys(expected, arguments),
                MockMatcher::Any | MockMatcher::Unknown => None,
            })
            .min_by_key(BTreeSet::len);
        let base = format!("`{tool}` was called with arguments no unused mock matches");
        match closest {
            Some(keys) if !keys.is_empty() => {
                let named: Vec<&str> = keys.iter().take(MAX_NAMED_KEYS).copied().collect();
                let more = keys.len().saturating_sub(MAX_NAMED_KEYS);
                let suffix = if more > 0 {
                    format!(" and {more} more")
                } else {
                    String::new()
                };
                format!(
                    "{base}; the closest mock differs in {}{suffix}",
                    named.join(", ")
                )
            }
            _ => base,
        }
    }
}

/// The top-level keys whose values differ (or that only one side has), when both are
/// objects.
fn differing_keys<'a>(expected: &'a Value, actual: &'a Value) -> Option<BTreeSet<&'a str>> {
    let (Value::Object(expected), Value::Object(actual)) = (expected, actual) else {
        return None;
    };
    let keys = expected
        .keys()
        .chain(actual.keys())
        .filter(|key| expected.get(key.as_str()) != actual.get(key.as_str()))
        .map(String::as_str)
        .collect();
    Some(keys)
}

/// An item holds far fewer than `u32::MAX` mocks (an item is at most 1 MiB), so this
/// never saturates.
fn index_u32(index: usize) -> u32 {
    u32::try_from(index).unwrap_or(u32::MAX)
}

impl fmt::Debug for MockSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockSet")
            .field("mocks", &self.mocks)
            .field("policy", &self.policy)
            .field("state", &*self.lock())
            .finish()
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MockSet>();
};

/// What [`MockSet::take`] decided for one tool call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum MockDecision {
    /// Return this recorded result; the tool, its policy chain and approval do not run.
    Mocked(MockResult),
    /// No mock covers the tool and live calls are allowed: run the real tool, through its
    /// policy chain.
    RunLive,
    /// Fail the run at once with [`ErrorCode::MockFailed`](crate::ErrorCode::MockFailed);
    /// never retried.
    Fail(ItemFailure),
}

/// Per item: which mocks were used, which were left, and which calls were allowed to run
/// for real. Unused mocks do not fail the item; scorers that check the trajectory see them
/// here.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ToolMockReport {
    /// Indexes into the item's `tool_mocks` that served a call, in call order. The tool
    /// loop takes every call of a model response before running any, so when a later
    /// call of that response fails, earlier ones are listed here although the run ended
    /// before they ran.
    #[serde(default)]
    pub used: Vec<u32>,
    /// Indexes into the item's `tool_mocks` that served no call, in item order.
    #[serde(default)]
    pub unused: Vec<u32>,
    /// Calls allowed to run for real (no mock, policy `allow`), in call order; as with
    /// `used`, a call listed here may not have run when a later call failed.
    #[serde(default)]
    pub live_calls: Vec<ToolName>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Result;
    use serde_json::json;
    use std::sync::Arc;

    fn tool(name: &str) -> Result<ToolName> {
        ToolName::try_from(name)
    }

    fn output(value: Value) -> MockResult {
        MockResult::Output { output: value }
    }

    fn with_arguments(name: &str, arguments: Value, result: Value) -> Result<ToolMock> {
        Ok(ToolMock::new(
            tool(name)?,
            MockMatcher::Arguments { arguments },
            output(result),
        ))
    }

    fn mocked(decision: MockDecision) -> Option<Value> {
        match decision {
            MockDecision::Mocked(MockResult::Output { output }) => Some(output),
            _ => None,
        }
    }

    fn failed(decision: MockDecision) -> Option<ItemFailure> {
        match decision {
            MockDecision::Fail(failure) => Some(failure),
            _ => None,
        }
    }

    #[test]
    fn an_arguments_match_wins_over_an_earlier_any() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![
                ToolMock::new(search.clone(), MockMatcher::Any, output(json!("any"))),
                with_arguments("search", json!({"q": "x"}), json!("exact"))?,
            ],
            UnmockedToolPolicy::Deny,
        );
        assert_eq!(
            mocked(mocks.take(&search, &json!({"q": "x"}))),
            Some(json!("exact"))
        );
        assert_eq!(
            mocked(mocks.take(&search, &json!({"q": "x"}))),
            Some(json!("any"))
        );
        assert_eq!(mocks.report().used, vec![1, 0]);
        assert_eq!(mocks.failure(), None);
        Ok(())
    }

    #[test]
    fn identical_calls_consume_mocks_in_item_order() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![
                with_arguments("search", json!({"q": "x"}), json!(1))?,
                with_arguments("search", json!({"q": "x"}), json!(2))?,
            ],
            UnmockedToolPolicy::Deny,
        );
        assert_eq!(
            mocked(mocks.take(&search, &json!({"q": "x"}))),
            Some(json!(1))
        );
        assert_eq!(
            mocked(mocks.take(&search, &json!({"q": "x"}))),
            Some(json!(2))
        );
        let failure = failed(mocks.take(&search, &json!({"q": "x"})));
        assert_eq!(
            failure.map(|f| f.kind),
            Some(ItemFailureKind::MockExhausted)
        );
        Ok(())
    }

    #[test]
    fn arguments_compare_as_json_values() -> Result<()> {
        let search = tool("search")?;
        let take = |arguments: Value| -> Result<MockDecision> {
            let mocks = MockSet::new(
                vec![with_arguments(
                    "search",
                    json!({"a": 1, "b": [1, 2]}),
                    json!("hit"),
                )?],
                UnmockedToolPolicy::Deny,
            );
            Ok(mocks.take(&search, &arguments))
        };
        // Order of array items and number types matter; key order does not.
        assert!(failed(take(json!({"a": 1, "b": [2, 1]}))?).is_some());
        assert!(failed(take(json!({"a": 1.0, "b": [1, 2]}))?).is_some());
        assert_eq!(
            mocked(take(json!({"b": [1, 2], "a": 1}))?),
            Some(json!("hit"))
        );
        Ok(())
    }

    #[test]
    fn a_mismatch_names_the_closest_mocks_keys_but_not_values() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![
                with_arguments("search", json!({"q": "a", "k": 1, "z": 0}), json!(1))?,
                with_arguments("search", json!({"q": "secret-a", "k": 2}), json!(2))?,
            ],
            UnmockedToolPolicy::Deny,
        );
        let failure = failed(mocks.take(&search, &json!({"q": "secret-b", "k": 2})));
        let failure = failure.ok_or_else(|| crate::Error::internal("expected a failure"))?;
        assert_eq!(failure.kind, ItemFailureKind::MockMismatch);
        assert!(
            failure.message.ends_with("the closest mock differs in q"),
            "{}",
            failure.message
        );
        assert!(!failure.message.contains("secret"));
        assert_eq!(
            mocks.failure().map(|f| f.kind),
            Some(ItemFailureKind::MockMismatch)
        );
        assert_eq!(mocks.report().used, Vec::<u32>::new());
        Ok(())
    }

    #[test]
    fn tools_without_mocks_follow_the_policy() -> Result<()> {
        let search = tool("search")?;
        let fetch = tool("fetch")?;
        let mock = || with_arguments("search", json!({}), json!(1));

        let deny = MockSet::new(vec![mock()?], UnmockedToolPolicy::Deny);
        let failure = failed(deny.take(&fetch, &json!({})));
        assert_eq!(
            failure.map(|f| f.kind),
            Some(ItemFailureKind::ToolNotMocked)
        );
        assert_eq!(deny.report().live_calls, Vec::<ToolName>::new());

        let unknown = MockSet::new(vec![mock()?], UnmockedToolPolicy::Unknown);
        let failure = failed(unknown.take(&fetch, &json!({})));
        assert_eq!(
            failure.map(|f| f.kind),
            Some(ItemFailureKind::ToolNotMocked)
        );

        let allow = MockSet::new(vec![mock()?], UnmockedToolPolicy::Allow);
        assert_eq!(allow.take(&fetch, &json!({})), MockDecision::RunLive);
        // A tool with mocks never runs live, whatever the policy.
        assert_eq!(mocked(allow.take(&search, &json!({}))), Some(json!(1)));
        assert!(failed(allow.take(&search, &json!({}))).is_some());
        assert_eq!(allow.report().live_calls, vec![fetch]);
        Ok(())
    }

    #[test]
    fn unreadable_mocks_never_serve_a_call() -> Result<()> {
        let search = tool("search")?;
        let unknown_result = MockSet::new(
            vec![ToolMock::new(
                search.clone(),
                MockMatcher::Any,
                MockResult::Unknown,
            )],
            UnmockedToolPolicy::Allow,
        );
        let failure = failed(unknown_result.take(&search, &json!({})));
        assert_eq!(failure.map(|f| f.kind), Some(ItemFailureKind::MockMismatch));
        assert_eq!(unknown_result.report().unused, vec![0]);

        let unknown_matcher = MockSet::new(
            vec![ToolMock::new(
                search.clone(),
                MockMatcher::Unknown,
                output(json!(1)),
            )],
            UnmockedToolPolicy::Allow,
        );
        let failure = failed(unknown_matcher.take(&search, &json!({})));
        assert_eq!(failure.map(|f| f.kind), Some(ItemFailureKind::MockMismatch));
        assert_eq!(unknown_matcher.report().live_calls, Vec::<ToolName>::new());
        Ok(())
    }

    #[test]
    fn an_unreadable_mock_fails_the_set_before_any_call() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![
                ToolMock::new(search.clone(), MockMatcher::Any, output(json!(1))),
                ToolMock::new(tool("fetch")?, MockMatcher::Unknown, output(json!(2))),
            ],
            UnmockedToolPolicy::Allow,
        );
        // The runner sees it, with its message, before the target runs.
        let up_front = mocks
            .failure()
            .ok_or_else(|| crate::Error::internal("expected a failure"))?;
        assert_eq!(up_front.kind, ItemFailureKind::MockMismatch);
        assert!(
            up_front.message.contains("mock 1 of `fetch`"),
            "{}",
            up_front.message
        );
        // A call the readable mock would serve still fails.
        let failure = failed(mocks.take(&search, &json!({})));
        let failure = failure.ok_or_else(|| crate::Error::internal("expected a failure"))?;
        assert!(
            failure.message.contains("mock 1 of `fetch`"),
            "{}",
            failure.message
        );
        assert_eq!(mocks.report().used, Vec::<u32>::new());
        Ok(())
    }

    #[test]
    fn the_first_failure_is_kept_and_errors_are_served() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![ToolMock::new(
                search.clone(),
                MockMatcher::Any,
                MockResult::Error {
                    message: "rate limited".into(),
                },
            )],
            UnmockedToolPolicy::Deny,
        );
        assert_eq!(
            mocks.take(&search, &json!({})),
            MockDecision::Mocked(MockResult::Error {
                message: "rate limited".into()
            })
        );
        assert!(failed(mocks.take(&tool("fetch")?, &json!({}))).is_some());
        let later = failed(mocks.take(&search, &json!({})));
        // A later call reports the first failure's kind, not its own (`mock_exhausted`).
        assert_eq!(later.map(|f| f.kind), Some(ItemFailureKind::ToolNotMocked));
        assert_eq!(
            mocks.failure().map(|f| f.kind),
            Some(ItemFailureKind::ToolNotMocked)
        );
        Ok(())
    }

    #[test]
    fn nothing_is_used_after_a_failure() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![with_arguments("search", json!({}), json!(1))?],
            UnmockedToolPolicy::Deny,
        );
        assert!(failed(mocks.take(&tool("fetch")?, &json!({}))).is_some());
        assert!(failed(mocks.take(&search, &json!({}))).is_some());
        assert_eq!(mocks.report().used, Vec::<u32>::new());
        assert_eq!(mocks.report().unused, vec![0]);
        Ok(())
    }

    #[test]
    fn a_refused_wait_keeps_an_earlier_failure() -> Result<()> {
        let mocks = MockSet::new(Vec::new(), UnmockedToolPolicy::Deny);
        assert!(failed(mocks.take(&tool("search")?, &json!({}))).is_some());
        let failure = mocks.refuse_wait(&tool("refund")?);
        assert_eq!(failure.kind, ItemFailureKind::ToolNotMocked);
        assert_eq!(mocks.failure(), Some(failure));
        Ok(())
    }

    #[test]
    fn the_first_any_mock_serves_first() -> Result<()> {
        let search = tool("search")?;
        let mocks = MockSet::new(
            vec![
                ToolMock::new(search.clone(), MockMatcher::Any, output(json!("first"))),
                ToolMock::new(search.clone(), MockMatcher::Any, output(json!("second"))),
            ],
            UnmockedToolPolicy::Deny,
        );
        assert_eq!(mocked(mocks.take(&search, &json!(1))), Some(json!("first")));
        assert_eq!(
            mocked(mocks.take(&search, &json!(2))),
            Some(json!("second"))
        );
        assert_eq!(mocks.report().used, vec![0, 1]);
        Ok(())
    }

    #[test]
    fn a_mismatch_names_at_most_eight_keys() -> Result<()> {
        let search = tool("search")?;
        let expected: serde_json::Map<String, Value> =
            (0..10).map(|n| (format!("k{n}"), json!(n))).collect();
        let mocks = MockSet::new(
            vec![with_arguments("search", Value::Object(expected), json!(1))?],
            UnmockedToolPolicy::Deny,
        );
        let failure = failed(mocks.take(&search, &json!({})))
            .ok_or_else(|| crate::Error::internal("expected a failure"))?;
        assert!(
            failure
                .message
                .ends_with("differs in k0, k1, k2, k3, k4, k5, k6, k7 and 2 more"),
            "{}",
            failure.message
        );
        Ok(())
    }

    #[test]
    fn the_report_lists_used_and_unused_mocks() -> Result<()> {
        let mocks = MockSet::new(
            vec![
                with_arguments("a", json!({}), json!(0))?,
                with_arguments("b", json!({}), json!(1))?,
                with_arguments("a", json!({}), json!(2))?,
            ],
            UnmockedToolPolicy::Deny,
        );
        mocks.take(&tool("b")?, &json!({}));
        mocks.take(&tool("a")?, &json!({}));
        let report = mocks.report();
        assert_eq!(report.used, vec![1, 0]);
        assert_eq!(report.unused, vec![2]);
        assert_eq!(
            serde_json::to_value(&report)
                .map_err(|err| crate::Error::internal("cannot serialize").with_source(err))?,
            json!({"used": [1, 0], "unused": [2], "live_calls": []})
        );
        Ok(())
    }

    #[test]
    fn a_shared_set_serves_each_mock_once() -> Result<()> {
        let search = tool("search")?;
        let mocks: Vec<ToolMock> = (0..16)
            .map(|n| with_arguments("search", json!({}), json!(n)))
            .collect::<Result<_>>()?;
        let set = Arc::new(MockSet::new(mocks, UnmockedToolPolicy::Deny));
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let set = Arc::clone(&set);
                let search = search.clone();
                std::thread::spawn(move || mocked(set.take(&search, &json!({}))))
            })
            .collect();
        let mut served = Vec::new();
        for handle in handles {
            let value = handle
                .join()
                .map_err(|_| crate::Error::internal("a thread panicked"))?;
            served.push(value);
        }
        assert!(served.iter().all(Option::is_some));
        assert_eq!(set.report().unused, Vec::<u32>::new());
        let mut used = set.report().used;
        used.sort_unstable();
        assert_eq!(used, (0..16).collect::<Vec<u32>>());
        Ok(())
    }
}

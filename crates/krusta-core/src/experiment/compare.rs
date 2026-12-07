//! Computing an [`ExperimentComparison`] (RFC 0017, "Comparison"). Every
//! [`ExperimentStore`](crate::connector::ExperimentStore) loads the experiments and their
//! results its own way and builds the answer here, so the numbers never differ between
//! backends.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    Experiment, ExperimentComparison, ItemComparison, ItemResult, MAX_COMPARED_EXPERIMENTS,
    MAX_COMPARISON_ITEMS, ScoreAggregate, ScorerComparison,
};
use crate::dataset::item_cursor;
use crate::error::{Error, Result};
use crate::id::{DatasetItemId, ExperimentId, ScorerName};
use crate::page::{Page, PageRequest};
use crate::score::{ScoreDirection, ScoreResult};

/// Two values closer than this count as unchanged.
const UNCHANGED_WITHIN: f64 = 1e-9;

/// `invalid_input` unless `others` names 1 to 9 experiments, all distinct and none of them
/// `baseline`.
///
/// ```
/// use krusta_core::experiment::check_compared;
/// use krusta_core::id::ExperimentId;
///
/// let (a, b) = (ExperimentId::try_from("exp_a")?, ExperimentId::try_from("exp_b")?);
/// check_compared(&a, &[b.clone()])?;
/// assert!(check_compared(&a, &[]).is_err());
/// assert!(check_compared(&a, &[a.clone()]).is_err());
/// assert!(check_compared(&a, &[b.clone(), b]).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn check_compared(baseline: &ExperimentId, others: &[ExperimentId]) -> Result<()> {
    let max_others = MAX_COMPARED_EXPERIMENTS - 1;
    if !(1..=max_others).contains(&others.len()) {
        return Err(Error::invalid_input(format!(
            "a comparison names 1 to {max_others} experiments besides the baseline"
        )));
    }
    let mut seen = BTreeSet::from([baseline]);
    if let Some(twice) = others.iter().find(|id| !seen.insert(*id)) {
        return Err(Error::invalid_input(format!(
            "experiment `{twice}` is named twice in the comparison"
        )));
    }
    Ok(())
}

impl ExperimentComparison {
    /// The comparison of `experiments` (the baseline first) from `results`, every stored
    /// result of each experiment in the same order, with the page of items `page` asks
    /// for (by item id, at most [`MAX_COMPARISON_ITEMS`], cursor: the last item id).
    ///
    /// Each list holds one result per item (the stored one, latest attempt); a second
    /// result of the same item replaces the first. `invalid_input` for experiments of
    /// different datasets or a malformed cursor; `internal` when `results` does not have
    /// one list per experiment or the list counts break [`check_compared`]. Results in the
    /// page carry no `output`, so callers may pass them without it.
    ///
    /// Synchronous CPU work over every result: async backends run it in `spawn_blocking`
    /// (AGENTS.md rule 13).
    ///
    /// ```
    /// use krusta_core::dataset::DatasetVersion;
    /// use krusta_core::experiment::{
    ///     CreateExperimentRequest, Experiment, ExperimentComparison, ExperimentTarget,
    ///     ItemResult, ItemStatus,
    /// };
    /// use krusta_core::id::{AgentId, DatasetId, DatasetItemId, ExperimentId, ScorerName, TenantId};
    /// use krusta_core::page::PageRequest;
    ///
    /// let experiment = |id: &str| -> krusta_core::Result<Experiment> {
    ///     let request = CreateExperimentRequest::new(
    ///         id,
    ///         DatasetId::try_from("ds_1")?,
    ///         ExperimentTarget::agent(AgentId::try_from("support")?),
    ///         vec![ScorerName::try_from("exact_match")?],
    ///     );
    ///     let id = ExperimentId::try_from(id)?;
    ///     Ok(Experiment::from_request(TenantId::local(), id, request, DatasetVersion::FIRST))
    /// };
    /// let (a, b) = (experiment("exp_a")?, experiment("exp_b")?);
    /// let item = DatasetItemId::try_from("dsi_1")?;
    /// let result = ItemResult::new(a.id.clone(), item, DatasetVersion::FIRST, ItemStatus::Completed);
    /// let comparison = ExperimentComparison::compute(
    ///     vec![a, b],
    ///     &[vec![result], Vec::new()],
    ///     &PageRequest::first(10),
    /// )?;
    /// assert_eq!(comparison.items.items.len(), 1);
    /// assert_eq!(comparison.items.items[0].results[1], None, "exp_b never ran the item");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn compute(
        experiments: Vec<Experiment>,
        results: &[Vec<ItemResult>],
        page: &PageRequest,
    ) -> Result<Self> {
        let Some((baseline, others)) = experiments.split_first() else {
            return Err(Error::internal("a comparison needs its experiments"));
        };
        let other_ids: Vec<ExperimentId> = others.iter().map(|e| e.id.clone()).collect();
        check_compared(&baseline.id, &other_ids)
            .map_err(|err| Error::internal("a comparison of a wrong size").with_source(err))?;
        if results.len() != experiments.len() {
            return Err(Error::internal(
                "a comparison needs one result list per experiment",
            ));
        }
        if let Some(other) = others.iter().find(|e| e.dataset_id != baseline.dataset_id) {
            return Err(Error::invalid_input(format!(
                "experiment `{}` ran on dataset `{}`, the baseline on `{}`",
                other.id, other.dataset_id, baseline.dataset_id
            )));
        }
        let cursor = page.cursor.as_deref().map(item_cursor).transpose()?;

        let by_item = index_by_item(results);
        let scorers = baseline
            .scorers
            .iter()
            .map(|scorer| compare_scorer(scorer, &experiments, results, &by_item))
            .collect();
        let items = item_page(&by_item, cursor.as_ref(), page);
        Ok(Self {
            baseline: baseline.id.clone(),
            experiments,
            scorers,
            items,
        })
    }
}

/// For each item any experiment ran, its result in each experiment (by position).
type ByItem<'a> = BTreeMap<&'a DatasetItemId, Vec<Option<&'a ItemResult>>>;

fn index_by_item(results: &[Vec<ItemResult>]) -> ByItem<'_> {
    let mut by_item = ByItem::new();
    for (position, list) in results.iter().enumerate() {
        for result in list {
            by_item
                .entry(&result.item_id)
                .or_insert_with(|| vec![None; results.len()])[position] = Some(result);
        }
    }
    by_item
}

/// The value `scorer` gave `result`, if it scored it.
fn value_of(result: &ItemResult, scorer: &ScorerName) -> Option<f64> {
    result
        .scores
        .iter()
        .filter_map(ScoreResult::score)
        .find(|score| &score.scorer == scorer)
        .map(|score| score.value.get())
}

fn compare_scorer(
    scorer: &ScorerName,
    experiments: &[Experiment],
    results: &[Vec<ItemResult>],
    by_item: &ByItem<'_>,
) -> ScorerComparison {
    let direction = results
        .iter()
        .flatten()
        .flat_map(|result| result.scores.iter().filter_map(ScoreResult::score))
        .find(|score| &score.scorer == scorer)
        .map_or(ScoreDirection::Unknown, |score| score.direction);
    // From `by_item`, so a result replaced in its list counts once, like in the items.
    let aggregates: Vec<Option<ScoreAggregate>> = experiments
        .iter()
        .enumerate()
        .map(|(position, experiment)| {
            experiment.scorers.contains(scorer).then(|| {
                ScoreAggregate::of(
                    by_item
                        .values()
                        .filter_map(|row| row[position])
                        .flat_map(|result| &result.scores)
                        .filter(|score| score.scorer() == Some(scorer)),
                )
            })
        })
        .collect();
    let baseline_mean = aggregates
        .first()
        .and_then(|aggregate| aggregate.as_ref()?.mean);
    let mean_delta = aggregates
        .iter()
        .map(|aggregate| Some(aggregate.as_ref()?.mean? - baseline_mean?))
        .collect();

    let count = experiments.len();
    let (mut improved, mut regressed, mut unchanged) =
        (vec![0; count], vec![0; count], vec![0; count]);
    for row in by_item.values() {
        let Some(base) = row
            .first()
            .copied()
            .flatten()
            .and_then(|r| value_of(r, scorer))
        else {
            continue;
        };
        for (position, result) in row.iter().enumerate() {
            let Some(value) = result.and_then(|r| value_of(r, scorer)) else {
                continue;
            };
            let delta = value - base;
            if delta.abs() <= UNCHANGED_WITHIN {
                unchanged[position] += 1;
                continue;
            }
            let better = match direction {
                ScoreDirection::HigherIsBetter => delta > 0.0,
                ScoreDirection::LowerIsBetter => delta < 0.0,
                // RFC 0017: an unknown direction counts no item as better or worse.
                ScoreDirection::Unknown => continue,
            };
            if better {
                improved[position] += 1;
            } else {
                regressed[position] += 1;
            }
        }
    }
    ScorerComparison {
        scorer: scorer.clone(),
        direction,
        aggregates,
        mean_delta,
        improved,
        regressed,
        unchanged,
    }
}

fn item_page(
    by_item: &ByItem<'_>,
    cursor: Option<&DatasetItemId>,
    page: &PageRequest,
) -> Page<ItemComparison> {
    let limit = page
        .effective_limit()
        .min(usize::try_from(MAX_COMPARISON_ITEMS).unwrap_or(usize::MAX));
    let mut rows: Vec<ItemComparison> = by_item
        .iter()
        .filter(|(item, _)| cursor.is_none_or(|cursor| **item > cursor))
        .take(limit.saturating_add(1))
        .map(|(item, row)| ItemComparison {
            item_id: (*item).clone(),
            results: row
                .iter()
                .map(|result| result.map(ItemResult::without_output))
                .collect(),
        })
        .collect();
    let next_cursor = (rows.len() > limit).then(|| {
        rows.truncate(limit);
        rows.last().map(|last| last.item_id.to_string())
    });
    Page {
        items: rows,
        next_cursor: next_cursor.flatten(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::ErrorCode;
    use crate::dataset::DatasetVersion;
    use crate::experiment::{CreateExperimentRequest, ExperimentTarget, ItemStatus};
    use crate::id::{AgentId, DatasetId, TenantId};
    use crate::score::{Score, ScoreValue, ScorerKind};

    const EXACT: &str = "exact_match";
    const LATENCY: &str = "latency";

    fn name(scorer: &str) -> ScorerName {
        ScorerName::try_from(scorer).expect("scorer name")
    }

    fn experiment(id: &str, dataset: &str, scorers: &[&str]) -> Experiment {
        let request = CreateExperimentRequest::new(
            id,
            DatasetId::try_from(dataset).expect("dataset id"),
            ExperimentTarget::agent(AgentId::try_from("support").expect("agent id")),
            scorers.iter().copied().map(name).collect(),
        );
        let id = ExperimentId::try_from(id).expect("experiment id");
        Experiment::from_request(TenantId::local(), id, request, DatasetVersion::FIRST)
    }

    fn score(scorer: &str, value: f64) -> ScoreResult {
        let direction = if scorer == LATENCY {
            ScoreDirection::LowerIsBetter
        } else {
            ScoreDirection::HigherIsBetter
        };
        let value = ScoreValue::try_from(value).expect("score value");
        ScoreResult::Scored(Score::new(name(scorer), value, direction, ScorerKind::Code))
    }

    fn result(experiment: &str, item: &str, scores: Vec<ScoreResult>) -> ItemResult {
        let mut result = ItemResult::new(
            ExperimentId::try_from(experiment).expect("experiment id"),
            DatasetItemId::try_from(item).expect("item id"),
            DatasetVersion::FIRST,
            ItemStatus::Completed,
        );
        result.scores = scores;
        result.output = Some(json!("an answer"));
        result
    }

    fn comparison() -> Result<ExperimentComparison> {
        let experiments = vec![
            experiment("exp_a", "ds_1", &[EXACT, LATENCY]),
            experiment("exp_b", "ds_1", &[EXACT]),
            experiment("exp_c", "ds_1", &[EXACT, LATENCY]),
        ];
        let results = vec![
            vec![
                result(
                    "exp_a",
                    "dsi_1",
                    vec![score(EXACT, 1.0), score(LATENCY, 0.5)],
                ),
                result(
                    "exp_a",
                    "dsi_2",
                    vec![score(EXACT, 0.0), score(LATENCY, 0.5)],
                ),
                result(
                    "exp_a",
                    "dsi_3",
                    vec![ScoreResult::not_scorable(name(EXACT), "empty")],
                ),
            ],
            vec![
                result("exp_b", "dsi_1", vec![score(EXACT, 1.0)]),
                result("exp_b", "dsi_2", vec![score(EXACT, 1.0)]),
                result("exp_b", "dsi_3", vec![score(EXACT, 1.0)]),
            ],
            vec![
                result(
                    "exp_c",
                    "dsi_1",
                    vec![score(EXACT, 0.0), score(LATENCY, 0.25)],
                ),
                result(
                    "exp_c",
                    "dsi_4",
                    vec![score(EXACT, 1.0), score(LATENCY, 0.75)],
                ),
            ],
        ];
        ExperimentComparison::compute(experiments, &results, &PageRequest::first(10))
    }

    #[test]
    fn scorers_compare_with_the_baseline() -> Result<()> {
        let comparison = comparison()?;
        assert_eq!(comparison.baseline.as_ref(), "exp_a");
        let [exact, latency] = comparison.scorers.as_slice() else {
            panic!("one entry per baseline scorer: {:?}", comparison.scorers);
        };

        assert_eq!(exact.direction, ScoreDirection::HigherIsBetter);
        let means: Vec<Option<f64>> = exact
            .aggregates
            .iter()
            .map(|aggregate| aggregate.as_ref().and_then(|a| a.mean))
            .collect();
        assert_eq!(means, [Some(0.5), Some(1.0), Some(0.5)]);
        assert_eq!(exact.mean_delta, [Some(0.0), Some(0.5), Some(0.0)]);
        // dsi_3 has no baseline value and dsi_4 no baseline result: neither is compared.
        assert_eq!(exact.improved, [0, 1, 0]);
        assert_eq!(exact.regressed, [0, 0, 1]);
        assert_eq!(exact.unchanged, [2, 1, 0]);

        assert_eq!(latency.direction, ScoreDirection::LowerIsBetter);
        assert_eq!(latency.aggregates[1], None, "exp_b did not use the scorer");
        assert_eq!(latency.mean_delta, [Some(0.0), None, Some(0.0)]);
        assert_eq!(latency.improved, [0, 0, 1], "lower is better");
        assert_eq!(latency.regressed, [0, 0, 0]);
        assert_eq!(latency.unchanged, [2, 0, 0]);
        Ok(())
    }

    #[test]
    fn an_unknown_direction_counts_nothing_as_better_or_worse() -> Result<()> {
        let experiments = vec![
            experiment("exp_a", "ds_1", &["mystery"]),
            experiment("exp_b", "ds_1", &["mystery"]),
        ];
        let unknown = |value: f64| {
            let value = ScoreValue::try_from(value).expect("score value");
            let score = Score::new(
                name("mystery"),
                value,
                ScoreDirection::Unknown,
                ScorerKind::Code,
            );
            vec![ScoreResult::Scored(score)]
        };
        let results = vec![
            vec![
                result("exp_a", "dsi_1", unknown(0.2)),
                result("exp_a", "dsi_2", unknown(0.5)),
            ],
            vec![
                result("exp_b", "dsi_1", unknown(0.9)),
                result("exp_b", "dsi_2", unknown(0.5)),
            ],
        ];
        let comparison =
            ExperimentComparison::compute(experiments, &results, &PageRequest::first(10))?;
        let mystery = &comparison.scorers[0];
        assert_eq!(mystery.direction, ScoreDirection::Unknown);
        assert_eq!(
            (&mystery.improved, &mystery.regressed, &mystery.unchanged),
            (&vec![0, 0], &vec![0, 0], &vec![2, 1])
        );
        Ok(())
    }

    #[test]
    fn items_cover_every_experiment_without_outputs() -> Result<()> {
        let comparison = comparison()?;
        let rows: Vec<(String, Vec<bool>)> = comparison
            .items
            .items
            .iter()
            .map(|row| {
                let ran = row.results.iter().map(Option::is_some).collect();
                (row.item_id.to_string(), ran)
            })
            .collect();
        assert_eq!(
            rows,
            [
                ("dsi_1".to_owned(), vec![true, true, true]),
                ("dsi_2".to_owned(), vec![true, true, false]),
                ("dsi_3".to_owned(), vec![true, true, false]),
                ("dsi_4".to_owned(), vec![false, false, true]),
            ]
        );
        let outputs = comparison
            .items
            .items
            .iter()
            .flat_map(|row| row.results.iter().flatten());
        assert!(outputs.into_iter().all(|result| result.output.is_none()));
        assert_eq!(comparison.items.next_cursor, None);
        Ok(())
    }

    #[test]
    fn items_page_by_item_id() -> Result<()> {
        let experiments = vec![
            experiment("exp_a", "ds_1", &[EXACT]),
            experiment("exp_b", "ds_1", &[EXACT]),
        ];
        let items: Vec<ItemResult> = (0..150)
            .map(|n| result("exp_a", &format!("dsi_{n:03}"), Vec::new()))
            .collect();
        let compute = |page: &PageRequest| {
            ExperimentComparison::compute(experiments.clone(), &[items.clone(), Vec::new()], page)
        };

        let first = compute(&PageRequest::first(1000))?;
        assert_eq!(first.items.items.len(), 100, "at most 100 per page");
        assert_eq!(first.items.next_cursor.as_deref(), Some("dsi_099"));
        let next = PageRequest {
            cursor: first.items.next_cursor,
            ..PageRequest::first(1000)
        };
        let second = compute(&next)?;
        assert_eq!(second.items.items.len(), 50);
        assert_eq!(second.items.items[0].item_id.as_ref(), "dsi_100");
        assert_eq!(second.items.next_cursor, None);

        let malformed = PageRequest {
            cursor: Some("not an id!".to_owned()),
            ..PageRequest::first(10)
        };
        let err = compute(&malformed).expect_err("a malformed cursor");
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        Ok(())
    }

    #[test]
    fn a_replaced_result_counts_once() -> Result<()> {
        let experiments = vec![
            experiment("exp_a", "ds_1", &[EXACT]),
            experiment("exp_b", "ds_1", &[EXACT]),
        ];
        let results = vec![
            vec![
                result("exp_a", "dsi_1", vec![score(EXACT, 0.0)]),
                result("exp_a", "dsi_1", vec![score(EXACT, 1.0)]),
            ],
            vec![result("exp_b", "dsi_1", vec![score(EXACT, 1.0)])],
        ];
        let comparison =
            ExperimentComparison::compute(experiments, &results, &PageRequest::first(10))?;
        let exact = &comparison.scorers[0];
        let baseline = exact.aggregates[0].as_ref().expect("baseline aggregate");
        assert_eq!((baseline.count, baseline.mean), (1, Some(1.0)));
        assert_eq!(exact.unchanged, [1, 1]);
        Ok(())
    }

    #[test]
    fn mismatched_inputs_are_refused() {
        let other_dataset = ExperimentComparison::compute(
            vec![
                experiment("exp_a", "ds_1", &[EXACT]),
                experiment("exp_b", "ds_2", &[EXACT]),
            ],
            &[Vec::new(), Vec::new()],
            &PageRequest::first(10),
        );
        assert_eq!(
            other_dataset.map_err(|e| e.code()).err(),
            Some(ErrorCode::InvalidInput)
        );

        let missing_list = ExperimentComparison::compute(
            vec![
                experiment("exp_a", "ds_1", &[EXACT]),
                experiment("exp_b", "ds_1", &[EXACT]),
            ],
            &[Vec::new()],
            &PageRequest::first(10),
        );
        assert_eq!(
            missing_list.map_err(|e| e.code()).err(),
            Some(ErrorCode::Internal)
        );

        let alone = ExperimentComparison::compute(
            vec![experiment("exp_a", "ds_1", &[EXACT])],
            &[Vec::new()],
            &PageRequest::first(10),
        );
        assert_eq!(alone.map_err(|e| e.code()).err(), Some(ErrorCode::Internal));
    }
}

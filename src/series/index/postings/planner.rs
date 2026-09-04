//! Boolean set algebra: assembling a list of filters or selectors into a single bitmap.
//!
//! Follows Prometheus's `PostingsForMatchers` strategy. Matchers are split into intersecting and
//! subtracting sets, ordered so the intersecting ones run first (keeping the base of subtraction
//! small and stable), and cheap matchers run before expensive ones. Degenerate matchers
//! (`.*`, and the presence checks `l!=""` / `l=""` however they are spelled) are answered
//! without running a predicate over label values. Filters sharing a label are first folded into
//! one read of its values; see [`super::label_groups`].

use super::label_groups::{MemberTests, Planned, Step, member_tests, plan, value_source};
use super::terms::{Terms, ValueSource, union_cow};
use super::{EMPTY_BITMAP, Postings, PostingsBitmap};
use crate::error_consts::UNBOUNDED_SELECTOR;
use crate::labels::filters::{FilterList, LabelFilter, PredicateMatch, SeriesSelector};
use crate::series::query_budget::QueryBudget;
use smallvec::SmallVec;
use std::borrow::Cow;
use valkey_module::{ValkeyError, ValkeyResult};

impl<'a> Terms<'a> {
    /// `postings_for_label_filters` assembles a single postings iterator against the index
    /// based on the given matchers.
    pub(super) fn postings_for_label_filters(
        self,
        filters: &[LabelFilter],
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        if filters.is_empty() {
            return Ok(Cow::Borrowed(self.all()));
        }
        if filters.len() == 1 {
            let filter = &filters[0];
            // shortcut the handling of simple equality matchers
            if !filter.is_negative_matcher() && !filter.matches_empty() {
                let it = self.postings_for_filter(filter)?;
                if it.is_empty() {
                    return Ok(Cow::Borrowed(&*EMPTY_BITMAP));
                }
                return Ok(it);
            }
        }

        let mut its: SmallVec<[_; 4]> = SmallVec::new();
        let mut not_its: SmallVec<[Cow<PostingsBitmap>; 4]> = SmallVec::new();

        // A filter that accepts "" also selects the series without its label, so it can only
        // remove series (`not_its`, or nothing for `.*`). One that rejects "" needs the label
        // present and intersects (`its`), even when negative (`l!=""`, `l!~"a*"`). Intersecting
        // filters run first, cheapest first, so an empty one returns before any subtracting work.
        // Filters on one label that would each read its values share one read; see
        // `label_groups`.
        let mut steps = plan(filters);
        steps.sort_by_key(|step| (step.subtracting, step.cost));

        for Planned {
            step,
            subtracting: matches_empty,
            ..
        } in steps
        {
            // A step whose scan hit an enforced limit left an incomplete set behind: stop here
            // rather than run the remaining scans of a query that has already failed.
            self.budget.check_breach()?;
            let filter = match step {
                Step::Filter(filter) => filter,
                // Every series whose value passes every member.
                Step::Group(members) if !matches_empty => {
                    let source = value_source(&members);
                    let (label, values) = (&members[0].label, &source.values);
                    // One closure per kind, so the usual one runs the filters directly.
                    let it = match member_tests(&members, source.implied) {
                        MemberTests::Filters(tests) => {
                            self.postings_for_values_where(label, values, |value| {
                                tests.iter().all(|t| t.matches(value))
                            })
                        }
                        MemberTests::Mixed(tests) => {
                            self.postings_for_values_where(label, values, |value| {
                                tests.iter().all(|t| t.passes(value))
                            })
                        }
                    };
                    if it.is_empty() {
                        return Ok(Cow::Borrowed(&*EMPTY_BITMAP));
                    }
                    its.push(it);
                    continue;
                }
                // Every series carrying the label with a value some member rejects.
                Step::Group(members) => {
                    let label = &members[0].label;
                    not_its.push(match member_tests(&members, None) {
                        MemberTests::Filters(tests) => {
                            self.postings_for_values_where(label, &ValueSource::All, |value| {
                                tests.iter().any(|t| !t.matches(value))
                            })
                        }
                        MemberTests::Mixed(tests) => {
                            self.postings_for_values_where(label, &ValueSource::All, |value| {
                                tests.iter().any(|t| !t.passes(value))
                            })
                        }
                    });
                    continue;
                }
            };
            // `.*` and its spellings were turned into MatchAll / MatchNone when the pattern was
            // parsed; `l!=""`, `l=~".+"` and theirs into HasLabel, and `l=""`, `l!~".+"` and
            // theirs into LacksLabel.
            match &filter.matcher {
                PredicateMatch::MatchAll => {
                    continue;
                }
                PredicateMatch::MatchNone => {
                    return Ok(Cow::Borrowed(&*EMPTY_BITMAP));
                }
                // Every series carrying the label.
                PredicateMatch::HasLabel => {
                    let it = self.postings_for_all_label_values(&filter.label);
                    if it.is_empty() {
                        return Ok(Cow::Borrowed(&*EMPTY_BITMAP));
                    }
                    its.push(it);
                }
                // Every series without the label: subtract the ones carrying it.
                PredicateMatch::LacksLabel => {
                    not_its.push(self.postings_for_all_label_values(&filter.label));
                }
                // See which label must be non-empty.
                // Optimization for a case like {l=~".", l!="1"}.
                _ if !matches_empty => {
                    let it = if filter.is_negative_matcher() {
                        // l!~"a*": the inner matcher matches empty, so the label must be present
                        // with a value the inner matcher rejects.
                        let inverse = filter.clone().inverse();
                        self.inverse_postings_for_filter(&inverse)
                    } else {
                        // l="a", l=~"a|b", etc.
                        self.postings_for_filter(filter)?
                    };
                    if it.is_empty() {
                        return Ok(Cow::Borrowed(&*EMPTY_BITMAP));
                    }
                    its.push(it);
                }
                _ => {
                    // l=""
                    // If the matchers for a label name selects an empty value, it selects all
                    // the series which also don't have the label name. See:
                    // https://github.com/prometheus/prometheus/issues/3575 and
                    // https://github.com/prometheus/prometheus/pull/3578#issuecomment-351653555
                    let it = self.inverse_postings_for_filter(filter);

                    not_its.push(it)
                }
            }
        }

        let base = match its.len() {
            // No intersecting filter: subtract from every series. Only safe because this group is
            // not necessarily the whole query: a negative-only group is legal as an `Or` branch
            // or as a sibling of a bounded selector, and its result is intersected or unioned
            // afterwards. The whole-query boundedness rule that finding F1 is about is enforced
            // one level up, in `postings_for_selectors`.
            0 => Cow::Borrowed(self.all()),
            // a single intersecting set stays borrowed if nothing is subtracted from it
            1 => its
                .pop()
                .expect("index planner: intersecting set must have at least one element"),
            _ => {
                // sort by cardinality first to reduce the amount of work
                its.sort_by_cached_key(|a| a.cardinality());
                Cow::Owned(intersection(its))
            }
        };

        let mut not_its = not_its.into_iter().filter(|not| !not.is_empty());
        let Some(first_not) = not_its.next() else {
            return Ok(base);
        };
        if base.is_empty() {
            return Ok(base);
        }
        // `andnot` on a borrowed base allocates only the difference, not a full clone.
        let mut result = match base {
            Cow::Borrowed(base) => base.andnot(&first_not),
            Cow::Owned(mut base) => {
                base.andnot_inplace(&first_not);
                base
            }
        };
        for not in not_its {
            result.andnot_inplace(&not)
        }

        Ok(Cow::Owned(result))
    }

    pub(super) fn postings_for_selector(
        self,
        selector: &SeriesSelector,
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        match &selector {
            SeriesSelector::And(filters) => self.postings_for_label_filters(filters),
            SeriesSelector::Or(filters) => self.process_or_matchers(filters),
        }
    }

    /// The postings matching every selector in `selectors` (AND-ed together).
    ///
    /// This is the whole-query entry point, and therefore where the boundedness rule of finding
    /// F1 is enforced: a selector list with nothing positive in it anywhere would be answered by
    /// seeding from the entire keyspace, at a cost unrelated to the size of the result.
    ///
    /// `validate_selector_list` already rejects that at parse time for every command, so the
    /// check here is a backstop, not the primary gate. It stays because the rule is a property
    /// of the *index query*, not of argument syntax: a caller that assembles a `SeriesSelector`
    /// programmatically — fanout decoding a peer's request, a future command, a test — bypasses
    /// the parser entirely and would otherwise silently reopen F1.
    pub(super) fn postings_for_selectors(
        self,
        selectors: &[SeriesSelector],
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        if !selectors.is_empty() && !selectors.iter().any(SeriesSelector::is_bounded) {
            return Err(ValkeyError::Str(UNBOUNDED_SELECTOR));
        }
        let result = match selectors {
            [] => Cow::Borrowed(&*EMPTY_BITMAP),
            [selector] => {
                let result = self.postings_for_selector(selector)?;
                self.mask_cow(result)
            }
            _ => {
                let first = self.postings_for_selector(&selectors[0])?;

                let mut result = first.into_owned();
                for selector in &selectors[1..] {
                    let bitmap = self.postings_for_selector(selector)?;
                    result.and_inplace(&bitmap);
                }

                self.mask(&mut result);

                Cow::Owned(result)
            }
        };

        // Before anything else reads `result`: a scan that hit an enforced limit stopped part-way,
        // so the bitmap built from it is incomplete.
        self.budget.check_breach()?;

        // The matched-series cap, charged here rather than at each `querier.rs` entry point
        // (as the plan sketched) so that it cannot be forgotten by a caller. `TS.CARD` without
        // a date range is why that matters: it counts postings through
        // `get_cardinality_by_selectors` and never touches the querier at all.
        //
        // Counting after masking is deliberate — a stale id is not a match, and charging the
        // caller for one would make the cap depend on how recently the index was swept.
        //
        // `cardinality()` on a roaring bitmap is O(#containers), so this runs before a single
        // key is opened: the cap bounds the *work still to come*, which is the whole point.
        self.budget.check_matched(result.cardinality())?;

        // Planning is not always a scan: a query made entirely of exact-equality matchers is a
        // handful of dictionary hits and never enters a charged loop, so without this the
        // deadline would only be observed by queries that were already being counted. One
        // `Instant::now()` per command is not worth amortizing.
        self.budget.check_deadline()?;

        Ok(result)
    }

    fn process_or_matchers(self, filters: &[FilterList]) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        match filters {
            // A union of no groups is empty. The parser never builds one; a fan-out payload can,
            // and it must not widen to every series.
            [] => Ok(Cow::Borrowed(&*EMPTY_BITMAP)),
            [filters] => self.postings_for_label_filters(filters),
            _ => filters
                .iter()
                .try_fold(Cow::Borrowed(&*EMPTY_BITMAP), |acc, matchers| {
                    Ok(union_cow(acc, self.postings_for_label_filters(matchers)?))
                }),
        }
    }
}

impl Postings {
    /// The postings matching every filter in `filters` (an AND-list), stale ids removed.
    /// An empty list matches every series.
    pub fn postings_for_label_filters<'a>(
        &'a self,
        filters: &[LabelFilter],
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        let terms = self.terms();
        let result = terms.postings_for_label_filters(filters)?;
        Ok(terms.mask_cow(result))
    }

    pub fn postings_for_selector<'a>(
        &'a self,
        selector: &SeriesSelector,
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        self.terms().postings_for_selector(selector)
    }

    pub fn postings_for_selectors<'a>(
        &'a self,
        selectors: &[SeriesSelector],
        budget: &'a QueryBudget,
    ) -> ValkeyResult<Cow<'a, PostingsBitmap>> {
        // `terms_with_budget`, not `terms()`: this is the one construction that puts the
        // command's budget on the read view, so every scan loop the planner reaches below
        // charges against it. Going through the unbudgeted `terms()` here would silently
        // disable the scan budget for the entire query path.
        self.terms_with_budget(budget)
            .postings_for_selectors(selectors)
    }
}

fn intersection<'a, I>(its: I) -> PostingsBitmap
where
    I: IntoIterator<Item = Cow<'a, PostingsBitmap>>,
{
    let mut its = its.into_iter();
    let Some(first) = its.next() else {
        return PostingsBitmap::new();
    };
    let Some(second) = its.next() else {
        return first.into_owned();
    };
    // A borrowed `first` gets a fresh bitmap sized to the intersection rather than a full clone;
    // an owned one is narrowed in place.
    let mut result = match first {
        Cow::Borrowed(first) => first.and(&second),
        Cow::Owned(mut first) => {
            first.and_inplace(&second);
            first
        }
    };
    for it in its {
        if result.is_empty() {
            break;
        }
        result.and_inplace(&it);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::labels::filters::{MatchOp, PredicateValue};
    use crate::series::query_budget::{LimitKind, QueryLimits};
    use std::time::Duration;

    fn filter(label: &str, matcher: PredicateMatch) -> LabelFilter {
        LabelFilter {
            label: label.to_string(),
            matcher,
        }
    }

    #[test]
    fn subtracting_an_absent_value_keeps_the_base_borrowed() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "job", "api");
        postings.add_posting_for_label_value(2, "env", "prod");

        let filters = [
            filter("job", PredicateMatch::Equal(PredicateValue::from("api"))),
            filter("env", PredicateMatch::NotEqual(PredicateValue::from("dev"))),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(matches!(result, Cow::Borrowed(_)));
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1, 2]);

        let filters = [
            filter("job", PredicateMatch::Equal(PredicateValue::from("api"))),
            filter(
                "env",
                PredicateMatch::NotEqual(PredicateValue::from("prod")),
            ),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn or_selector_with_one_non_empty_branch_stays_borrowed() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "job", "web");

        let branch = |value: &str| {
            FilterList::from(vec![filter(
                "job",
                PredicateMatch::Equal(PredicateValue::from(value)),
            )])
        };
        let selector = SeriesSelector::Or(vec![branch("api"), branch("missing")]);
        let result = postings.postings_for_selector(&selector).unwrap();
        assert!(matches!(result, Cow::Borrowed(_)));
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1]);

        let selector = SeriesSelector::Or(vec![branch("api"), branch("web")]);
        let result = postings.postings_for_selector(&selector).unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1, 2]);
    }

    #[test]
    fn test_equal_list_includes_empty_alternative() {
        // Ensure that an equality list containing an explicit empty alternative
        // includes series that do not have the label (postings_without_label).
        let mut postings = Postings::default();

        // Series 1 has label "i" with value "x"
        postings.add_posting_for_label_value(1, "i", "x");

        // Series 2 exists in all_postings but does not have label "i"
        postings.all_postings.add(2);

        // Create a LabelFilter for i in ("x", "")
        let lf = LabelFilter {
            label: "i".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::from(vec![
                "x".to_string(),
                "".to_string(),
            ])),
        };

        let res = postings.terms().postings_for_label_filters(&[lf]).unwrap();
        let res = res.into_owned();

        // Both series 1 (has value x) and 2 (no label) should be present.
        assert!(res.contains(1));
        assert!(res.contains(2));
    }

    #[test]
    fn test_postings_equal_list_matcher() {
        // Test case for decomposed regex node[12] -> Equal(List(["node1", "node2"]))
        let mut postings = Postings::default();

        // Add test series with various node labels
        postings.add_posting_for_label_value(1, "node", "node1");
        postings.add_posting_for_label_value(2, "node", "node2");
        postings.add_posting_for_label_value(3, "node", "node3");
        postings.add_posting_for_label_value(4, "node", "node1");

        // Create a label filter for node = ("node1", "node2")
        // This is what parse_regex_matcher("node[12]", true) should now produce
        let lf = LabelFilter {
            label: "node".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::from(vec![
                "node1".to_string(),
                "node2".to_string(),
            ])),
        };

        // Query using this filter
        let result = postings.terms().postings_for_label_filters(&[lf]).unwrap();
        let result = result.into_owned();

        // Should match series 1, 2, and 4 (all with node1 or node2)
        assert_eq!(result.cardinality(), 3);
        assert!(result.contains(1));
        assert!(result.contains(2));
        assert!(result.contains(4));
        assert!(!result.contains(3)); // node3 should not be matched
    }

    fn not_equal_empty_fixture() -> Postings {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "i", "x");
        postings.add_posting_for_label_value(1, "n", "1");
        postings.add_posting_for_label_value(2, "i", "y");
        postings.add_posting_for_label_value(3, "n", "1");
        postings
    }

    #[test]
    fn test_not_equal_empty_selects_series_with_label() {
        let postings = not_equal_empty_fixture();

        // `PredicateValue::Empty` is what the RTS `i!=` form and fanout decoding produce.
        for value in [PredicateValue::Empty, PredicateValue::String(String::new())] {
            let filter = LabelFilter {
                label: "i".to_string(),
                matcher: PredicateMatch::NotEqual(value.clone()),
            };
            let result = postings
                .terms()
                .postings_for_label_filters(&[filter])
                .unwrap();
            assert_eq!(result.iter().collect::<Vec<_>>(), vec![1, 2], "{value:?}");
        }
    }

    #[test]
    fn test_not_equal_empty_intersects_with_other_matchers() {
        let postings = not_equal_empty_fixture();
        let filters = [
            LabelFilter::equals("n".to_string(), "1"),
            LabelFilter {
                label: "i".to_string(),
                matcher: PredicateMatch::NotEqual(PredicateValue::Empty),
            },
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn test_not_equal_empty_on_absent_label_is_empty() {
        let postings = not_equal_empty_fixture();
        let filters = [
            LabelFilter::equals("n".to_string(), "1"),
            LabelFilter::not_equals("missing".to_string(), ""),
        ];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_negative_regex_matching_empty_requires_label() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "i", "x");
        postings.add_posting_for_label_value(2, "i", "xx");
        postings.add_posting_for_label_value(3, "i", "y");
        postings.add_posting_for_label_value(4, "n", "1");

        // `x*` matches "", so `i!~"x*"` excludes series without `i`.
        let filter = LabelFilter::create(MatchOp::RegexNotEqual, "i", "x*").unwrap();
        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), vec![3]);
    }

    #[test]
    fn test_match_none_filter_returns_empty_postings() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::MatchNone,
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_not_starts_with_filter_with_value_list_requires_all_absent() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotStartsWith(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(3));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(2));
    }

    #[test]
    fn test_not_contains_filter_returns_non_matching_and_missing_labels() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "web-server-2");
        postings.add_posting_for_label_value(4, "other", "value");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotContains(PredicateValue::String("server".to_string())),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();

        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(2));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(3));
    }

    #[test]
    fn test_not_contains_filter_with_value_list_requires_all_absent() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");
        postings.add_posting_for_label_value(3, "instance", "proxy-1");
        postings.all_postings.add(4);

        let filter = LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotContains(PredicateValue::from(vec![
                "server".to_string(),
                "client".to_string(),
            ])),
        };

        let result = postings
            .terms()
            .postings_for_label_filters(&[filter])
            .unwrap();
        let result = result.into_owned();
        assert_eq!(result.cardinality(), 2);
        assert!(result.contains(3));
        assert!(result.contains(4));
        assert!(!result.contains(1));
        assert!(!result.contains(2));
    }

    #[test]
    fn test_postings_regex_with_empty_alternative() {
        // `foo|` decomposes to the literal list ["foo", ""]: it matches `l=foo`
        // and the series without `l`; its negation matches any other value.
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "l", "foo");
        postings.add_posting_for_label_value(1, "n", "1");
        postings.add_posting_for_label_value(2, "l", "bar");
        postings.add_posting_for_label_value(2, "n", "1");
        postings.add_posting_for_label_value(3, "n", "1");
        let n = LabelFilter::create(MatchOp::Equal, "n", "1").unwrap();

        for (op, expected) in [
            (MatchOp::RegexEqual, vec![1, 3]),
            (MatchOp::RegexNotEqual, vec![2]),
        ] {
            let filter = LabelFilter::create(op, "l", "foo|").unwrap();
            for filters in [vec![filter.clone()], vec![n.clone(), filter.clone()]] {
                let got: Vec<u64> = postings
                    .terms()
                    .postings_for_label_filters(&filters)
                    .unwrap()
                    .iter()
                    .collect();
                assert_eq!(got, expected, "{op:?} with {} filter(s)", filters.len());
            }
        }
    }

    /// `l!=""` has several spellings (`PredicateValue::Empty` from the RTS `l!=` form,
    /// `String("")`, a list holding only `""`). All of them must select the series that carry
    /// the label, through the same planner arm.
    #[test]
    fn not_equal_absent_selects_series_with_the_label_in_every_spelling() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        for operand in [
            PredicateValue::Empty,
            PredicateValue::from(""),
            PredicateValue::from(vec![String::new()]),
            PredicateValue::from(vec![String::new(), String::new()]),
        ] {
            let filters = [
                filter("env", PredicateMatch::NotEqual(operand.clone())),
                filter("env", PredicateMatch::NotEqual(PredicateValue::from("dev"))),
            ];
            let result = postings.postings_for_label_filters(&filters).unwrap();
            assert_eq!(result.iter().collect::<Vec<_>>(), vec![1], "{operand:?}");
        }
    }

    /// A union of no groups is empty. It used to return every series, so a fan-out payload
    /// carrying `Or([])` made a shard answer with its whole keyspace.
    #[test]
    fn an_or_of_no_groups_matches_nothing() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "job", "web");
        let result = postings
            .postings_for_selector(&SeriesSelector::Or(vec![]))
            .unwrap();
        assert!(result.is_empty());
        // An AND of no filters, by contrast, matches every series.
        let all = postings
            .postings_for_selector(&SeriesSelector::And(FilterList::default()))
            .unwrap();
        assert_eq!(all.iter().collect::<Vec<_>>(), vec![1, 2]);
    }

    /// Every spelling of `.+` takes the label-values path, not only the text `.+`.
    #[test]
    fn any_non_empty_regex_selects_by_label_presence_in_any_spelling() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        let ids = |op, pattern: &str| {
            let filters = [
                LabelFilter::create(op, "env", pattern).unwrap(),
                LabelFilter::create(MatchOp::RegexEqual, "job", ".*").unwrap(),
            ];
            let result = postings.postings_for_label_filters(&filters).unwrap();
            result.iter().collect::<Vec<_>>()
        };
        for pattern in [".+", "^.+$", "(.+)", ".+.*"] {
            assert_eq!(ids(MatchOp::RegexEqual, pattern), vec![1, 2], "{pattern}");
            assert_eq!(ids(MatchOp::RegexNotEqual, pattern), vec![3], "{pattern}");
        }
    }

    /// `HasLabel` and `LacksLabel` partition the series by the label, alone and beside other
    /// matchers, in either order, and agree with the same filter written as `!=""` / `=""`
    /// built without normalizing.
    #[test]
    fn presence_checks_partition_series_by_label() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "env", "prod");
        postings.add_posting_for_label_value(1, "job", "api");
        postings.add_posting_for_label_value(2, "env", "dev");
        postings.add_posting_for_label_value(3, "job", "api");
        postings.add_posting_for_label_value(4, "job", "web");
        let ids = |filters: &[LabelFilter]| {
            let result = postings.postings_for_label_filters(filters).unwrap();
            result.iter().collect::<Vec<_>>()
        };
        let has = filter("env", PredicateMatch::HasLabel);
        let lacks = filter("env", PredicateMatch::LacksLabel);
        let has_raw = filter("env", PredicateMatch::NotEqual(PredicateValue::from("")));
        let lacks_raw = filter("env", PredicateMatch::Equal(PredicateValue::from("")));
        let job_api = filter("job", PredicateMatch::Equal(PredicateValue::from("api")));
        let missing = |matcher| filter("absent", matcher);
        let none: Vec<u64> = vec![];

        assert_eq!(ids(std::slice::from_ref(&has)), vec![1, 2]);
        assert_eq!(ids(std::slice::from_ref(&lacks)), vec![3, 4]);
        assert_eq!(ids(&[has.clone(), job_api.clone()]), vec![1]);
        assert_eq!(ids(&[job_api.clone(), has.clone()]), vec![1]);
        assert_eq!(ids(&[lacks.clone(), job_api.clone()]), vec![3]);
        assert_eq!(ids(&[has.clone(), lacks.clone()]), none);
        assert_eq!(ids(&[missing(PredicateMatch::HasLabel)]), none);
        assert_eq!(
            ids(&[missing(PredicateMatch::LacksLabel)]),
            vec![1, 2, 3, 4]
        );
        for (normalized, raw) in [(&has, &has_raw), (&lacks, &lacks_raw)] {
            assert_eq!(
                ids(std::slice::from_ref(normalized)),
                ids(std::slice::from_ref(raw))
            );
            assert_eq!(
                ids(&[normalized.clone(), job_api.clone()]),
                ids(&[raw.clone(), job_api.clone()])
            );
        }
    }

    /// The parser and the fan-out decoder reject an empty label name, so the planner needs no
    /// guard for one: built directly, it reads as a label no series has.
    #[test]
    fn an_empty_label_name_reads_as_a_label_no_series_has() {
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "job", "a");
        postings.add_posting_for_label_value(2, "job", "b");
        let job_a = filter("job", PredicateMatch::Equal(PredicateValue::from("a")));
        let cases = [
            // Accepts "": removes nothing.
            (PredicateMatch::Equal(PredicateValue::from("")), vec![1]),
            (PredicateMatch::NotEqual(PredicateValue::from("x")), vec![1]),
            (PredicateMatch::MatchAll, vec![1]),
            (PredicateMatch::LacksLabel, vec![1]),
            // Rejects "": matches nothing.
            (PredicateMatch::HasLabel, vec![]),
            (PredicateMatch::Equal(PredicateValue::from("x")), vec![]),
            (PredicateMatch::NotEqual(PredicateValue::from("")), vec![]),
        ];
        for (matcher, want) in cases {
            let filters = [job_a.clone(), filter("", matcher.clone())];
            let got = postings.postings_for_label_filters(&filters).unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want, "{matcher:?}");
        }
    }

    /// Filters sharing a label are planned into one read (`label_groups`); every combination of
    /// two or three from a pool, with and without a filter on another label, must select exactly
    /// the series a per-series evaluation selects.
    #[test]
    fn filters_on_one_label_select_what_evaluating_each_series_selects() {
        // (pod, job) per series id; "" means the series lacks the label.
        let fleet: &[(&str, &str)] = &[
            ("api-1", "a"),
            ("api-2", "a"),
            ("api-1-canary", "b"),
            ("web-2", "a"),
            ("web-2-canary", ""),
            ("db", "b"),
            ("", "a"),
            ("", ""),
            ("api-10", "b"),
            ("apix", "a"),
        ];
        let mut postings = Postings::default();
        for (i, &(pod, job)) in fleet.iter().enumerate() {
            let id = i as u64 + 1;
            postings.all_postings.add(id);
            if !pod.is_empty() {
                postings.add_posting_for_label_value(id, "pod", pod);
            }
            if !job.is_empty() {
                postings.add_posting_for_label_value(id, "job", job);
            }
        }

        let create = |op, value: &str| LabelFilter::create(op, "pod", value).unwrap();
        let list = |op, values: &[&str]| {
            let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
            LabelFilter::create_with_value(op, "pod", PredicateValue::from(values)).unwrap()
        };
        let pool = [
            create(MatchOp::Equal, "api-1"),
            create(MatchOp::NotEqual, "api-1"),
            create(MatchOp::Equal, ""),
            create(MatchOp::NotEqual, ""),
            create(MatchOp::RegexEqual, "api-.*"),
            create(MatchOp::RegexEqual, "api-1.*"),
            create(MatchOp::RegexEqual, ".*-canary"),
            create(MatchOp::RegexNotEqual, ".*-canary"),
            create(MatchOp::RegexNotEqual, "api-.*"),
            create(MatchOp::RegexEqual, "api-1|web-2"),
            create(MatchOp::RegexEqual, "api-1|"),
            create(MatchOp::RegexNotEqual, "db|"),
            create(MatchOp::RegexEqual, ".*2.*"),
            create(MatchOp::RegexEqual, ".*"),
            create(MatchOp::RegexNotEqual, ".*"),
            create(MatchOp::StartsWith, "api"),
            list(MatchOp::StartsWith, &["web", "api-1", "api"]),
            list(MatchOp::StartsWith, &["db", "api-1", "web-2-", "api-1"]),
            list(MatchOp::Equal, &["api-1", "db", "absent"]),
            create(MatchOp::NotStartsWith, "web"),
            create(MatchOp::Contains, "-1"),
            create(MatchOp::NotContains, "canary"),
        ];
        let other = LabelFilter::create(MatchOp::Equal, "job", "a").unwrap();

        let check = |filters: &[LabelFilter]| {
            let want: Vec<u64> = fleet
                .iter()
                .enumerate()
                .filter(|(_, (pod, job))| {
                    filters.iter().all(|f| {
                        let value = if f.label == "pod" { pod } else { job };
                        f.matches(value)
                    })
                })
                .map(|(i, _)| i as u64 + 1)
                .collect();
            let got = postings.postings_for_label_filters(filters).unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want, "{filters:?}");
        };

        let n = pool.len();
        for i in 0..n {
            for j in i + 1..n {
                check(&[pool[i].clone(), pool[j].clone()]);
                check(&[pool[i].clone(), other.clone(), pool[j].clone()]);
                for k in j + 1..n {
                    check(&[pool[i].clone(), pool[j].clone(), pool[k].clone()]);
                }
            }
        }
    }

    #[test]
    fn long_lists_in_a_group_select_what_each_series_passes() {
        // 10,000 names in an equality and in a prefix list, each grouped with an exclusion: the
        // source member is not retested per value and covered prefixes are dropped in one pass.
        let mut postings = Postings::default();
        for id in 0..200u64 {
            postings.all_postings.add(id);
            postings.add_posting_for_label_value(id, "host", &format!("h{:05}", id * 7));
        }
        let names: Vec<String> = (0..10_000).map(|i| format!("h{i:05}")).collect();
        let excluded = "h00070";

        let equal = LabelFilter::create_with_value(
            MatchOp::Equal,
            "host",
            PredicateValue::from(names.clone()),
        )
        .unwrap();
        let mut prefixes: Vec<String> = names.iter().rev().map(|n| n[..5].to_string()).collect();
        prefixes.push("h0".to_string());
        let starts_with = LabelFilter::create_with_value(
            MatchOp::StartsWith,
            "host",
            PredicateValue::from(prefixes),
        )
        .unwrap();
        let not_excluded = LabelFilter::create(MatchOp::NotEqual, "host", excluded).unwrap();
        // Long lists that do not supply the values: tested through a set or sorted prefixes.
        let odd: Vec<String> = names.iter().skip(1).step_by(2).cloned().collect();
        let not_odd =
            LabelFilter::create_with_value(MatchOp::NotEqual, "host", PredicateValue::from(odd))
                .unwrap();
        let high: Vec<String> = (5..10).map(|d| format!("h0{d}")).collect();
        let high: Vec<String> = high.iter().cycle().take(40).cloned().collect();
        let not_high = LabelFilter::create_with_value(
            MatchOp::NotStartsWith,
            "host",
            PredicateValue::from(high),
        )
        .unwrap();

        let want: Vec<u64> = (0..200u64)
            .filter(|id| id * 7 < 10_000 && id * 7 != 70)
            .collect();
        let want_even_low: Vec<u64> = want
            .iter()
            .copied()
            .filter(|id| (id * 7) % 2 == 0 && id * 7 < 5_000)
            .collect();
        for source in [equal, starts_with] {
            let got = postings
                .postings_for_label_filters(&[source.clone(), not_excluded.clone()])
                .unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want);
            let got = postings
                .postings_for_label_filters(&[
                    not_odd.clone(),
                    source,
                    not_high.clone(),
                    not_excluded.clone(),
                ])
                .unwrap();
            assert_eq!(got.iter().collect::<Vec<_>>(), want_even_low);
        }
    }

    #[test]
    fn test_postings_for_selectors_rejects_a_wholly_unbounded_list() {
        // The parser rejects this shape before the planner ever sees it; the backstop exists
        // for callers that build selectors programmatically. Exercise it the way such a
        // caller would — by handing the planner a list with nothing positive in it.
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");

        let negative = SeriesSelector::with_filters(vec![LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotEqual(PredicateValue::String("server-1".to_string())),
        }]);

        let unlimited = QueryBudget::unlimited();
        let err = postings
            .postings_for_selectors(std::slice::from_ref(&negative), &unlimited)
            .expect_err("a negative-only selector list would seed from the whole keyspace");
        assert_eq!(err.to_string(), UNBOUNDED_SELECTOR);

        // One bounded sibling anywhere in the list is enough: the unbounded selector is then
        // intersected against a bounded set, which is the shape the parser already allows.
        let bounded = SeriesSelector::with_filters(vec![LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::String("client-1".to_string())),
        }]);
        let result = postings
            .postings_for_selectors(&[negative, bounded], &unlimited)
            .expect("a bounded sibling makes the list bounded");
        assert_eq!(result.cardinality(), 1);
        assert!(result.contains(2));
    }

    #[test]
    fn test_negative_only_group_still_plans_as_an_or_branch() {
        // `Or` branches are unioned, so a negative-only *branch* is legal as long as every
        // branch is bounded... which it is not here — but the branch still has to plan rather
        // than error, because the guard is a property of the whole list, not of a group. This
        // pins that the per-group `all()` seed survives the F1 backstop.
        let mut postings = Postings::default();
        postings.add_posting_for_label_value(1, "instance", "server-1");
        postings.add_posting_for_label_value(2, "instance", "client-1");

        let filters = vec![LabelFilter {
            label: "instance".to_string(),
            matcher: PredicateMatch::NotEqual(PredicateValue::String("server-1".to_string())),
        }];
        let result = postings
            .terms()
            .postings_for_label_filters(&filters)
            .expect("a group with nothing to intersect seeds from all postings");
        assert_eq!(result.cardinality(), 1);
        assert!(result.contains(2));
    }

    /// A postings index with `n` series, all carrying `job="api"` plus a unique `id`.
    fn postings_with_series(n: u64) -> Postings {
        let mut postings = Postings::default();
        for i in 1..=n {
            postings.add_posting_for_label_value(i, "job", "api");
            postings.add_posting_for_label_value(i, "id", &format!("s{i}"));
        }
        postings
    }

    fn job_selector() -> SeriesSelector {
        SeriesSelector::with_filters(vec![LabelFilter {
            label: "job".to_string(),
            matcher: PredicateMatch::Equal(PredicateValue::String("api".to_string())),
        }])
    }

    fn limits_with_matched(max_matched_series: u64) -> QueryLimits {
        QueryLimits {
            max_matched_series,
            ..QueryLimits::unlimited()
        }
    }

    #[test]
    fn test_matched_series_cap_rejects_when_enforcing() {
        let postings = postings_with_series(10);
        let selectors = [job_selector()];

        let budget = QueryBudget::with_limits(limits_with_matched(10), true);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("exactly at the limit is accepted");
        assert_eq!(result.cardinality(), 10);

        let budget = QueryBudget::with_limits(limits_with_matched(9), true);
        let err = postings
            .postings_for_selectors(&selectors, &budget)
            .expect_err("one over the limit");
        let msg = err.to_string();
        assert!(msg.contains("ts-max-matched-series"), "{msg}");
        assert!(msg.contains("limit 9"), "{msg}");
        assert!(msg.contains("matched 10"), "{msg}");
    }

    #[test]
    fn test_matched_series_cap_is_advisory_in_warn_mode() {
        // The rollout lever: the breach is recorded so `INFO` and the slow-filter log can see
        // it, but the query still answers. Nothing about the result may differ from an
        // unlimited run — a warn-mode cap that truncated would be a silent wrong answer.
        let postings = postings_with_series(10);
        let selectors = [job_selector()];

        let budget = QueryBudget::with_limits(limits_with_matched(3), false);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("warn mode does not fail the command");
        assert_eq!(result.cardinality(), 10, "warn mode must not truncate");
        assert_eq!(budget.breach(), Some(LimitKind::MatchedSeries));
        assert_eq!(budget.stats().matched_series, 10);
    }

    #[test]
    fn test_matched_series_cap_is_charged_after_stale_masking() {
        // A stale id is a series whose key is already gone; it is not a match, and charging
        // the caller for one would make the cap depend on how recently the index was swept.
        let mut postings = postings_with_series(10);
        for id in 1..=5 {
            postings.mark_id_as_stale(id);
        }
        let selectors = [job_selector()];

        let budget = QueryBudget::with_limits(limits_with_matched(5), true);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("the five stale ids do not count against the cap");
        assert_eq!(result.cardinality(), 5);
        assert_eq!(budget.stats().matched_series, 5);
    }

    #[test]
    fn test_matched_series_cap_disabled_by_zero() {
        let postings = postings_with_series(10);
        let selectors = [job_selector()];
        let budget = QueryBudget::with_limits(limits_with_matched(0), true);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("0 means unlimited");
        assert_eq!(result.cardinality(), 10);
        assert_eq!(budget.breach(), None);
    }

    // -------------------------------------------------------------------------------------
    // Scan budget (plan §2.4, audit finding F3).
    // -------------------------------------------------------------------------------------

    /// An index whose label `v` has `n` distinct values, one series each, plus a constant
    /// `job="api"` on every series. Scanning `v` therefore costs `n` candidate values while
    /// looking up `job` costs one dictionary hit — the asymmetry the scan budget is about.
    fn postings_with_distinct_values(n: u64) -> Postings {
        let mut postings = Postings::default();
        for i in 0..n {
            postings.add_posting_for_label_value(i + 1, "v", &format!("value-{i:06}"));
            postings.add_posting_for_label_value(i + 1, "job", "api");
        }
        postings
    }

    fn scan_limits(scan_budget: u64) -> QueryLimits {
        QueryLimits {
            scan_budget,
            ..QueryLimits::unlimited()
        }
    }

    fn regex_selector(label: &str, pattern: &str) -> SeriesSelector {
        SeriesSelector::with_filters(vec![
            LabelFilter::create(MatchOp::Equal, "job", "api").unwrap(),
            LabelFilter::create(MatchOp::RegexEqual, label, pattern).unwrap(),
        ])
    }

    #[test]
    fn test_scan_budget_trips_on_a_regex_with_no_literal_prefix() {
        // The canonical F3 shape: `.*zzz` matches nothing, so the result-set cap never fires,
        // but every one of the 8192 distinct values is visited and regex-matched.
        let postings = postings_with_distinct_values(8192);
        let selectors = [regex_selector("v", ".*zzz")];

        let budget = QueryBudget::with_limits(scan_limits(4096), true);
        let err = postings
            .postings_for_selectors(&selectors, &budget)
            .expect_err("a full-label scan must be charged");
        let msg = err.to_string();
        assert!(msg.contains("ts-query-scan-budget"), "{msg}");

        // ...and the result really is empty, so no cap on matched series could have caught it.
        let unlimited = QueryBudget::unlimited();
        let matched = postings
            .postings_for_selectors(&selectors, &unlimited)
            .expect("unbudgeted, the same query answers");
        assert_eq!(matched.cardinality(), 0);
    }

    #[test]
    fn test_exact_equality_is_not_charged_as_a_scan() {
        // An `=` matcher is a single dictionary lookup, not a scan. It must stay free even
        // under a budget far below the label's cardinality, or the limit would penalise the
        // cheapest query shape there is.
        let postings = postings_with_distinct_values(8192);
        let selectors = [SeriesSelector::with_filters(vec![
            LabelFilter::create(MatchOp::Equal, "v", "value-000042").unwrap(),
        ])];

        let budget = QueryBudget::with_limits(scan_limits(1), true);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("an exact lookup never enters a scan loop");
        assert_eq!(result.cardinality(), 1);
        assert_eq!(budget.stats().scanned_values, 0);
    }

    #[test]
    fn test_scan_budget_is_shared_across_matchers() {
        // Per audit §5.3: the budget is per command, not per matcher. Two scans that each fit
        // under the limit must still trip it together, or a caller buys allowance by splitting
        // one broad matcher into several.
        let mut postings = postings_with_distinct_values(8192);
        for i in 0..8192 {
            postings.add_posting_for_label_value(i + 1, "w", &format!("value-{i:06}"));
        }

        let one = [regex_selector("v", ".*zzz")];
        let budget = QueryBudget::with_limits(scan_limits(8192), true);
        postings
            .postings_for_selectors(&one, &budget)
            .expect("a single scan of 8192 values fits exactly");

        // Both patterns match every value, so both scans actually run. Two matchers that
        // match *nothing* would not prove the point: the planner short-circuits as soon as an
        // intersecting matcher comes back empty, so the second scan would never happen. They
        // are on two labels because matchers on one label share a single scan of its values.
        let two = [SeriesSelector::with_filters(vec![
            LabelFilter::create(MatchOp::Equal, "job", "api").unwrap(),
            LabelFilter::create(MatchOp::RegexEqual, "v", ".*value.*").unwrap(),
            LabelFilter::create(MatchOp::RegexEqual, "w", ".*-.*").unwrap(),
        ])];
        let budget = QueryBudget::with_limits(scan_limits(8192), true);
        let err = postings
            .postings_for_selectors(&two, &budget)
            .expect_err("two scans do not each get 8192");
        assert!(err.to_string().contains("ts-query-scan-budget"));
    }

    #[test]
    fn test_prefix_scans_are_charged_too() {
        // A literal prefix narrows the scan but does not bound it. `value-` selects every
        // value in the index, so charging only the prefix-less loop would leave the budget
        // trivially avoidable by prepending a common prefix to the pattern.
        let postings = postings_with_distinct_values(8192);
        let selectors = [SeriesSelector::with_filters(vec![
            LabelFilter::create(MatchOp::Equal, "job", "api").unwrap(),
            LabelFilter::create(MatchOp::StartsWith, "v", "value-").unwrap(),
        ])];

        let budget = QueryBudget::with_limits(scan_limits(4096), true);
        let err = postings
            .postings_for_selectors(&selectors, &budget)
            .expect_err("a prefix scan over every value must be charged");
        assert!(err.to_string().contains("ts-query-scan-budget"));
    }

    #[test]
    fn test_scan_budget_is_advisory_in_warn_mode() {
        let postings = postings_with_distinct_values(8192);
        let selectors = [regex_selector("v", ".*value-000042.*")];

        let budget = QueryBudget::with_limits(scan_limits(16), false);
        let result = postings
            .postings_for_selectors(&selectors, &budget)
            .expect("warn mode completes the scan");
        assert_eq!(result.cardinality(), 1, "warn mode must not truncate");
        assert_eq!(budget.breach(), Some(LimitKind::ScanBudget));
        assert!(budget.stats().scanned_values >= 8192);
    }

    #[test]
    fn test_scan_budget_disabled_by_zero() {
        let postings = postings_with_distinct_values(8192);
        let selectors = [regex_selector("v", ".*zzz")];
        let budget = QueryBudget::with_limits(scan_limits(0), true);
        postings
            .postings_for_selectors(&selectors, &budget)
            .expect("0 means unlimited");
        assert_eq!(budget.breach(), None);
    }

    #[test]
    fn test_partial_batches_are_charged() {
        // Charges are batched by CHECKPOINT_INTERVAL, so a scan shorter than one interval
        // flushes only at the end. If that flush were missing, every scan under 4096 values
        // would be free — which is most of them.
        let postings = postings_with_distinct_values(100);
        let selectors = [regex_selector("v", ".*zzz")];

        let budget = QueryBudget::unlimited();
        postings
            .postings_for_selectors(&selectors, &budget)
            .expect("unlimited");
        assert_eq!(budget.stats().scanned_values, 100);
    }

    #[test]
    fn test_deadline_trips_on_an_already_expired_budget() {
        // A zero timeout is expired the instant the budget is built, which is the cheapest way
        // to assert that the deadline is observed at all without making the test wait.
        let postings = postings_with_distinct_values(64);
        let selectors = [regex_selector("v", ".*zzz")];

        let budget = QueryBudget::with_limits(
            QueryLimits {
                timeout: Some(Duration::from_millis(0)),
                ..QueryLimits::unlimited()
            },
            true,
        );
        let err = postings
            .postings_for_selectors(&selectors, &budget)
            .expect_err("the deadline has already passed");
        assert!(err.to_string().contains("ts-query-timeout-ms"), "{err}");
    }
}

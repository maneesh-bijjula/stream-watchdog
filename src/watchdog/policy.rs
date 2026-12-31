//! Adaptive Cardinality Watchdog with:
//! - Drop-one-label marginal cardinality attribution (catches combinatorial
//!   cross-products and 1:1 correlated labels that single-key HLL misses)
//! - Graduated policy FSM (`Normal -> Warn -> Rollup -> Shed -> Quarantine`)
//!   with hysteresis cooldown
//! - Per-tenant fair-share series isolation
//! - Shadow Dry-Run rule evaluation & Prometheus `metric_relabel_configs` export
//! - Hard memory circuit breaker

use crate::core::hash::hash_bytes;
use crate::watchdog::hll::Hll;
use crate::watchdog::spacesaving::{HeavyHitter, SpaceSaving};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

const LABEL_HLL_PRECISION: u8 = 10; // 1 KB per sketch
const MAX_TRACKED_METRICS: usize = 256;
const MAX_TRACKED_LABELS_PER_METRIC: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardState {
    Normal,
    Warn,
    Rollup,
    Shed,
    Quarantine,
}

impl GuardState {
    pub fn as_str(self) -> &'static str {
        match self {
            GuardState::Normal => "normal",
            GuardState::Warn => "warn",
            GuardState::Rollup => "rollup",
            GuardState::Shed => "shed",
            GuardState::Quarantine => "quarantine",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardAction {
    Allow {
        series_key_override: Option<String>,
    },
    Rollup {
        dropped_label: String,
        rolled_labels: BTreeMap<String, String>,
    },
    Shed {
        reason: &'static str,
    },
    Quarantine {
        reason: &'static str,
    },
}

#[derive(Debug, Clone)]
pub struct LabelAttribution {
    pub label_key: String,
    pub distinct_values_est: u64,
    pub series_without_label_est: u64,
    /// Estimated fraction (`0..=100`) of series eliminated if this label is dropped/rolled up.
    pub marginal_reduction_pct: f64,
}

#[derive(Debug, Clone)]
pub struct MetricReport {
    pub metric: String,
    pub state: GuardState,
    pub active_series: usize,
    pub budget: usize,
    pub utilization_pct: f64,
    pub full_series_hll_est: u64,
    pub auto_rollup_label: Option<String>,
    pub shadow_dry_run_active: bool,
    pub shadow_projected_series: u64,
    pub shadow_reduction_pct: f64,
    pub attributions: Vec<LabelAttribution>,
}

#[derive(Debug, Clone)]
pub struct TenantUsage {
    pub tenant: String,
    pub active_series: usize,
    pub budget: usize,
    pub shed_total: u64,
    pub quarantined_total: u64,
}

#[derive(Debug, Clone)]
pub struct WatchdogConfig {
    pub metric_series_budget: usize,
    pub tenant_series_budget: usize,
    pub max_memory_bytes: usize,
    pub warn_pct: f64,
    pub rollup_pct: f64,
    pub shed_pct: f64,
    pub quarantine_pct: f64,
    pub hysteresis_pct: f64,
    pub auto_enforce_rollup: bool,
    pub shadow_dry_run: bool,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            metric_series_budget: 5_000,
            tenant_series_budget: 8_000,
            max_memory_bytes: 128 * 1024 * 1024,
            warn_pct: 60.0,
            rollup_pct: 80.0,
            shed_pct: 95.0,
            quarantine_pct: 100.0,
            hysteresis_pct: 15.0,
            auto_enforce_rollup: true,
            shadow_dry_run: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WatchdogRule {
    pub metric: String,
    pub drop_labels: Vec<String>,
    pub mode: RuleMode,
    pub series_budget: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleMode {
    Shadow,
    Enforce,
}

impl RuleMode {
    pub fn as_str(self) -> &'static str {
        match self {
            RuleMode::Shadow => "shadow",
            RuleMode::Enforce => "enforce",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WatchdogReport {
    pub estimated_memory_bytes: usize,
    pub max_memory_bytes: usize,
    pub memory_breaker_open: bool,
    pub metrics: Vec<MetricReport>,
    pub tenants: Vec<TenantUsage>,
    pub top_offenders: Vec<HeavyHitter>,
    pub rules: Vec<WatchdogRule>,
}

struct MetricTracker {
    metric: String,
    state: GuardState,
    known_series: HashSet<u64>,
    full_hll: Hll,
    label_value_hlls: BTreeMap<String, Hll>,
    /// Cardinality of series *if label `k` is excluded* (`L \ {k}`).
    drop_one_hlls: BTreeMap<String, Hll>,
    cooldown_samples: u32,
    auto_rollup_label: Option<String>,
}

impl MetricTracker {
    fn new(metric: String) -> Self {
        Self {
            metric,
            state: GuardState::Normal,
            known_series: HashSet::new(),
            full_hll: Hll::new(LABEL_HLL_PRECISION),
            label_value_hlls: BTreeMap::new(),
            drop_one_hlls: BTreeMap::new(),
            cooldown_samples: 0,
            auto_rollup_label: None,
        }
    }

    fn observe_series(&mut self, series_id: u64, labels: &BTreeMap<String, String>) -> bool {
        let is_new = self.known_series.insert(series_id);
        if !is_new {
            return false;
        }
        self.full_hll.insert_hash(series_id);

        for (k, v) in labels {
            if is_protected_label(k) {
                continue;
            }
            if self.label_value_hlls.len() >= MAX_TRACKED_LABELS_PER_METRIC
                && !self.label_value_hlls.contains_key(k)
            {
                continue;
            }
            self.label_value_hlls
                .entry(k.clone())
                .or_insert_with(|| Hll::new(LABEL_HLL_PRECISION))
                .insert_hash(hash_bytes(v.as_bytes()));

            let without_k = hash_labels_excluding(&self.metric, labels, k);
            self.drop_one_hlls
                .entry(k.clone())
                .or_insert_with(|| Hll::new(LABEL_HLL_PRECISION))
                .insert_hash(without_k);
        }
        true
    }

    fn compute_attributions(&self) -> Vec<LabelAttribution> {
        let full = self.full_hll.estimate().max(1.0);
        let mut out: Vec<LabelAttribution> = self
            .drop_one_hlls
            .iter()
            .map(|(k, drop_hll)| {
                let without = drop_hll.estimate();
                let distinct_val = self
                    .label_value_hlls
                    .get(k)
                    .map(|h| h.estimate().round() as u64)
                    .unwrap_or(0);
                let reduction = ((full - without) / full * 100.0).clamp(0.0, 100.0);
                LabelAttribution {
                    label_key: k.clone(),
                    distinct_values_est: distinct_val,
                    series_without_label_est: without.round() as u64,
                    marginal_reduction_pct: reduction,
                }
            })
            .collect();
        out.sort_by(|a, b| {
            b.marginal_reduction_pct
                .partial_cmp(&a.marginal_reduction_pct)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.distinct_values_est.cmp(&a.distinct_values_est))
        });
        out
    }

    fn memory_bytes(&self) -> usize {
        self.known_series.len() * 24
            + self.full_hll.memory_bytes()
            + (self.label_value_hlls.len() + self.drop_one_hlls.len())
                * (1usize << LABEL_HLL_PRECISION)
    }
}

#[derive(Debug, Default)]
struct TenantTracker {
    known_series: HashSet<u64>,
    shed_total: u64,
    quarantined_total: u64,
}

pub struct CardinalityWatchdog {
    pub config: WatchdogConfig,
    metrics: HashMap<String, MetricTracker>,
    tenants: HashMap<String, TenantTracker>,
    rules: HashMap<String, WatchdogRule>,
    offenders: SpaceSaving,
    estimated_memory_bytes: usize,
}

impl CardinalityWatchdog {
    pub fn new(config: WatchdogConfig) -> Self {
        Self {
            config,
            metrics: HashMap::new(),
            tenants: HashMap::new(),
            rules: HashMap::new(),
            offenders: SpaceSaving::new(64),
            estimated_memory_bytes: 0,
        }
    }

    pub fn set_rule(&mut self, rule: WatchdogRule) {
        self.rules.insert(rule.metric.clone(), rule);
    }

    pub fn remove_rule(&mut self, metric: &str) -> bool {
        self.rules.remove(metric).is_some()
    }

    pub fn set_shadow_dry_run(&mut self, enabled: bool) {
        self.config.shadow_dry_run = enabled;
    }

    pub fn update_memory_estimate(&mut self, engine_bytes: usize) {
        self.estimated_memory_bytes = engine_bytes;
    }

    /// Evaluates incoming sample admission, updating sketches and applying
    /// explicit rules, tenant fair-share isolation, or graduated shedding.
    pub fn evaluate(
        &mut self,
        metric: &str,
        series_id: u64,
        labels: &BTreeMap<String, String>,
        series_already_active: bool,
    ) -> GuardAction {
        let tenant = labels
            .get("tenant")
            .map(String::as_str)
            .unwrap_or("default");
        let tier = labels.get("tier").map(String::as_str).unwrap_or("standard");
        let is_critical = tier == "critical" || tier == "slo";

        // 1. Explicit enforced rollup rules take effect deterministically first.
        if let Some(rule) = self.rules.get(metric) {
            if rule.mode == RuleMode::Enforce && !rule.drop_labels.is_empty() {
                let mut touched = false;
                let mut rolled = labels.clone();
                for key in &rule.drop_labels {
                    if let Some(val) = rolled.get_mut(key) {
                        if val != "__other__" {
                            *val = "__other__".to_string();
                            touched = true;
                        }
                    }
                }
                if touched {
                    let dropped = rule.drop_labels.join(",");
                    self.record_observation(metric, series_id, labels, tenant);
                    return GuardAction::Rollup {
                        dropped_label: dropped,
                        rolled_labels: rolled,
                    };
                }
            }
        }

        // 2. Track cardinality sketches (even in shadow dry-run mode).
        self.record_observation(metric, series_id, labels, tenant);

        let budget = self
            .rules
            .get(metric)
            .and_then(|r| r.series_budget)
            .unwrap_or(self.config.metric_series_budget)
            .max(1);

        let (state, auto_label) = self.refresh_metric_state(metric, budget);

        // 3. Hard memory circuit breaker blocks NEW non-critical series creation.
        if !series_already_active
            && self.estimated_memory_bytes >= self.config.max_memory_bytes
            && !is_critical
        {
            self.tenants
                .entry(tenant.to_string())
                .or_default()
                .quarantined_total += 1;
            return GuardAction::Quarantine {
                reason: "memory_circuit_breaker",
            };
        }

        // 4. Tenant fair-share isolation (noisy neighbor cannot harm other tenants).
        let tenant_over = {
            let t = self.tenants.entry(tenant.to_string()).or_default();
            t.known_series.len() > self.config.tenant_series_budget && !series_already_active
        };
        if tenant_over && !is_critical {
            self.tenants
                .entry(tenant.to_string())
                .or_default()
                .quarantined_total += 1;
            return GuardAction::Quarantine {
                reason: "tenant_fair_share_exceeded",
            };
        }

        // 5. Shadow mode logs diagnosis without mutating traffic.
        let rule_is_shadow = self
            .rules
            .get(metric)
            .is_some_and(|r| r.mode == RuleMode::Shadow);
        if self.config.shadow_dry_run || rule_is_shadow {
            return GuardAction::Allow {
                series_key_override: None,
            };
        }

        match state {
            GuardState::Normal | GuardState::Warn => GuardAction::Allow {
                series_key_override: None,
            },
            GuardState::Rollup => {
                if self.config.auto_enforce_rollup && !is_critical {
                    if let Some(offending_key) = auto_label {
                        if let Some(val) = labels.get(&offending_key) {
                            if val != "__other__" {
                                let mut rolled = labels.clone();
                                rolled.insert(offending_key.clone(), "__other__".to_string());
                                return GuardAction::Rollup {
                                    dropped_label: offending_key,
                                    rolled_labels: rolled,
                                };
                            }
                        }
                    }
                }
                GuardAction::Allow {
                    series_key_override: None,
                }
            }
            GuardState::Shed => {
                if !is_critical {
                    if matches!(tier, "debug" | "low") {
                        self.tenants
                            .entry(tenant.to_string())
                            .or_default()
                            .shed_total += 1;
                        return GuardAction::Shed {
                            reason: "low_priority_tier_shed",
                        };
                    }
                    if let Some(offending_key) = auto_label {
                        if labels.get(&offending_key).is_some_and(|v| v != "__other__") {
                            let mut rolled = labels.clone();
                            rolled.insert(offending_key.clone(), "__other__".to_string());
                            return GuardAction::Rollup {
                                dropped_label: offending_key,
                                rolled_labels: rolled,
                            };
                        }
                    }
                }
                GuardAction::Allow {
                    series_key_override: None,
                }
            }
            GuardState::Quarantine => {
                if !is_critical && self.config.auto_enforce_rollup {
                    if let Some(offending_key) = auto_label {
                        if labels.get(&offending_key).is_some_and(|v| v != "__other__") {
                            let mut rolled = labels.clone();
                            rolled.insert(offending_key.clone(), "__other__".to_string());
                            return GuardAction::Rollup {
                                dropped_label: offending_key,
                                rolled_labels: rolled,
                            };
                        }
                    }
                }
                if !series_already_active && !is_critical {
                    self.tenants
                        .entry(tenant.to_string())
                        .or_default()
                        .quarantined_total += 1;
                    return GuardAction::Quarantine {
                        reason: "metric_cardinality_quarantine",
                    };
                }
                GuardAction::Allow {
                    series_key_override: None,
                }
            }
        }
    }

    fn record_observation(
        &mut self,
        metric: &str,
        series_id: u64,
        labels: &BTreeMap<String, String>,
        tenant: &str,
    ) {
        if self.metrics.len() >= MAX_TRACKED_METRICS && !self.metrics.contains_key(metric) {
            return;
        }
        let is_new = self
            .metrics
            .entry(metric.to_string())
            .or_insert_with(|| MetricTracker::new(metric.to_string()))
            .observe_series(series_id, labels);
        if is_new {
            self.tenants
                .entry(tenant.to_string())
                .or_default()
                .known_series
                .insert(series_id);
            for k in labels.keys() {
                if !is_protected_label(k) {
                    self.offenders.observe(&format!("{metric}:{k}"));
                }
            }
        }
    }

    fn refresh_metric_state(
        &mut self,
        metric: &str,
        budget: usize,
    ) -> (GuardState, Option<String>) {
        let Some(tracker) = self.metrics.get_mut(metric) else {
            return (GuardState::Normal, None);
        };
        let util = (tracker.known_series.len() as f64 / budget as f64) * 100.0;
        let h = self.config.hysteresis_pct;

        let target = if util >= self.config.quarantine_pct {
            GuardState::Quarantine
        } else if util >= self.config.shed_pct {
            GuardState::Shed
        } else if util >= self.config.rollup_pct {
            GuardState::Rollup
        } else if util >= self.config.warn_pct {
            GuardState::Warn
        } else {
            GuardState::Normal
        };

        let next = if rank(target) >= rank(tracker.state) {
            tracker.cooldown_samples = 0;
            target
        } else {
            // Apply hysteresis band before stepping down to prevent state flapping.
            let stay_threshold = match tracker.state {
                GuardState::Quarantine => (self.config.quarantine_pct - h).max(0.0),
                GuardState::Shed => (self.config.shed_pct - h).max(0.0),
                GuardState::Rollup => (self.config.rollup_pct - h).max(0.0),
                GuardState::Warn => (self.config.warn_pct - h).max(0.0),
                GuardState::Normal => 0.0,
            };
            if util <= stay_threshold {
                tracker.cooldown_samples += 1;
                if tracker.cooldown_samples >= 4 {
                    tracker.cooldown_samples = 0;
                    target
                } else {
                    tracker.state
                }
            } else {
                tracker.state
            }
        };
        tracker.state = next;

        if next != GuardState::Normal {
            let attrs = tracker.compute_attributions();
            if let Some(best) = attrs.first() {
                if best.marginal_reduction_pct >= 15.0 {
                    tracker.auto_rollup_label = Some(best.label_key.clone());
                }
            }
        }
        (tracker.state, tracker.auto_rollup_label.clone())
    }

    pub fn report(&self) -> WatchdogReport {
        let mut metrics: Vec<MetricReport> = self
            .metrics
            .values()
            .map(|t| {
                let budget = self
                    .rules
                    .get(&t.metric)
                    .and_then(|r| r.series_budget)
                    .unwrap_or(self.config.metric_series_budget)
                    .max(1);
                let attrs = t.compute_attributions();
                let full_est = t.full_hll.estimate().round() as u64;
                let (proj, red) = attrs
                    .first()
                    .map(|a| (a.series_without_label_est, a.marginal_reduction_pct))
                    .unwrap_or((full_est, 0.0));
                let rule_shadow = self
                    .rules
                    .get(&t.metric)
                    .is_some_and(|r| r.mode == RuleMode::Shadow);
                MetricReport {
                    metric: t.metric.clone(),
                    state: t.state,
                    active_series: t.known_series.len(),
                    budget,
                    utilization_pct: (t.known_series.len() as f64 / budget as f64) * 100.0,
                    full_series_hll_est: full_est,
                    auto_rollup_label: t.auto_rollup_label.clone(),
                    shadow_dry_run_active: self.config.shadow_dry_run || rule_shadow,
                    shadow_projected_series: proj,
                    shadow_reduction_pct: red,
                    attributions: attrs,
                }
            })
            .collect();
        metrics.sort_by_key(|a| std::cmp::Reverse(a.active_series));

        let mut tenants: Vec<TenantUsage> = self
            .tenants
            .iter()
            .map(|(name, t)| TenantUsage {
                tenant: name.clone(),
                active_series: t.known_series.len(),
                budget: self.config.tenant_series_budget,
                shed_total: t.shed_total,
                quarantined_total: t.quarantined_total,
            })
            .collect();
        tenants.sort_by_key(|a| std::cmp::Reverse(a.active_series));

        let mut rules: Vec<WatchdogRule> = self.rules.values().cloned().collect();
        rules.sort_by(|a, b| a.metric.cmp(&b.metric));

        let sketch_bytes = self
            .metrics
            .values()
            .map(|t| t.memory_bytes())
            .sum::<usize>()
            + self.offenders.memory_bytes();

        WatchdogReport {
            estimated_memory_bytes: self.estimated_memory_bytes.saturating_add(sketch_bytes),
            max_memory_bytes: self.config.max_memory_bytes,
            memory_breaker_open: self.estimated_memory_bytes >= self.config.max_memory_bytes,
            metrics,
            tenants,
            top_offenders: self.offenders.top_k(16),
            rules,
        }
    }

    /// Exports copy-pasteable Prometheus `metric_relabel_configs` YAML for every
    /// metric with an actionable marginal-attribution recommendation.
    pub fn export_prometheus_relabel_yaml(&self) -> String {
        let rep = self.report();
        let mut out =
            String::from("# Generated by stream-watchdog marginal cardinality analyzer\n");
        out.push_str("metric_relabel_configs:\n");
        let mut emitted = 0usize;
        for m in &rep.metrics {
            let mut drop_keys = BTreeSet::new();
            if let Some(ref k) = m.auto_rollup_label {
                drop_keys.insert(k.clone());
            } else if let Some(best) = m.attributions.first() {
                if best.marginal_reduction_pct >= 25.0 {
                    drop_keys.insert(best.label_key.clone());
                }
            }
            if drop_keys.is_empty() {
                continue;
            }
            let escaped_metric = m.metric.replace('.', "\\.");
            for key in drop_keys {
                emitted += 1;
                out.push_str(&format!(
                    "  # {} (est. {:.1}% series reduction)\n",
                    m.metric, m.shadow_reduction_pct
                ));
                out.push_str("  - source_labels: [__name__]\n");
                out.push_str(&format!("    regex: ^{escaped_metric}$\n"));
                out.push_str("    action: replace\n");
                out.push_str(&format!("    target_label: {key}\n"));
                out.push_str("    replacement: __other__\n");
            }
        }
        if emitted == 0 {
            out.push_str("  []\n");
        }
        out
    }
}

fn rank(s: GuardState) -> u8 {
    match s {
        GuardState::Normal => 0,
        GuardState::Warn => 1,
        GuardState::Rollup => 2,
        GuardState::Shed => 3,
        GuardState::Quarantine => 4,
    }
}

fn is_protected_label(k: &str) -> bool {
    matches!(k, "partition" | "tenant" | "tier" | "__name__")
}

fn hash_labels_excluding(
    metric: &str,
    labels: &BTreeMap<String, String>,
    excluded_key: &str,
) -> u64 {
    let mut buf = String::with_capacity(metric.len() + 64);
    buf.push_str(metric);
    for (k, v) in labels {
        if k == excluded_key {
            continue;
        }
        buf.push('\x1f');
        buf.push_str(k);
        buf.push('=');
        buf.push_str(v);
    }
    hash_bytes(buf.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::hash::canonicalize_series;

    #[test]
    fn drop_one_label_identifies_correlated_and_toxic_keys() {
        let mut wd = CardinalityWatchdog::new(WatchdogConfig {
            metric_series_budget: 200,
            tenant_series_budget: 500,
            ..WatchdogConfig::default()
        });

        // pod_ip and container_id are 1:1 correlated (5 values),
        // while user_id explodes to 200 distinct values.
        for i in 0..200usize {
            let mut labels = BTreeMap::new();
            labels.insert("pod_ip".into(), format!("10.0.0.{}", i % 5));
            labels.insert("container_id".into(), format!("ctr-{}", i % 5));
            labels.insert("user_id".into(), format!("u-{i}"));
            labels.insert("region".into(), "us-west".into());
            let canon = canonicalize_series("http.req", &labels).unwrap();
            let _ = wd.evaluate("http.req", canon.id, &labels, false);
        }

        let rep = wd.report();
        let m = &rep.metrics[0];
        assert_eq!(m.attributions[0].label_key, "user_id");
        assert!(
            m.attributions[0].marginal_reduction_pct > 85.0,
            "expected user_id >85% reduction, got {:.1}%",
            m.attributions[0].marginal_reduction_pct
        );
        let pod_attr = m
            .attributions
            .iter()
            .find(|a| a.label_key == "pod_ip")
            .unwrap();
        assert!(
            pod_attr.marginal_reduction_pct < 10.0,
            "correlated pod_ip should have low solo reduction, got {:.1}%",
            pod_attr.marginal_reduction_pct
        );
    }

    #[test]
    fn noisy_tenant_does_not_quarantine_healthy_tenant() {
        let mut wd = CardinalityWatchdog::new(WatchdogConfig {
            metric_series_budget: 1_000,
            tenant_series_budget: 50,
            auto_enforce_rollup: false,
            ..WatchdogConfig::default()
        });
        for i in 0..60usize {
            let mut labels = BTreeMap::new();
            labels.insert("tenant".into(), "noisy-b".into());
            labels.insert("k".into(), format!("v-{i}"));
            let canon = canonicalize_series("app.metric", &labels).unwrap();
            let _ = wd.evaluate("app.metric", canon.id, &labels, false);
        }
        let mut b_new = BTreeMap::new();
        b_new.insert("tenant".into(), "noisy-b".into());
        b_new.insert("k".into(), "v-overflow".into());
        let b_canon = canonicalize_series("app.metric", &b_new).unwrap();
        assert!(matches!(
            wd.evaluate("app.metric", b_canon.id, &b_new, false),
            GuardAction::Quarantine {
                reason: "tenant_fair_share_exceeded"
            }
        ));

        let mut a_ok = BTreeMap::new();
        a_ok.insert("tenant".into(), "healthy-a".into());
        a_ok.insert("tier".into(), "critical".into());
        a_ok.insert("k".into(), "checkout".into());
        let a_canon = canonicalize_series("app.metric", &a_ok).unwrap();
        assert!(matches!(
            wd.evaluate("app.metric", a_canon.id, &a_ok, false),
            GuardAction::Allow { .. }
        ));
    }
}

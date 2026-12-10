//! The profile report's Prometheus side (profiling spec, "The per-run profile report"): its
//! HTTP query API ([`Prom`], [`Http`]), the answers parsed ([`vector`], [`matrix`]), and the
//! window's histograms read from `increase` of their `_sum`, `_count` and `_bucket` series
//! ([`Histograms`]).
//!
//! Quantiles are computed here from the window's buckets, with `histogram_quantile`'s own
//! interpolation, so a quantile that falls in the `+Inf` bucket is known as such
//! ([`Quantile::Above`], printed "> 3,600 s") rather than reported as the top bound.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Prometheus's query API: the raw JSON answer of an instant or a range query.
pub trait Prom: Send + Sync {
    /// `GET /api/v1/query?query=<q>&time=<at_s>`.
    fn instant<'a>(&'a self, q: &'a str, at_s: i64) -> BoxFuture<'a, Result<Value, String>>;
    /// `GET /api/v1/query_range?query=<q>&start=<start_s>&end=<end_s>&step=<step_s>`.
    fn range<'a>(
        &'a self,
        q: &'a str,
        start_s: i64,
        end_s: i64,
        step_s: i64,
    ) -> BoxFuture<'a, Result<Value, String>>;
}

/// [`Prom`] over HTTP at `url` (`PROM_URL`).
pub struct Http {
    url: String,
    http: reqwest::Client,
}

impl Http {
    pub fn new(url: &str) -> Http {
        Http {
            url: url.trim_end_matches('/').to_string(),
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(30))
                .build()
                .expect("an HTTP client"),
        }
    }

    async fn get(&self, path: &str, params: Vec<(&str, String)>) -> Result<Value, String> {
        let r = self
            .http
            .get(format!("{}{path}", self.url))
            .query(&params)
            .send()
            .await
            .map_err(|e| format!("Prometheus at {}: {e}", self.url))?;
        let status = r.status();
        let v: Value = r
            .json()
            .await
            .map_err(|e| format!("Prometheus at {}: {status}: {e}", self.url))?;
        Ok(v)
    }
}

impl Prom for Http {
    fn instant<'a>(&'a self, q: &'a str, at_s: i64) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(self.get(
            "/api/v1/query",
            vec![("query", q.to_string()), ("time", at_s.to_string())],
        ))
    }

    fn range<'a>(
        &'a self,
        q: &'a str,
        start_s: i64,
        end_s: i64,
        step_s: i64,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(self.get(
            "/api/v1/query_range",
            vec![
                ("query", q.to_string()),
                ("start", start_s.to_string()),
                ("end", end_s.to_string()),
                ("step", step_s.to_string()),
            ],
        ))
    }
}

/// A series' labels (`__name__` included when Prometheus gives it).
pub type Labels = BTreeMap<String, String>;

/// The answer's `data.result`, or why not (an error answer, or another shape).
fn result<'a>(v: &'a Value, kind: &str) -> Result<&'a Vec<Value>, String> {
    if v["status"] != "success" {
        return Err(format!(
            "Prometheus: {}: {}",
            v["errorType"].as_str().unwrap_or("error"),
            v["error"].as_str().unwrap_or("no answer")
        ));
    }
    if v["data"]["resultType"] != kind {
        return Err(format!(
            "Prometheus: a {} answer, not a {kind}",
            v["data"]["resultType"]
        ));
    }
    v["data"]["result"]
        .as_array()
        .ok_or_else(|| "Prometheus: no result".to_string())
}

fn labels(v: &Value) -> Labels {
    v["metric"]
        .as_object()
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// `[t, "value"]`: the value (`NaN`, `+Inf` and `-Inf` included, as Prometheus writes them).
fn point(v: &Value) -> Option<(f64, f64)> {
    let t = v[0].as_f64()?;
    let x = match v[1].as_str()? {
        "+Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        s => s.parse().ok()?,
    };
    Some((t, x))
}

/// An instant query's vector: each series' labels and value.
pub fn vector(v: &Value) -> Result<Vec<(Labels, f64)>, String> {
    Ok(result(v, "vector")?
        .iter()
        .filter_map(|s| Some((labels(s), point(&s["value"])?.1)))
        .collect())
}

/// One series of a range query: its labels and `(t, value)` points.
pub type Series = (Labels, Vec<(f64, f64)>);

/// A range query's matrix: each series' labels and `(t, value)` points.
pub fn matrix(v: &Value) -> Result<Vec<Series>, String> {
    Ok(result(v, "matrix")?
        .iter()
        .map(|s| {
            let points = s["values"]
                .as_array()
                .map(|p| p.iter().filter_map(point).collect())
                .unwrap_or_default();
            (labels(s), points)
        })
        .collect())
}

/// A quantile of a window's histogram: a value in seconds (or the histogram's unit), or past
/// the top finite bucket (`histogram_quantile` would return that bound).
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Quantile {
    Value(f64),
    /// In the `+Inf` bucket: above `above`, the top finite bound.
    Above {
        above: f64,
    },
}

impl Quantile {
    pub fn clipped(&self) -> bool {
        matches!(self, Quantile::Above { .. })
    }
}

/// The `q`-quantile (0 to 1) of cumulative `buckets` (`(le, count)`, `+Inf` included), as
/// Prometheus's `histogram_quantile` interpolates it; [`Quantile::Above`] when it falls in the
/// `+Inf` bucket. `None` without a `+Inf` bucket or without observations. Counts from
/// `increase` may dip by rounding: each is taken as at least the one below it.
pub fn quantile(q: f64, buckets: &[(f64, f64)]) -> Option<Quantile> {
    let mut b: Vec<(f64, f64)> = buckets.to_vec();
    b.sort_by(|x, y| x.0.total_cmp(&y.0));
    let mut most = 0.0_f64;
    for x in &mut b {
        most = most.max(x.1);
        x.1 = most;
    }
    let &(top, total) = b.last()?;
    if top != f64::INFINITY || total <= 0.0 {
        return None;
    }
    let rank = q * total;
    let i = b.iter().position(|(_, n)| *n >= rank)?;
    let (upper, count) = b[i];
    if upper == f64::INFINITY {
        let above = if i > 0 { b[i - 1].0 } else { 0.0 };
        return Some(Quantile::Above { above });
    }
    let (lower, below) = if i == 0 {
        (0.0_f64.min(upper), 0.0)
    } else {
        b[i - 1]
    };
    if count == below {
        return Some(Quantile::Value(upper));
    }
    Some(Quantile::Value(
        lower + (upper - lower) * (rank - below) / (count - below),
    ))
}

/// One series of a histogram over the window: its count, sum and buckets.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Histogram {
    pub count: f64,
    pub sum: f64,
    /// Cumulative `(le, count)`.
    pub buckets: Vec<(f64, f64)>,
}

impl Histogram {
    pub fn mean(&self) -> Option<f64> {
        (self.count > 0.0).then(|| self.sum / self.count)
    }

    pub fn quantile(&self, q: f64) -> Option<Quantile> {
        quantile(q, &self.buckets)
    }
}

/// A histogram family's series over a window, by the grouping labels' values (in the order the
/// grouping names them).
pub type Histograms = BTreeMap<Vec<String>, Histogram>;

/// `sum by (<by>) (increase(<name><suffix><selector>[<secs>s]))`.
pub fn increase(name: &str, suffix: &str, selector: &str, by: &[&str], secs: i64) -> String {
    format!(
        "sum by ({}) (increase({name}{suffix}{selector}[{secs}s]))",
        by.join(", ")
    )
}

fn key(l: &Labels, by: &[&str]) -> Vec<String> {
    by.iter()
        .map(|b| l.get(*b).cloned().unwrap_or_default())
        .collect()
}

/// The histogram family `name` (`_sum`, `_count`, `_bucket`) over the `secs` seconds to `at_s`,
/// grouped `by`, restricted by `selector` (`{stage="event"}`, or empty).
pub async fn histograms(
    prom: &dyn Prom,
    name: &str,
    selector: &str,
    by: &[&str],
    at_s: i64,
    secs: i64,
) -> Result<Histograms, String> {
    let mut out = Histograms::new();
    for (l, x) in vector(
        &prom
            .instant(&increase(name, "_count", selector, by, secs), at_s)
            .await?,
    )? {
        out.entry(key(&l, by)).or_default().count = x;
    }
    for (l, x) in vector(
        &prom
            .instant(&increase(name, "_sum", selector, by, secs), at_s)
            .await?,
    )? {
        out.entry(key(&l, by)).or_default().sum = x;
    }
    let mut by_le: Vec<&str> = by.to_vec();
    by_le.push("le");
    for (l, x) in vector(
        &prom
            .instant(&increase(name, "_bucket", selector, &by_le, secs), at_s)
            .await?,
    )? {
        let le = match l.get("le").map(String::as_str) {
            Some("+Inf") => f64::INFINITY,
            Some(s) => match s.parse() {
                Ok(le) => le,
                Err(_) => continue,
            },
            None => continue,
        };
        out.entry(key(&l, by)).or_default().buckets.push((le, x));
    }
    // a series with buckets but no count line: its count is its `+Inf` bucket
    for h in out.values_mut() {
        if h.count == 0.0 {
            if let Some((_, n)) = h.buckets.iter().find(|(le, _)| *le == f64::INFINITY) {
                h.count = *n;
            }
        }
    }
    Ok(out)
}

/// An instant query's values by the grouping labels `by`.
pub async fn values(
    prom: &dyn Prom,
    q: &str,
    by: &[&str],
    at_s: i64,
) -> Result<BTreeMap<Vec<String>, f64>, String> {
    Ok(vector(&prom.instant(q, at_s).await?)?
        .into_iter()
        .map(|(l, x)| (key(&l, by), x))
        .collect())
}

/// A range query's points by the grouping labels `by`: `{key: {t: value}}`.
pub async fn ranges(
    prom: &dyn Prom,
    q: &str,
    by: &[&str],
    (start_s, end_s, step_s): (i64, i64, i64),
) -> Result<BTreeMap<Vec<String>, BTreeMap<i64, f64>>, String> {
    Ok(matrix(&prom.range(q, start_s, end_s, step_s).await?)?
        .into_iter()
        .map(|(l, points)| {
            (
                key(&l, by),
                points.into_iter().map(|(t, x)| (t as i64, x)).collect(),
            )
        })
        .collect())
}

/// A Prometheus not asked: every query fails with `why` (the report's fallback, when its
/// build with Prometheus failed or ran out of time).
pub struct Unavailable(pub String);

impl Prom for Unavailable {
    fn instant<'a>(&'a self, _: &'a str, _: i64) -> BoxFuture<'a, Result<Value, String>> {
        let why = self.0.clone();
        Box::pin(async move { Err(why) })
    }

    fn range<'a>(
        &'a self,
        _: &'a str,
        _: i64,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<Value, String>> {
        let why = self.0.clone();
        Box::pin(async move { Err(why) })
    }
}

/// Canned answers for tests: each query is answered by the first fixture whose needle it
/// contains (instant and range kept apart); a query no needle matches gets an empty result.
#[derive(Default)]
pub struct Canned {
    instant: Vec<(String, Value)>,
    range: Vec<(String, Value)>,
    /// Every query asked, in order.
    pub asked: std::sync::Mutex<Vec<String>>,
}

impl Canned {
    pub fn new() -> Canned {
        Canned::default()
    }

    /// Answers instant queries containing `needle` with `answer`.
    pub fn instant(mut self, needle: &str, answer: Value) -> Canned {
        self.instant.push((needle.into(), answer));
        self
    }

    /// Answers range queries containing `needle` with `answer`.
    pub fn range(mut self, needle: &str, answer: Value) -> Canned {
        self.range.push((needle.into(), answer));
        self
    }

    fn find(list: &[(String, Value)], q: &str, kind: &str) -> Value {
        list.iter()
            .filter(|(n, _)| q.contains(n.as_str()))
            .max_by_key(|(n, _)| n.len())
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| {
                serde_json::json!({
                    "status": "success",
                    "data": { "resultType": kind, "result": [] }
                })
            })
    }
}

impl Prom for Canned {
    fn instant<'a>(&'a self, q: &'a str, _: i64) -> BoxFuture<'a, Result<Value, String>> {
        self.asked.lock().unwrap().push(q.to_string());
        let v = Canned::find(&self.instant, q, "vector");
        Box::pin(async move { Ok(v) })
    }

    fn range<'a>(
        &'a self,
        q: &'a str,
        _: i64,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.asked.lock().unwrap().push(q.to_string());
        let v = Canned::find(&self.range, q, "matrix");
        Box::pin(async move { Ok(v) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_quantile_is_interpolated_as_histogram_quantile_does() {
        // 100 observations: 50 up to 0.01, 90 up to 0.1, all up to 1
        let b = [
            (0.01, 50.0),
            (0.1, 90.0),
            (1.0, 100.0),
            (f64::INFINITY, 100.0),
        ];
        assert_eq!(quantile(0.5, &b), Some(Quantile::Value(0.01)));
        // rank 99 is 9/10 of the way through (0.1, 1]
        let Some(Quantile::Value(p99)) = quantile(0.99, &b) else {
            panic!()
        };
        assert!((p99 - 0.91).abs() < 1e-9, "{p99}");
        // the first bucket interpolates from 0
        let Some(Quantile::Value(p25)) = quantile(0.25, &b) else {
            panic!()
        };
        assert!((p25 - 0.005).abs() < 1e-9, "{p25}");
    }

    #[test]
    fn a_quantile_in_the_inf_bucket_is_above_the_top_bound() {
        let b = [(600.0, 10.0), (3600.0, 40.0), (f64::INFINITY, 100.0)];
        assert_eq!(quantile(0.5, &b), Some(Quantile::Above { above: 3600.0 }));
        assert_eq!(quantile(0.99, &b), Some(Quantile::Above { above: 3600.0 }));
        assert!(matches!(quantile(0.3, &b), Some(Quantile::Value(_))));
        // no observations, or no +Inf bucket: no quantile
        assert_eq!(quantile(0.5, &[(1.0, 0.0), (f64::INFINITY, 0.0)]), None);
        assert_eq!(quantile(0.5, &[(1.0, 3.0)]), None);
        // rounding dips from `increase` are flattened
        let b = [(0.1, 10.0), (1.0, 9.9999), (f64::INFINITY, 10.0)];
        assert_eq!(quantile(0.5, &b), Some(Quantile::Value(0.05)));
    }

    #[test]
    fn the_answers_are_parsed() {
        let v = json!({"status":"success","data":{"resultType":"vector","result":[
            {"metric":{"stage":"read"},"value":[1767225700,"2.5"]},
            {"metric":{"le":"+Inf"},"value":[1767225700,"+Inf"]}
        ]}});
        let got = vector(&v).unwrap();
        assert_eq!(got[0].0["stage"], "read");
        assert_eq!(got[0].1, 2.5);
        assert_eq!(got[1].1, f64::INFINITY);
        let err = json!({"status":"error","errorType":"bad_data","error":"parse error"});
        assert!(vector(&err).unwrap_err().contains("parse error"));
        let m = json!({"status":"success","data":{"resultType":"matrix","result":[
            {"metric":{},"values":[[10,"1"],[20,"3"]]}
        ]}});
        assert_eq!(matrix(&m).unwrap()[0].1, vec![(10.0, 1.0), (20.0, 3.0)]);
        assert!(vector(&m).is_err());
    }
}

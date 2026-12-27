//! Read-only analysis. No request bodies, routing state or upstream calls.
use crate::services::sql_helpers::fresh_input_sql;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::HashMap;

struct Sample {
    time: i64,
    input: i64,
    read: i64,
}

impl Sample {
    fn ratio(&self) -> f64 {
        self.read as f64 / self.input.max(1) as f64
    }
}

struct Run {
    baseline: Sample,
    last: i64,
    count: usize,
    extra: f64,
    alert: Option<usize>,
}

pub(super) fn query(conn: &Connection, start: i64, app: &str) -> rusqlite::Result<Vec<Value>> {
    // Bound work per dashboard refresh. Count cache creation as input, never as a hit.
    let sql = format!(
        "SELECT p.app_type,p.provider_id,p.model,p.session_id,p.created_at,
                ({}) + p.cache_read_tokens + p.cache_creation_tokens,p.cache_read_tokens,
                COALESCE(v.name,'已移除线路')
         FROM proxy_request_logs p LEFT JOIN providers v ON v.id=p.provider_id AND v.app_type=p.app_type
         WHERE p.created_at>=?1 AND (?2='' OR p.app_type=?2) AND p.data_source='proxy'
           AND p.status_code BETWEEN 200 AND 299 AND trim(p.session_id)<>'' AND p.model<>''
         ORDER BY p.created_at DESC,p.rowid DESC LIMIT 1024",
        fresh_input_sql("p")
    );
    let mut stmt = conn.prepare(&sql)?;
    let samples = stmt
        .query_map(params![start, app], |r| {
            let key = (
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            );
            let sample = Sample {
                time: r.get(4)?,
                input: r.get(5)?,
                read: r.get(6)?,
            };
            Ok((key, sample, r.get::<_, String>(7)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut runs = HashMap::<_, Run>::new();
    let mut alerts = Vec::new();
    for (key, sample, name) in samples.into_iter().rev() {
        let ratio = sample.ratio();
        if sample.input >= 50_000 && (0.9..=1.0).contains(&ratio) {
            runs.insert(
                key,
                Run {
                    last: sample.time,
                    baseline: sample,
                    count: 0,
                    extra: 0.,
                    alert: None,
                },
            );
            continue;
        }
        let Some(run) = runs.get_mut(&key) else {
            continue;
        };
        if sample.time - run.last > 120
            || !(0.0..0.5).contains(&ratio)
            || !(0.8..=1.2).contains(&(sample.input as f64 / run.baseline.input as f64))
        {
            runs.remove(&key);
            continue;
        }
        run.count += 1;
        run.last = sample.time;
        run.extra += run.baseline.ratio() * sample.input as f64 - sample.read as f64;
        if run.count >= 2 {
            let index = *run.alert.get_or_insert_with(|| {
                alerts.push(Value::Null);
                alerts.len() - 1
            });
            alerts[index] = json!({"app":key.0,"providerName":name,"model":key.2,
                "time":run.last,"before":run.baseline.ratio(),"after":ratio,
                "count":run.count,"extraTokens":run.extra.round() as u64});
        }
    }
    alerts.sort_by_key(|v| std::cmp::Reverse(v["time"].as_i64()));
    alerts.truncate(3);
    Ok(alerts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separates_sessions_and_excludes_short_or_changed_contexts() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE providers(id,app_type,name);
            INSERT INTO providers VALUES('a','codex','A');
            CREATE TABLE proxy_request_logs(app_type,provider_id,model,session_id,created_at,
            input_tokens,cache_read_tokens,cache_creation_tokens,input_token_semantics,data_source,status_code);").unwrap();
        let add = |time, session: &str, line: &str, model: &str, total, hit| {
            db.execute(
                "INSERT INTO proxy_request_logs VALUES('codex',?1,?2,?3,?4,?5,?6,0,1,'proxy',200)",
                params![line, model, session, time, total, hit],
            )
            .unwrap();
        };
        add(1, "private", "a", "m", 100000, 98000);
        add(2, "private", "a", "m", 100000, 16000);
        add(3, "other", "a", "m", 100000, 16000);
        add(4, "private", "b", "m", 100000, 16000);
        add(5, "private", "a", "other", 100000, 16000);
        assert!(query(&db, 0, "").unwrap().is_empty());
        add(6, "private", "a", "m", 100000, 16000);
        add(7, "private", "a", "m", 100000, 16000);
        add(8, "private", "a", "m", 100000, 99000);
        add(9, "private", "a", "m", 10000, 0);
        add(10, "private", "a", "m", 100000, 0);
        add(11, "private", "a", "m", 100000, 0);
        add(12, "private", "a", "m", 100000, 99000);
        add(150, "private", "a", "m", 100000, 0);
        add(151, "private", "a", "m", 100000, 0);
        let result = query(&db, 0, "codex").unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0]["count"], 3);
        assert_eq!(result[0]["extraTokens"], 246000);
        assert!(!result[0].to_string().contains("private"));
        assert!(query(&db, 2, "").unwrap().is_empty());
        assert!(query(&db, 0, "claude").unwrap().is_empty());
    }
}

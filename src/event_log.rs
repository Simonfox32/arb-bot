use serde_json::Value;
use std::collections::HashMap;
use std::fs::{create_dir_all, OpenOptions};
use std::io::Write;
use std::sync::{Mutex, OnceLock};

fn run_id() -> &'static str {
    static RUN_ID: OnceLock<String> = OnceLock::new();
    RUN_ID
        .get_or_init(|| {
            format!(
                "run-{}-pid{}",
                crate::types::unix_time_ms(),
                std::process::id()
            )
        })
        .as_str()
}

fn events_enabled() -> bool {
    std::env::var("EXEC_JSONL_EVENTS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(true)
}

fn event_dir() -> String {
    std::env::var("EXEC_EVENT_LOG_DIR").unwrap_or_else(|_| "logs/events".to_string())
}

fn event_path(kind: &str) -> String {
    let date = chrono::Utc::now().format("%Y-%m-%d");
    format!("{}/{}-{}.jsonl", event_dir(), kind, date)
}

fn should_write_event(kind: &str, row: &Value) -> bool {
    if kind != "reject_events" {
        return true;
    }
    let min_ms = std::env::var("EXEC_REJECT_EVENT_MIN_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10_000);
    if min_ms == 0 {
        return true;
    }
    let market_id = row
        .get("market_id")
        .and_then(|v| v.as_u64())
        .unwrap_or(u64::MAX);
    let reason = row
        .get("reason")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let stage = row.get("stage").and_then(|v| v.as_str()).unwrap_or("unknown");
    let arb_type = row
        .get("arb_type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let key = format!("{}|{}|{}|{}", market_id, arb_type, stage, reason);

    static LIMITER: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();
    let limiter = LIMITER.get_or_init(|| Mutex::new(HashMap::new()));
    let now_ms = crate::types::unix_time_ms();
    let mut map = match limiter.lock() {
        Ok(m) => m,
        Err(_) => return true,
    };
    if let Some(last_ms) = map.get(&key) {
        if now_ms.saturating_sub(*last_ms) < min_ms {
            return false;
        }
    }
    map.insert(key, now_ms);
    true
}

pub fn trade_id(market_id: u16) -> String {
    format!("tr-{}-m{}", crate::types::unix_time_ms(), market_id)
}

pub fn append_event(kind: &str, mut row: Value) {
    if !events_enabled() {
        return;
    }
    let dir = event_dir();
    if create_dir_all(&dir).is_err() {
        return;
    }
    let Some(obj) = row.as_object_mut() else {
        return;
    };
    obj.entry("ts_ms".to_string())
        .or_insert_with(|| serde_json::json!(crate::types::unix_time_ms()));
    obj.entry("run_id".to_string())
        .or_insert_with(|| serde_json::json!(run_id()));
    obj.entry("event_kind".to_string())
        .or_insert_with(|| serde_json::json!(kind));

    if !should_write_event(kind, &row) {
        return;
    }

    let path = event_path(kind);
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    if let Ok(mut line) = serde_json::to_vec(&row) {
        line.push(b'\n');
        let _ = file.write_all(&line);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trade_id_has_market_suffix() {
        let id = trade_id(7);
        assert!(id.starts_with("tr-"));
        assert!(id.ends_with("-m7"));
    }
}

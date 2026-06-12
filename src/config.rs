//! System configuration and league mapping definitions.
//!
//! This module contains all configuration constants, league mappings, and
//! environment variable parsing for the trading system.

use std::collections::HashSet;
use tracing::info;

/// Kalshi WebSocket URL
pub const KALSHI_WS_URL: &str = "wss://api.elections.kalshi.com/trade-api/ws/v2";

/// Kalshi REST API base URL
pub const KALSHI_API_BASE: &str = "https://api.elections.kalshi.com/trade-api/v2";

/// Polymarket WebSocket URL
pub const POLYMARKET_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// Polymarket User WebSocket URL (authenticated user channel)
pub const POLYMARKET_USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com";

/// Gamma API base URL (Polymarket market data)
pub const GAMMA_API_BASE: &str = "https://gamma-api.polymarket.com";

/// Arb threshold: alert when total cost < this (e.g., 0.995 = 0.5% profit)
pub const ARB_THRESHOLD: f64 = 0.995;

/// Polymarket ping interval (seconds) - keep connection alive
pub const POLY_PING_INTERVAL_SECS: u64 = 30;

/// Kalshi ping interval (seconds) - keep connection alive
pub const KALSHI_PING_INTERVAL_SECS: u64 = 5;

/// Kalshi API rate limit delay (milliseconds between requests)
/// Kalshi limit: 20 req/sec = 50ms minimum. We use 60ms for safety margin.
pub const KALSHI_API_DELAY_MS: u64 = 60;

/// WebSocket reconnect delay (seconds)
pub const WS_RECONNECT_DELAY_SECS: u64 = 5;

/// Which leagues to monitor (empty list = all).
/// Configure with ENABLED_LEAGUES (comma-separated, e.g. "nba,nhl" or "all").
pub fn enabled_leagues() -> Vec<String> {
    static CACHED: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    CACHED
        .get_or_init(|| {
            let raw = std::env::var("ENABLED_LEAGUES").unwrap_or_else(|_| "nba,nhl".to_string());
            if raw.trim().is_empty() {
                return Vec::new();
            }

            let mut leagues = Vec::new();
            let mut seen = HashSet::new();
            for item in raw.split(',') {
                let league = item.trim().to_ascii_lowercase();
                if league.is_empty() {
                    continue;
                }
                if league == "all" || league == "*" {
                    return Vec::new();
                }
                if seen.insert(league.clone()) {
                    leagues.push(league);
                }
            }
            leagues
        })
        .clone()
}

/// Discovery logging enabled (set DISCOVERY_LOGGING=1 to enable)
pub fn discovery_logging_enabled() -> bool {
    static CACHED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("DISCOVERY_LOGGING")
            .map(|v| v == "1" || v.to_lowercase() == "true")
            .unwrap_or(false)
    })
}

/// How many days (including today) to include in discovery.
/// Set DISCOVERY_DAYS_AHEAD=2 to include today + tomorrow.
pub fn discovery_days_ahead() -> u32 {
    static CACHED: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("DISCOVERY_DAYS_AHEAD")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(1)
            .max(1)
            .min(30)
    })
}

/// Whether a league should use Kalshi-first execution ordering.
/// Configure with EXEC_KALSHI_FIRST_LEAGUES (comma-separated, e.g. "ucl,mls").
struct KalshiFirstConfig {
    all: bool,
    leagues: HashSet<String>,
}

fn kalshi_first_config() -> &'static KalshiFirstConfig {
    static CACHED: std::sync::OnceLock<KalshiFirstConfig> = std::sync::OnceLock::new();
    CACHED.get_or_init(|| {
        let raw = std::env::var("EXEC_KALSHI_FIRST_LEAGUES").unwrap_or_else(|_| "all".to_string());
        let mut leagues = HashSet::new();
        let mut all = false;
        for item in raw.split(',') {
            let league = item.trim().to_ascii_lowercase();
            if league.is_empty() {
                continue;
            }
            if league == "all" || league == "*" {
                all = true;
                continue;
            }
            leagues.insert(league);
        }
        KalshiFirstConfig { all, leagues }
    })
}

fn kalshi_first_leagues_for_log(cfg: &KalshiFirstConfig) -> Vec<String> {
    let mut leagues: Vec<String> = if cfg.all {
        vec!["all".to_string()]
    } else {
        cfg.leagues.iter().cloned().collect()
    };
    leagues.sort();
    leagues
}

pub fn log_kalshi_first_leagues() {
    let cfg = kalshi_first_config();
    let leagues = kalshi_first_leagues_for_log(cfg);
    info!("[CONFIG] Kalshi-first leagues: {:?}", leagues);
}

pub fn is_kalshi_first_league(league: &str) -> bool {
    let cfg = kalshi_first_config();
    cfg.all || cfg.leagues.contains(&league.to_ascii_lowercase())
}

/// Whether a league should use simultaneous execution ordering.
/// Configure with EXEC_SIMULTANEOUS_LEAGUES (comma-separated, e.g. "epl,mls").
pub fn is_simultaneous_league(league: &str) -> bool {
    struct SimultaneousConfig {
        all: bool,
        leagues: HashSet<String>,
    }

    static CACHED: std::sync::OnceLock<SimultaneousConfig> = std::sync::OnceLock::new();
    let cfg = CACHED.get_or_init(|| {
        let raw = std::env::var("EXEC_SIMULTANEOUS_LEAGUES").unwrap_or_default();
        let mut leagues = HashSet::new();
        let mut all = false;
        for item in raw.split(',') {
            let league = item.trim().to_ascii_lowercase();
            if league.is_empty() {
                continue;
            }
            if league == "all" || league == "*" {
                all = true;
                continue;
            }
            leagues.insert(league);
        }
        SimultaneousConfig { all, leagues }
    });

    cfg.all || cfg.leagues.contains(&league.to_ascii_lowercase())
}

/// League configuration for market discovery
#[derive(Debug, Clone)]
pub struct LeagueConfig {
    pub league_code: &'static str,
    pub poly_prefix: &'static str,
    pub kalshi_series_game: &'static str,
    pub kalshi_series_game_extra: &'static [&'static str],
    pub kalshi_series_spread: Option<&'static str>,
    pub kalshi_series_total: Option<&'static str>,
    pub kalshi_series_btts: Option<&'static str>,
}

/// Get all supported leagues with their configurations
pub fn get_league_configs() -> Vec<LeagueConfig> {
    vec![
        // Major European leagues (full market types)
        LeagueConfig {
            league_code: "epl",
            poly_prefix: "epl",
            kalshi_series_game: "KXEPLGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXEPLSPREAD"),
            kalshi_series_total: Some("KXEPLTOTAL"),
            kalshi_series_btts: Some("KXEPLBTTS"),
        },
        LeagueConfig {
            league_code: "bundesliga",
            poly_prefix: "bun",
            kalshi_series_game: "KXBUNDESLIGAGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXBUNDESLIGASPREAD"),
            kalshi_series_total: Some("KXBUNDESLIGATOTAL"),
            kalshi_series_btts: Some("KXBUNDESLIGABTTS"),
        },
        LeagueConfig {
            league_code: "laliga",
            poly_prefix: "lal",
            kalshi_series_game: "KXLALIGAGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXLALIGASPREAD"),
            kalshi_series_total: Some("KXLALIGATOTAL"),
            kalshi_series_btts: Some("KXLALIGABTTS"),
        },
        LeagueConfig {
            league_code: "seriea",
            poly_prefix: "sea",
            kalshi_series_game: "KXSERIEAGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXSERIEASPREAD"),
            kalshi_series_total: Some("KXSERIEATOTAL"),
            kalshi_series_btts: Some("KXSERIEABTTS"),
        },
        LeagueConfig {
            league_code: "ligue1",
            poly_prefix: "fl1",
            kalshi_series_game: "KXLIGUE1GAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXLIGUE1SPREAD"),
            kalshi_series_total: Some("KXLIGUE1TOTAL"),
            kalshi_series_btts: Some("KXLIGUE1BTTS"),
        },
        LeagueConfig {
            league_code: "ucl",
            poly_prefix: "ucl",
            kalshi_series_game: "KXUCLGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXUCLSPREAD"),
            kalshi_series_total: Some("KXUCLTOTAL"),
            kalshi_series_btts: Some("KXUCLBTTS"),
        },
        // Secondary European leagues (moneyline only)
        LeagueConfig {
            league_code: "uel",
            poly_prefix: "uel",
            kalshi_series_game: "KXUELGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "eflc",
            poly_prefix: "elc",
            kalshi_series_game: "KXEFLCHAMPIONSHIPGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        // US Sports
        LeagueConfig {
            league_code: "nba",
            poly_prefix: "nba",
            kalshi_series_game: "KXNBAGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXNBASPREAD"),
            kalshi_series_total: Some("KXNBATOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "nfl",
            poly_prefix: "nfl",
            kalshi_series_game: "KXNFLGAME",
            kalshi_series_game_extra: &["KXNFLAFCCHAMP", "KXNFLNFCCHAMP"],
            kalshi_series_spread: Some("KXNFLSPREAD"),
            kalshi_series_total: Some("KXNFLTOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "nhl",
            poly_prefix: "nhl",
            kalshi_series_game: "KXNHLGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXNHLSPREAD"),
            kalshi_series_total: Some("KXNHLTOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "mlb",
            poly_prefix: "mlb",
            kalshi_series_game: "KXMLBGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXMLBSPREAD"),
            kalshi_series_total: Some("KXMLBTOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "mls",
            poly_prefix: "mls",
            kalshi_series_game: "KXMLSGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "ncaaf",
            poly_prefix: "cfb",
            kalshi_series_game: "KXNCAAFGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXNCAAFSPREAD"),
            kalshi_series_total: Some("KXNCAAFTOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "ncaamb",
            poly_prefix: "cbb",
            kalshi_series_game: "KXNCAAMBGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: Some("KXNCAAMBSPREAD"),
            kalshi_series_total: Some("KXNCAAMBTOTAL"),
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "ufc",
            poly_prefix: "ufc",
            kalshi_series_game: "KXUFCFIGHT",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        // 2026-06-11 expansion (see EXPANSION-PROGRESS.md). All start moneyline-only;
        // team mappings seeded in kalshi_team_cache.json from live API title matching.
        LeagueConfig {
            league_code: "wnba",
            poly_prefix: "wnba",
            kalshi_series_game: "KXWNBAGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "kbo",
            poly_prefix: "kbo",
            kalshi_series_game: "KXKBOGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        // FIFA World Cup 2026: soccer-style 3-way (team1/team2/TIE↔draw), Poly prefix "fifwc"
        LeagueConfig {
            league_code: "wc",
            poly_prefix: "fifwc",
            kalshi_series_game: "KXWCGAME",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        // Crypto (15-minute up/down, hot-swapped each window; see discovery::COIN_CONFIGS)
        LeagueConfig {
            league_code: "btc",
            poly_prefix: "btc",
            kalshi_series_game: "KXBTC15M",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "eth",
            poly_prefix: "eth",
            kalshi_series_game: "KXETH15M",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "sol",
            poly_prefix: "sol",
            kalshi_series_game: "KXSOL15M",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "xrp",
            poly_prefix: "xrp",
            kalshi_series_game: "KXXRP15M",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
        LeagueConfig {
            league_code: "doge",
            poly_prefix: "doge",
            kalshi_series_game: "KXDOGE15M",
            kalshi_series_game_extra: &[],
            kalshi_series_spread: None,
            kalshi_series_total: None,
            kalshi_series_btts: None,
        },
    ]
}

/// Get config for a specific league
pub fn get_league_config(league: &str) -> Option<LeagueConfig> {
    get_league_configs()
        .into_iter()
        .find(|c| c.league_code == league || c.poly_prefix == league)
}

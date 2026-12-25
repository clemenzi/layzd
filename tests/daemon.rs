mod common;
#[path = "cases/concurrency.rs"]
mod concurrency;
#[path = "cases/config.rs"]
mod config;
#[path = "cases/cooldown.rs"]
mod cooldown;
#[path = "cases/dependency.rs"]
mod dependency;
#[path = "cases/health.rs"]
mod health;
#[path = "cases/lifecycle.rs"]
mod lifecycle;
#[path = "cases/recovery.rs"]
mod recovery;
#[path = "cases/reload.rs"]
mod reload;
#[path = "cases/shutdown.rs"]
mod shutdown;
#[path = "cases/status.rs"]
mod status;

#[test]
fn fixture_entry() {
    if let Some(mode) = std::env::var_os("LAZYD_FIXTURE") {
        common::fixture::run(mode.to_str().unwrap());
    }
}

#[test]
fn fixture_stop() {
    if std::env::var_os("LAZYD_FIXTURE").is_some() {
        common::fixture::run("stop");
    }
}

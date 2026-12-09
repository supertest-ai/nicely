//! Option parsing for the named commands. The entry point owns legacy dispatch and exit codes.
use std::net::SocketAddr;

use clap::Parser;

use crate::engine::types::SchedMode;
use crate::pool::ChargeRule;

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct ServeOptions {
    #[arg(long, allow_hyphen_values = true)]
    pub pool: Option<f64>,
    #[arg(long, allow_hyphen_values = true)]
    pub reserve: Option<f64>,
    #[arg(long, allow_hyphen_values = true)]
    pub baseline: Option<f64>,
    #[arg(long, allow_hyphen_values = true)]
    pub mem_budget: Option<f64>,
    #[arg(long, allow_hyphen_values = true)]
    pub idle_exit: Option<f64>,
    #[arg(long, allow_hyphen_values = true, hide = true)]
    pub floor: Vec<f64>,
    #[arg(long, value_parser = scheduler)]
    pub sched: Option<SchedMode>,
    #[arg(long, value_parser = charge_rule)]
    pub charge_rule: Option<ChargeRule>,
    #[arg(long)]
    pub feedback: bool,
    #[arg(long)]
    pub status_http: Option<SocketAddr>,
    #[arg(long, requires = "feedback")]
    pub queue_aware_growth: bool,
    /// A supervisor owns this server: it never idle-exits, refuses `SHUTDOWN_IF_IDLE`, and takes
    /// over from an idle unsupervised server at start.
    #[arg(long)]
    pub supervised: bool,
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct ReplayOptions {
    #[arg(long)]
    pub events: bool,
    #[arg(long, value_parser = charge_rule)]
    pub charge_rule: Option<ChargeRule>,
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct RunOptions {
    #[arg(short = 'n')]
    pub n: Option<usize>,
    #[arg(long = "class", allow_hyphen_values = true, default_value = "gate")]
    pub class: String,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct BenchOptions {
    #[arg(long, allow_hyphen_values = true)]
    pub key: String,
    #[arg(long, default_value = "auto")]
    pub widths: String,
    #[arg(long, default_value_t = 3)]
    pub repeat: usize,
    #[arg(long, default_value_t = 0.5)]
    pub knee_eff: f64,
    #[arg(long)]
    pub target_cpus: Option<usize>,
    #[arg(long = "mem", allow_hyphen_values = true)]
    pub mem_fixed: Option<String>,
    #[arg(long, allow_hyphen_values = true)]
    pub mem_per_worker: Option<String>,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

fn scheduler(value: &str) -> Result<SchedMode, &'static str> {
    match value {
        "fifo" => Ok(SchedMode::Fifo),
        "easy" => Ok(SchedMode::Easy),
        "group" => Ok(SchedMode::Group),
        _ => Err("expected fifo, easy, or group"),
    }
}

fn charge_rule(value: &str) -> Result<ChargeRule, &'static str> {
    match value {
        "whole" => Ok(ChargeRule::V0Whole),
        "peak" => Ok(ChargeRule::V1Peak),
        _ => Err("expected whole or peak"),
    }
}

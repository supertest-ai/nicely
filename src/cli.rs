use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

use crate::engine::types::{SchedMode, ShareConfig};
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
    pub mem_budget: Option<f64>,
    #[arg(long, allow_hyphen_values = true)]
    pub idle_exit: Option<f64>,
    #[arg(long)]
    pub alone_grace: Option<u64>,
    #[arg(long, allow_hyphen_values = true, hide = true)]
    pub floor: Vec<f64>,
    #[arg(long, value_parser = scheduler)]
    pub sched: Option<SchedMode>,
    #[arg(long, value_parser = charge_rule)]
    pub charge_rule: Option<ChargeRule>,
    #[arg(long, overrides_with = "no_feedback")]
    pub feedback: bool,
    #[arg(long, overrides_with = "feedback")]
    pub no_feedback: bool,
    #[arg(long)]
    pub status_http: Option<SocketAddr>,
    #[arg(long)]
    pub queue_aware_growth: bool,
    #[arg(long)]
    pub refuse_oversize_vm: bool,
    #[arg(long)]
    pub supervised: bool,
    #[arg(long, value_parser = share)]
    pub share: Vec<ShareConfig>,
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
pub(crate) struct ReplayExportOptions {
    #[arg(long)]
    pub out: std::path::PathBuf,
    pub paths: Vec<std::path::PathBuf>,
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
    #[arg(long = "mem", allow_hyphen_values = true, value_parser = |v: &str| crate::wrapper::size_mb(v).ok_or("expected a memory size"))]
    pub mem_fixed: Option<usize>,
    #[arg(long, allow_hyphen_values = true, value_parser = |v: &str| crate::wrapper::size_mb(v).ok_or("expected a memory size"))]
    pub mem_per_worker: Option<usize>,
    #[arg(long = "class", allow_hyphen_values = true, default_value = "gate")]
    pub class: String,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

impl RunOptions {
    pub fn mem_flag(&self) -> Option<&'static str> {
        match (self.mem_fixed, self.mem_per_worker) {
            (_, Some(_)) => Some("--mem-per-worker"),
            (Some(_), None) => Some("--mem"),
            (None, None) => None,
        }
    }

    pub const ONCE: &[&str] = &["--class", "--mem", "--mem-per-worker"];
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct TopOptions {
    #[arg(long, value_name = "WxH", num_args = 0..=1)]
    pub once: Option<Option<String>>,
}

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
pub(crate) struct ReportOptions {
    pub paths: Vec<PathBuf>,
    #[arg(long)]
    pub since: Option<String>,
    #[arg(long)]
    pub until: Option<String>,
    #[arg(long)]
    pub host: Option<String>,
    #[arg(long, conflicts_with = "csv")]
    pub json: bool,
    #[arg(long, conflicts_with = "json")]
    pub csv: bool,
    #[arg(short = 'h', long = "help")]
    pub help: bool,
}

pub(crate) use crate::bench_cli::BenchOptions;

fn scheduler(value: &str) -> Result<SchedMode, &'static str> {
    match value {
        "fifo" => Ok(SchedMode::Fifo),
        "easy" => Ok(SchedMode::Easy),
        "group" => Ok(SchedMode::Group),
        _ => Err("expected fifo, easy, or group"),
    }
}

fn share(value: &str) -> Result<ShareConfig, &'static str> {
    let bad = "expected NAME:MEM:MAX, such as docker-build:16G:2";
    let [name, mem, max] = value.split(':').collect::<Vec<_>>()[..] else {
        return Err(bad);
    };
    let name_ok = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    match (crate::wrapper::size_mb(mem), max.parse::<usize>()) {
        (Some(mem_mb), Ok(max_running)) if name_ok && mem_mb > 0 && max_running > 0 => {
            Ok(ShareConfig {
                name: name.to_string(),
                mem_mb,
                max_running,
            })
        }
        _ => Err(bad),
    }
}

fn charge_rule(value: &str) -> Result<ChargeRule, &'static str> {
    match value {
        "whole" => Ok(ChargeRule::V0Whole),
        "peak" => Ok(ChargeRule::V1Peak),
        _ => Err("expected whole or peak"),
    }
}

pub(crate) fn check_duplicate_flags<'a, T: clap::CommandFactory>(
    args: &'a [String],
    checked_flags: &[&'static str],
) -> Result<(), (&'static str, &'a str, &'a str)> {
    let cmd = T::command();
    let mut other_value_flags: Vec<String> = Vec::new();
    for opt in cmd.get_arguments() {
        if !opt.get_action().takes_values() {
            continue;
        }
        if let Some(long) = opt.get_long() {
            let full = format!("--{long}");
            if !checked_flags.contains(&full.as_str()) {
                other_value_flags.push(full);
            }
        }
        if let Some(short) = opt.get_short() {
            let full = format!("-{short}");
            if !checked_flags.contains(&full.as_str()) {
                other_value_flags.push(full);
            }
        }
    }

    let mut seen: std::collections::HashMap<&'static str, &'a str> =
        std::collections::HashMap::new();
    let end = args.iter().position(|a| a == "--").unwrap_or(args.len());
    let mut i = 0;
    while i < end {
        let arg = args[i].as_str();
        if let Some((flag_part, val)) = arg.split_once('=') {
            if let Some(&flag) = checked_flags.iter().find(|&&f| f == flag_part) {
                if let Some(&prev) = seen.get(flag) {
                    return Err((flag, prev, val));
                }
                seen.insert(flag, val);
            }
            i += 1;
            continue;
        }
        if let Some(&flag) = checked_flags.iter().find(|&&f| f == arg) {
            if i + 1 < end {
                let val = args[i + 1].as_str();
                if let Some(&prev) = seen.get(flag) {
                    return Err((flag, prev, val));
                }
                seen.insert(flag, val);
                i += 2;
                continue;
            }
        } else if other_value_flags.iter().any(|f| f == arg) && i + 1 < end {
            i += 2;
            continue;
        }
        i += 1;
    }
    Ok(())
}

//! CLI options for `nicely bench`, isolated so integration tests can derive the parser's flag list.
use clap::Parser;

#[derive(Parser)]
#[command(
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true
)]
#[allow(dead_code)]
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
    #[arg(long = "class", allow_hyphen_values = true)]
    pub class: Option<String>,
    #[arg(last = true, required = true)]
    pub command: Vec<String>,
}

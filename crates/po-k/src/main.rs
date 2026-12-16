use anyhow::Result;
use clap::{Parser, Subcommand};
use po_k::cmd;

/// Run Claude Code sessions on any of your machines from one place.
///
/// Without a subcommand this is the client: it connects this box to
/// `po-k serve` and waits for commands.
#[derive(Debug, Parser)]
#[command(version, about, args_conflicts_with_subcommands = true)]
struct Cli {
    #[command(flatten)]
    connect: cmd::connect::Args,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Run the server: dashboard, HTTP API, and what clients connect to.
    Serve(cmd::serve::Args),
    /// Connect this box to a server (the same as no subcommand).
    Connect(cmd::connect::Args),
    /// Stdio MCP server for an agent (Hermes); talks to `po-k serve`.
    Mcp(cmd::mcp::Args),
    /// First-run setup: write config + bearer token file.
    Init(cmd::init::Args),
    /// Show the configuration and whether the server answers.
    Status,
    /// Print the effective config.
    Config(cmd::config_cmd::Args),
    /// Convert v1 Xpo-k profiles into Claude Code plugin directories.
    #[command(name = "export-profile")]
    ExportProfile(cmd::export_profile::Args),
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    match cli.cmd.unwrap_or(Cmd::Connect(cli.connect)) {
        Cmd::Serve(a) => cmd::serve::run(a).await,
        Cmd::Connect(a) => cmd::connect::run(a).await,
        Cmd::Mcp(a) => cmd::mcp::run(a).await,
        Cmd::Init(a) => cmd::init::run(a).await,
        Cmd::Status => cmd::status::run().await,
        Cmd::Config(a) => cmd::config_cmd::run(a).await,
        Cmd::ExportProfile(a) => cmd::export_profile::run(a).await,
    }
}

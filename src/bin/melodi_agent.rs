use clap::Parser;
use melodi_storage_server::agent::{AgentConfig, start_agent_background};
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "melodi_agent",
    version,
    about = "Melodi Storage Agent — Distributed storage node with automatic enrollment"
)]
struct AgentCli {
    /// Optional explicit Node ID (auto-generated from hostname & persisted if omitted)
    #[arg(long, env = "MELODI_NODE_ID", default_value = "")]
    node_id: String,

    /// Central server Control Plane URL (e.g. http://127.0.0.1:9002)
    #[arg(long, env = "MELODI_CENTRAL_URL", default_value = "http://127.0.0.1:9002")]
    central: String,

    /// Private Infrastructure API Key for automatic node enrollment (mld_infra_...)
    #[arg(long, env = "MELODI_INFRA_API_KEY")]
    api_key: Option<String>,

    /// Legacy shared cluster token (optional if --api-key is used)
    #[arg(long, env = "MELODI_CLUSTER_TOKEN", default_value = "")]
    token: String,

    /// Local bind address for this agent's internal storage API
    #[arg(long, env = "MELODI_AGENT_BIND", default_value = "0.0.0.0:9100")]
    bind: String,

    /// Advertised URL reachable by the central server and peer agents (auto-detected if omitted)
    #[arg(long, env = "MELODI_AGENT_ADVERTISE")]
    advertise_url: Option<String>,

    /// Data directory where this agent stores object shards and node identity
    #[arg(long, env = "MELODI_AGENT_DATA_DIR", default_value = "./agent-data")]
    data_dir: PathBuf,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = AgentCli::parse();
    let bind_addr: SocketAddr = cli
        .bind
        .parse()
        .unwrap_or_else(|e| panic!("Invalid bind address '{}': {e}", cli.bind));

    let auth_mode = if cli.api_key.is_some() {
        "Infra API Key (Auto-Enroll)"
    } else {
        "Cluster Token"
    };

    let cfg = AgentConfig {
        node_id: cli.node_id,
        central_url: cli.central.clone(),
        api_key: cli.api_key,
        cluster_token: cli.token,
        bind_addr,
        advertise_url: cli.advertise_url,
        data_dir: cli.data_dir.clone(),
    };

    let (bound, effective_node_id) = start_agent_background(cfg)
        .await
        .unwrap_or_else(|e| panic!("Failed to start melodi_agent: {e}"));

    println!(
        "\n\
         ╔══════════════════════════════════════════════════════════════╗\n\
         ║                    MELODI STORAGE AGENT                      ║\n\
         ╠══════════════════════════════════════════════════════════════╣\n\
         ║  Node ID:      {:<45} ║\n\
         ║  Auth Mode:    {:<45} ║\n\
         ║  Listen Addr:  http://{bound:<38} ║\n\
         ║  Central URL:  {:<45} ║\n\
         ║  Data Dir:     {:<45} ║\n\
         ║  Version:      {:<45} ║\n\
         ╚══════════════════════════════════════════════════════════════╝\n",
        effective_node_id,
        auth_mode,
        cli.central,
        cli.data_dir.display().to_string(),
        env!("CARGO_PKG_VERSION"),
    );

    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("Melodi Agent '{}' shutting down cleanly.", effective_node_id);
}

use clap::Parser;
use melodi_storage_server::agent::{AgentConfig, start_agent_background};
use melodi_storage_server::cluster::build_control_router;
use melodi_storage_server::config::{Cli, ServerConfig};
use melodi_storage_server::console::build_console_router;
use melodi_storage_server::init_app_state;
use melodi_storage_server::s3::build_s3_router;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let config = match ServerConfig::load_from_cli(cli) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Configuration error: {e}");
            std::process::exit(1);
        }
    };

    let state = match init_app_state(config.clone()).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to initialize central server: {e}");
            std::process::exit(1);
        }
    };

    let s3_listener = TcpListener::bind(config.address)
        .await
        .unwrap_or_else(|e| panic!("Failed to bind S3 API on {}: {e}", config.address));
    let console_listener = TcpListener::bind(config.console_address)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "Failed to bind Console on {}: {e}",
                config.console_address
            )
        });
    let control_listener = TcpListener::bind(config.control_address)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "Failed to bind Control Plane on {}: {e}",
                config.control_address
            )
        });

    let s3_addr = s3_listener.local_addr().unwrap();
    let console_addr = console_listener.local_addr().unwrap();
    let control_addr = control_listener.local_addr().unwrap();

    let s3_app = build_s3_router(state.clone());
    let console_app = build_console_router(state.clone());
    let control_app = build_control_router(state);

    // Start Control Plane first so embedded/external agents can register immediately
    let control_task = tokio::spawn(async move {
        if let Err(e) = axum::serve(control_listener, control_app)
            .with_graceful_shutdown(shutdown_signal())
            .await
        {
            tracing::error!("Control Plane error: {e}");
        }
    });

    let mut local_agent_info = "disabled (connect melodi_agent)".to_string();
    if config.with_local_agent {
        let agent_cfg = AgentConfig {
            node_id: "local-node-1".to_string(),
            central_url: format!("http://127.0.0.1:{}", control_addr.port()),
            api_key: None,
            cluster_token: config.cluster_token.clone(),
            bind_addr: config.local_agent_address,
            advertise_url: None,
            data_dir: config.data_dir.join("agent-local"),
        };
        match start_agent_background(agent_cfg).await {
            Ok((addr, nid)) => local_agent_info = format!("{nid} @ http://{addr}"),
            Err(e) => tracing::error!("Failed to start embedded local agent: {e}"),
        }
    }

    println!(
        "\n\
         ╔══════════════════════════════════════════════════════════════╗\n\
         ║          MELODI STORAGE SERVER — CENTRAL (S3 CLUSTER)        ║\n\
         ╠══════════════════════════════════════════════════════════════╣\n\
         ║  S3 API:         http://{s3_addr:<36} ║\n\
         ║  Web Console:    http://{console_addr:<36} ║\n\
         ║  Control Plane:  http://{control_addr:<36} ║\n\
         ║  Local Agent:    {:<43} ║\n\
         ║  Region:         {:<43} ║\n\
         ║  Data Dir:       {:<43} ║\n\
         ║  Root User:      {:<43} ║\n\
         ╚══════════════════════════════════════════════════════════════╝\n",
        truncate_str(&local_agent_info, 43),
        config.region,
        truncate_str(&config.data_dir.display().to_string(), 43),
        config.root_user,
    );

    let s3_server = axum::serve(s3_listener, s3_app).with_graceful_shutdown(shutdown_signal());
    let console_server =
        axum::serve(console_listener, console_app).with_graceful_shutdown(shutdown_signal());

    tokio::select! {
        res = s3_server => {
            if let Err(e) = res {
                tracing::error!("S3 server error: {e}");
            }
        }
        res = console_server => {
            if let Err(e) = res {
                tracing::error!("Console server error: {e}");
            }
        }
        _ = control_task => {}
    }

    tracing::info!("Melodi Storage Server shut down cleanly.");
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

fn truncate_str(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("...{}", &s[s.len() - (max - 3)..])
    }
}

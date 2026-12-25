use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(
    name = "melodi_storage_server",
    version,
    about = "Melodi Storage Server — MinIO-inspired S3-compatible object storage in Rust"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Start the S3 object storage server and embedded web console
    Server {
        /// Data directory for storing buckets, objects, and .melodi.sys metadata
        #[arg(value_name = "DATA_DIR")]
        data_dir: Option<PathBuf>,

        /// Path to optional TOML configuration file
        #[arg(short, long, env = "MELODI_CONFIG")]
        config: Option<PathBuf>,

        /// S3 API bind address (default: 0.0.0.0:9000)
        #[arg(long, env = "MELODI_ADDRESS")]
        address: Option<String>,

        /// Web Console bind address (default: 0.0.0.0:9001)
        #[arg(long, env = "MELODI_CONSOLE_ADDRESS")]
        console_address: Option<String>,

        /// Internal Control Plane bind address for agents (default: 0.0.0.0:9002)
        #[arg(long, env = "MELODI_CONTROL_ADDRESS")]
        control_address: Option<String>,

        /// Shared secret token for Central <-> Agent authentication
        #[arg(long, env = "MELODI_CLUSTER_TOKEN")]
        cluster_token: Option<String>,

        /// Also start an embedded local storage agent (ideal for single-server setup ready for scale)
        #[arg(long, env = "MELODI_WITH_LOCAL_AGENT", default_value_t = false)]
        with_local_agent: bool,

        /// Bind address for the embedded local agent (default: 127.0.0.1:9100)
        #[arg(long, env = "MELODI_LOCAL_AGENT_ADDRESS")]
        local_agent_address: Option<String>,

        /// S3 region name (default: us-east-1)
        #[arg(long, env = "MELODI_REGION")]
        region: Option<String>,

        /// Root administrator access key (default: melodiadmin)
        #[arg(long, env = "MELODI_ROOT_USER")]
        root_user: Option<String>,

        /// Root administrator secret key (default: melodiadmin)
        #[arg(long, env = "MELODI_ROOT_PASSWORD")]
        root_password: Option<String>,

        /// Base domain for virtual-host-style S3 requests
        #[arg(long, env = "MELODI_DOMAIN")]
        domain: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FileConfig {
    pub data_dir: Option<PathBuf>,
    pub address: Option<String>,
    pub console_address: Option<String>,
    pub control_address: Option<String>,
    pub cluster_token: Option<String>,
    pub with_local_agent: Option<bool>,
    pub local_agent_address: Option<String>,
    pub region: Option<String>,
    pub root_user: Option<String>,
    pub root_password: Option<String>,
    pub domain: Option<String>,
    pub jwt_secret: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub address: SocketAddr,
    pub console_address: SocketAddr,
    pub control_address: SocketAddr,
    pub cluster_token: String,
    pub with_local_agent: bool,
    pub local_agent_address: SocketAddr,
    pub region: String,
    pub root_user: String,
    pub root_password: String,
    pub domain: Option<String>,
    pub jwt_secret: String,
}

impl ServerConfig {
    pub fn load_from_cli(cli: Cli) -> Result<Self, String> {
        let (
            data_dir_arg,
            config_path,
            addr_arg,
            console_arg,
            control_arg,
            cluster_token_arg,
            with_local_agent_arg,
            local_agent_addr_arg,
            region_arg,
            user_arg,
            pass_arg,
            domain_arg,
        ) = match cli.command {
            Some(Commands::Server {
                data_dir,
                config,
                address,
                console_address,
                control_address,
                cluster_token,
                with_local_agent,
                local_agent_address,
                region,
                root_user,
                root_password,
                domain,
            }) => (
                data_dir,
                config,
                address,
                console_address,
                control_address,
                cluster_token,
                Some(with_local_agent),
                local_agent_address,
                region,
                root_user,
                root_password,
                domain,
            ),
            None => (
                std::env::var("MELODI_DATA_DIR").ok().map(PathBuf::from),
                std::env::var("MELODI_CONFIG").ok().map(PathBuf::from),
                std::env::var("MELODI_ADDRESS").ok(),
                std::env::var("MELODI_CONSOLE_ADDRESS").ok(),
                std::env::var("MELODI_CONTROL_ADDRESS").ok(),
                std::env::var("MELODI_CLUSTER_TOKEN").ok(),
                std::env::var("MELODI_WITH_LOCAL_AGENT")
                    .ok()
                    .map(|v| v == "1" || v.eq_ignore_ascii_case("true")),
                std::env::var("MELODI_LOCAL_AGENT_ADDRESS").ok(),
                std::env::var("MELODI_REGION").ok(),
                std::env::var("MELODI_ROOT_USER").ok(),
                std::env::var("MELODI_ROOT_PASSWORD").ok(),
                std::env::var("MELODI_DOMAIN").ok(),
            ),
        };

        let file_cfg = if let Some(path) = config_path {
            Self::read_toml(&path)?
        } else {
            FileConfig::default()
        };

        let data_dir = data_dir_arg
            .or_else(|| std::env::var("MELODI_DATA_DIR").ok().map(PathBuf::from))
            .or(file_cfg.data_dir)
            .unwrap_or_else(|| PathBuf::from("./data"));

        let address_str = addr_arg
            .or(file_cfg.address)
            .unwrap_or_else(|| "0.0.0.0:9000".to_string());
        let address: SocketAddr = address_str
            .parse()
            .map_err(|e| format!("Invalid S3 bind address '{address_str}': {e}"))?;

        let console_str = console_arg
            .or(file_cfg.console_address)
            .unwrap_or_else(|| "0.0.0.0:9001".to_string());
        let console_address: SocketAddr = console_str
            .parse()
            .map_err(|e| format!("Invalid Console bind address '{console_str}': {e}"))?;

        let control_str = control_arg
            .or(file_cfg.control_address)
            .unwrap_or_else(|| "0.0.0.0:9002".to_string());
        let control_address: SocketAddr = control_str
            .parse()
            .map_err(|e| format!("Invalid Control Plane bind address '{control_str}': {e}"))?;

        let cluster_token = cluster_token_arg
            .or(file_cfg.cluster_token)
            .unwrap_or_else(|| "melodi-cluster-secret".to_string());

        let with_local_agent = with_local_agent_arg
            .filter(|&v| v)
            .or(file_cfg.with_local_agent)
            .unwrap_or(false);

        let local_agent_str = local_agent_addr_arg
            .or(file_cfg.local_agent_address)
            .unwrap_or_else(|| "127.0.0.1:9100".to_string());
        let local_agent_address: SocketAddr = local_agent_str
            .parse()
            .map_err(|e| format!("Invalid local agent address '{local_agent_str}': {e}"))?;

        let region = region_arg
            .or(file_cfg.region)
            .unwrap_or_else(|| "us-east-1".to_string());

        let root_user = user_arg
            .or(file_cfg.root_user)
            .unwrap_or_else(|| "melodiadmin".to_string());

        let root_password = pass_arg
            .or(file_cfg.root_password)
            .unwrap_or_else(|| "melodiadmin".to_string());

        let domain = domain_arg.or(file_cfg.domain).filter(|d| !d.is_empty());

        let jwt_secret = std::env::var("MELODI_JWT_SECRET")
            .ok()
            .or(file_cfg.jwt_secret)
            .unwrap_or_else(|| {
                use rand::RngCore;
                let mut buf = [0u8; 32];
                rand::thread_rng().fill_bytes(&mut buf);
                hex::encode(buf)
            });

        Ok(Self {
            data_dir,
            address,
            console_address,
            control_address,
            cluster_token,
            with_local_agent,
            local_agent_address,
            region,
            root_user,
            root_password,
            domain,
            jwt_secret,
        })
    }

    fn read_toml(path: &Path) -> Result<FileConfig, String> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("Failed to read config file {}: {e}", path.display()))?;
        toml::from_str(&raw)
            .map_err(|e| format!("Failed to parse TOML config {}: {e}", path.display()))
    }

    pub fn for_testing(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            address: "127.0.0.1:0".parse().unwrap(),
            console_address: "127.0.0.1:0".parse().unwrap(),
            control_address: "127.0.0.1:0".parse().unwrap(),
            cluster_token: "test-cluster-token".to_string(),
            with_local_agent: false,
            local_agent_address: "127.0.0.1:0".parse().unwrap(),
            region: "us-east-1".to_string(),
            root_user: "melodiadmin".to_string(),
            root_password: "melodiadmin".to_string(),
            domain: None,
            jwt_secret: "test-jwt-secret-key-for-melodi-storage-server".to_string(),
        }
    }
}

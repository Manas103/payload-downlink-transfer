use anyhow::Result;
use payload_downlink_transfer::{genfile, receiver, s3upload, sender, throughput};
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "payload-downlink", about = "Chunked, resumable, checksummed payload downlink over TCP")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the ground-network ingest receiver.
    Recv {
        #[arg(long, default_value = "0.0.0.0:9330")]
        listen: String,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        s3_endpoint: Option<String>,
        #[arg(long)]
        s3_bucket: Option<String>,
        #[arg(long, default_value = "minioadmin")]
        s3_access_key: String,
        #[arg(long, default_value = "minioadmin")]
        s3_secret_key: String,
    },
    /// Run the ground-site sender for one contact.
    Send {
        #[arg(long)]
        addr: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        contact_id: String,
        #[arg(long, default_value_t = 4 * 1024 * 1024)]
        chunk_size: u32,
        /// Deliberately sever the connection after this many newly-sent
        /// chunks in the first attempt, then reconnect and resume.
        #[arg(long)]
        drop_after_chunks: Option<u64>,
        #[arg(long, default_value_t = 20)]
        max_attempts: u32,
    },
    /// Generate a deterministic synthetic payload file.
    Genfile {
        #[arg(long)]
        path: PathBuf,
        #[arg(long)]
        size_mb: u64,
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Raw byte-pump server for network-path throughput measurement.
    ThroughputServer {
        #[arg(long, default_value = "0.0.0.0:9331")]
        addr: String,
    },
    /// Raw byte-pump client: N parallel streams for a fixed duration.
    ThroughputClient {
        #[arg(long)]
        addr: String,
        #[arg(long, default_value_t = 20)]
        duration_secs: u64,
        #[arg(long, default_value_t = 1)]
        streams: usize,
    },
    /// Print the SHA-256 of a file (utility, e.g. for scripting checks).
    HashFile {
        #[arg(long)]
        path: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()))
        .init();
    let cli = Cli::parse();
    match cli.cmd {
        Command::Recv {
            listen,
            data_dir,
            s3_endpoint,
            s3_bucket,
            s3_access_key,
            s3_secret_key,
        } => {
            let s3 = match (s3_endpoint, s3_bucket) {
                (Some(endpoint), Some(bucket)) => {
                    let target = s3upload::S3Target {
                        endpoint,
                        bucket,
                        access_key: s3_access_key,
                        secret_key: s3_secret_key,
                    };
                    s3upload::ensure_bucket(&target).await?;
                    Some(target)
                }
                _ => None,
            };
            receiver::run_server(receiver::ReceiverConfig {
                listen_addr: listen,
                data_dir,
                s3,
            })
            .await
        }
        Command::Send {
            addr,
            file,
            contact_id,
            chunk_size,
            drop_after_chunks,
            max_attempts,
        } => {
            let outcome = sender::send_contact(sender::SendConfig {
                addr: &addr,
                file: &file,
                contact_id: contact_id.clone(),
                chunk_size,
                drop_after_chunks,
                max_attempts,
            })
            .await?;
            println!(
                "contact={contact_id} ok={} attempts={} drops_injected={} message={}",
                outcome.result.ok, outcome.attempts, outcome.drops_injected, outcome.result.message
            );
            if !outcome.result.ok {
                std::process::exit(1);
            }
            Ok(())
        }
        Command::Genfile { path, size_mb, seed } => {
            genfile::generate(&path, size_mb * 1024 * 1024, seed)?;
            println!("generated {} ({} MiB, seed={seed})", path.display(), size_mb);
            Ok(())
        }
        Command::ThroughputServer { addr } => throughput::run_server(&addr).await,
        Command::ThroughputClient {
            addr,
            duration_secs,
            streams,
        } => {
            let results = throughput::run_client(&addr, duration_secs, streams).await?;
            let total: u64 = results.iter().map(|r| r.bytes_sent).sum();
            let mbps = (total as f64 * 8.0) / (duration_secs as f64) / 1e6;
            for (i, r) in results.iter().enumerate() {
                let stream_mbps = (r.bytes_sent as f64 * 8.0) / (duration_secs as f64) / 1e6;
                println!("stream[{i}] bytes={} mbps={stream_mbps:.2}", r.bytes_sent);
            }
            println!("aggregate bytes={total} duration_secs={duration_secs} mbps={mbps:.2}");
            Ok(())
        }
        Command::HashFile { path } => {
            let hash = sender::hash_file_cached(&path).await?;
            let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
            println!("{hex}  {}", path.display());
            Ok(())
        }
    }
}

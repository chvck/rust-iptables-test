use couchbase::authenticator::{Authenticator, PasswordAuthenticator};
use couchbase::cluster::Cluster;
use couchbase::options::cluster_options::{ClusterOptions, KvOptions, TlsOptions};
use log::{error, LevelFilter};
use shellfn::shell;
use std::env;
use std::error::Error;
use std::io::Write;
use std::ops::Add;
use std::time::{Duration, Instant};
use tokio::time::sleep;

#[tokio::main]
async fn main() {
    init_logger();

    let opts = ClusterOptions::new(Authenticator::PasswordAuthenticator(
        PasswordAuthenticator::new("Administrator".to_string(), "password".to_string()),
    ))
    .kv_options(KvOptions::new().num_connections(1))
    .tls_options(TlsOptions::new().danger_accept_invalid_certs(true));

    let cluster = Cluster::connect("couchbases://192.168.107.128", opts)
        .await
        .unwrap();

    let col = cluster.bucket("default").default_collection();

    let now = Instant::now();
    let mut is_rejecting = false;
    let deadline_to_start_rejecting = now.add(Duration::from_secs(5));
    let deadline_to_end_rejecting = now.add(Duration::from_secs(65));
    let deadline_to_stop = now.add(Duration::from_secs(75));

    let mut total_ops = 0;
    let mut total_failed_ops = 0;
    let mut failed_during_reject = 0;
    let mut failed_after_reject = 0;

    loop {
        total_ops += 1;
        match col
            .upsert(uuid::Uuid::new_v4().to_string(), "test", None)
            .await
        {
            Ok(_) => {}
            Err(e) => {
                total_failed_ops += 1;
                if is_rejecting {
                    failed_during_reject += 1;
                } else if now >= deadline_to_start_rejecting {
                    failed_after_reject += 1;
                }

                error!("{}", e)
            }
        }

        sleep(Duration::from_secs(1)).await;

        let now = Instant::now();
        if now >= deadline_to_start_rejecting && now < deadline_to_end_rejecting && !is_rejecting {
            is_rejecting = true;
            println!("Triggering rejections");
            reject().unwrap();
        }

        if now >= deadline_to_end_rejecting && is_rejecting {
            is_rejecting = false;

            println!("No longer triggering rejections");
            accept().unwrap();
        }

        if now >= deadline_to_stop {
            break;
        }
    }

    println!(
        "Total ops: {total_ops}, total errored: {total_failed_ops}, errored during reject: {failed_during_reject}, errored after reject: {failed_after_reject}"
    );
}

#[shell]
fn reject() -> Result<(), Box<dyn Error>> {
    "iptables -I OUTPUT 1 -p tcp --dport 11207 -j REJECT --reject-with tcp-reset"
}

#[shell]
fn accept() -> Result<(), Box<dyn Error>> {
    "iptables -D OUTPUT -p tcp --dport 11207 -j REJECT --reject-with tcp-reset"
}

fn init_logger() {
    env_logger::Builder::new()
        .format(|buf, record| {
            writeln!(
                buf,
                "{}:{} {} [{}] - {}",
                record.file().unwrap_or("unknown"),
                record.line().unwrap_or(0),
                chrono::Local::now().format("%Y-%m-%dT%H:%M:%S%.3f"),
                record.level(),
                record.args()
            )
        })
        .filter(Some("rustls"), LevelFilter::Warn)
        .filter_level(
            env::var("RUST_LOG")
                .unwrap_or("TRACE".to_string())
                .parse()
                .unwrap(),
        )
        .init();
}

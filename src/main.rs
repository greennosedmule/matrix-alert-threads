use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use matrix_alert_threads::config::{self, Config};
use matrix_alert_threads::irm::{self, Irm};
use matrix_alert_threads::matrix::{Matrix, MatrixError};
use matrix_alert_threads::reconcile::{self, Alertmanager};
use matrix_alert_threads::store::Store;
use matrix_alert_threads::webhook::{self, App};
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Closed episodes and their send records are kept this long, which is far
/// longer than any late duplicate of a notification can arrive.
const KEEP_CLOSED: Duration = Duration::from_secs(30 * 86_400);

/// Posts Alertmanager notifications into a Matrix room, one thread per
/// alert-group episode.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Path of the TOML config file. Tokens come from the environment, not
    /// from this file.
    #[arg(long, short, default_value = "config.toml")]
    config: PathBuf,
    /// Log level: error, warn, info, debug or trace.
    #[arg(long, default_value = "info")]
    log_level: tracing::Level,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    // The chosen level applies to this crate only. Dependencies stay at info
    // or quieter: at debug and trace the HTTP stack logs raw request bytes,
    // which include the Authorization header.
    let others = args.log_level.min(tracing::Level::INFO);
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            Targets::new()
                .with_default(others)
                .with_target("matrix_alert_threads", args.log_level),
        )
        .init();
    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&args.config)?;
    let webhook_token = config::secret(config::WEBHOOK_TOKEN_VAR)?;
    let matrix_token = config::secret(config::MATRIX_TOKEN_VAR)?;

    let store = Store::open(&config.database)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let pruned = store
        .prune(now.saturating_sub(KEEP_CLOSED).as_secs() as i64)
        .await?;
    if pruned > 0 {
        tracing::info!(rows = pruned, "pruned old episodes and send records");
    }

    let matrix = Matrix::new(
        &config.matrix.homeserver,
        matrix_token,
        config.matrix.user_id.clone(),
    )?;
    // Every room is checked before the first alert, so a room the bot was
    // never invited to, or an encrypted one, stops the start instead of
    // losing an alert later.
    let mut bot = None;
    for room in config.rooms() {
        let user = prepare(&matrix, room).await?;
        tracing::info!(%user, %room, "Matrix room ready");
        bot = Some(user);
    }
    let presence = match bot {
        Some(user) if config.matrix.presence => {
            tracing::info!(%user, "presence enabled");
            let task = tokio::spawn(keep_online(matrix.clone(), user.clone()));
            Some((matrix.clone(), user, task))
        }
        _ => None,
    };

    let app = Arc::new(
        App::new(
            store,
            matrix,
            config.matrix.room.clone(),
            webhook_token,
            config.messages,
        )
        .with_routes(config.routes.clone()),
    );
    webhook::refresh_open_gauge(&app).await;

    if let Some(am_config) = config.alertmanager.clone() {
        let token = config::optional_secret(config::ALERTMANAGER_TOKEN_VAR)?;
        let am = Alertmanager::new(&am_config.url, token)?;
        tracing::info!(url = %am_config.url, receivers = ?am_config.receivers, "reconcile enabled");
        tokio::spawn(reconcile::run(app.clone(), am, am_config));
    }
    if let Some(irm_config) = config.irm.clone() {
        let token = config::secret(config::IRM_TOKEN_VAR)?;
        let client = Irm::new(&irm_config.oncall_url, &irm_config.grafana_url, token)?;
        tracing::info!(
            integrations = ?irm_config.integrations,
            incidents = irm_config.incidents,
            "IRM relay enabled"
        );
        tokio::spawn(irm::run(app.clone(), client, irm_config));
    }
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(listen = %config.listen, path = webhook::WEBHOOK_PATH, "listening");
    axum::serve(listener, webhook::router(app))
        .with_graceful_shutdown(shutdown())
        .await?;
    if let Some((matrix, user, task)) = presence {
        // Stop the heartbeat first, so it cannot say "online" after this.
        task.abort();
        let offline = matrix.set_presence(&user, false);
        match tokio::time::timeout(PRESENCE_GOODBYE, offline).await {
            Ok(Ok(())) => {}
            // Not worth failing a shutdown over: the homeserver drops the
            // bot to offline by itself a minute or two later.
            Ok(Err(e)) => tracing::debug!(error = %e, "could not set presence to offline"),
            Err(_) => tracing::debug!("setting presence to offline timed out"),
        }
    }
    Ok(())
}

/// A homeserver keeps a user who does not sync online for about a minute
/// after being told (Synapse 1.165 held it between 60 and 90 seconds), so
/// this must stay well under that.
const PRESENCE_INTERVAL: Duration = Duration::from_secs(30);
/// How long a shutdown waits to say "offline".
const PRESENCE_GOODBYE: Duration = Duration::from_secs(3);

/// Repeats "online" for as long as the process runs, so the room shows
/// whether the bot is there. A failure only costs the green dot, so it is
/// logged when it starts and when it ends, not on every beat.
async fn keep_online(matrix: Matrix, user: String) {
    let mut failing = false;
    let mut tick = tokio::time::interval(PRESENCE_INTERVAL);
    loop {
        tick.tick().await;
        match matrix.set_presence(&user, true).await {
            Ok(()) if failing => {
                failing = false;
                tracing::info!("presence is being accepted again");
            }
            Ok(()) => {}
            Err(e) if !failing => {
                failing = true;
                tracing::warn!(error = %e, "could not set presence; will keep trying");
            }
            Err(_) => {}
        }
    }
}

/// How often, and how far apart, the room check is retried when the
/// homeserver cannot be reached at all.
const STARTUP_RETRIES: u32 = 15;
const STARTUP_RETRY_DELAY: Duration = Duration::from_secs(2);

/// Checks a room, waiting out a network that is not ready. Under a
/// Kubernetes network policy a new pod's first connections are refused for
/// a moment, and exiting on that would restart the pod on every rollout. An
/// answer from the homeserver, good or bad, is final: only a failure to
/// connect is retried.
async fn prepare(matrix: &Matrix, room: &str) -> Result<String, MatrixError> {
    let mut left = STARTUP_RETRIES;
    loop {
        match matrix.prepare(room).await {
            Err(MatrixError::Transport(e)) if left > 0 => {
                left -= 1;
                tracing::debug!(error = %e, "homeserver not reachable yet; retrying");
                tokio::time::sleep(STARTUP_RETRY_DELAY).await;
            }
            other => return other,
        }
    }
}

/// Finishes requests in flight on SIGTERM or Ctrl-C, so a notification being
/// handled during a rollout is answered rather than cut off.
async fn shutdown() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    tracing::info!("shutting down");
}

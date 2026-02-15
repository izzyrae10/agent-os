use anyhow::{Context, Result, anyhow};
use protocol::Event;
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    sync::mpsc,
};

pub struct ModelManager {
    cfg: Option<ModelConfig>,
    child: Option<Child>,
}

#[derive(Clone)]
pub struct ModelConfig {
    pub server_path: PathBuf,
    pub model_path: PathBuf,
    pub host: String,
    pub port: u16,
    pub extra_args: Vec<String>,
}

impl ModelManager {
    pub fn from_env() -> Self {
        let cfg = ModelConfig::from_env();
        Self { cfg, child: None }
    }

    pub fn base_url(&self) -> Option<String> {
        self.cfg
            .as_ref()
            .map(|c| format!("http://{}:{}", c.host, c.port))
    }

    pub async fn ensure_running(&mut self, events_tx: mpsc::Sender<Event>) -> Result<()> {
        let cfg = self
            .cfg
            .as_ref()
            .ok_or_else(|| anyhow!("LLAMA_SERVER_PATH / LLAMA_MODEL_PATH not set"))?
            .clone();

        // If we have a child, check if it's still alive.
        if let Some(child) = &mut self.child {
            if let Ok(Some(status)) = child.try_wait() {
                let _ = events_tx
                    .send(Event::Log {
                        level: 2,
                        message: format!("llama-server exited: {status}. Restarting..."),
                    })
                    .await;
                self.child = None;
            }
        }

        if self.child.is_some() {
            return Ok(());
        }

        let _ = events_tx
            .send(Event::Log {
                level: 0,
                message: "Starting llama-server...".to_string(),
            })
            .await;

        let mut cmd = Command::new(&cfg.server_path);
        cmd.arg("--model")
            .arg(&cfg.model_path)
            .arg("--host")
            .arg(&cfg.host)
            .arg("--port")
            .arg(cfg.port.to_string());

        // Inject safe defaults for the skeleton — only if the user didn't
        // already specify them via LLAMA_SERVER_ARGS.
        let defaults: &[(&str, &str)] = &[
            ("--parallel", "1"),    // one client = all KV cache for that request
            ("--ctx-size", "2048"), // safe default; user can raise via env
            ("--n-predict", "512"), // bound generation length as a safety limit
        ];
        for (flag, value) in defaults {
            if !cfg.extra_args.iter().any(|a| a == flag) {
                cmd.arg(flag).arg(value);
            }
        }

        for a in &cfg.extra_args {
            cmd.arg(a);
        }

        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        let _ = events_tx
            .send(Event::Log {
                level: 0,
                message: format!(
                    "Spawning: {:?} --model {:?} --host {} --port {} {}",
                    cfg.server_path,
                    cfg.model_path,
                    cfg.host,
                    cfg.port,
                    cfg.extra_args.join(" "),
                ),
            })
            .await;

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn llama-server at {:?}", cfg.server_path))?;

        // Pipe stdout/stderr into UI logs (super useful for ownership/debugging).
        if let Some(stdout) = child.stdout.take() {
            let tx = events_tx.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let _ = tx
                        .send(Event::Log {
                            level: 0,
                            message: format!("[llama-server] {line}"),
                        })
                        .await;
                }
            });
        }
        if let Some(stderr) = child.stderr.take() {
            let tx = events_tx.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let _ = tx
                        .send(Event::Log {
                            level: 2,
                            message: format!("[llama-server] {line}"),
                        })
                        .await;
                }
            });
        }

        self.child = Some(child);

        // Wait until the port is listening (no endpoint assumptions).
        wait_listening(&cfg.host, cfg.port).await?;

        let _ = events_tx
            .send(Event::Log {
                level: 1,
                message: format!("llama-server ready at {}:{}", cfg.host, cfg.port),
            })
            .await;

        Ok(())
    }

    pub async fn shutdown(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
        }
    }
}

impl ModelConfig {
    pub fn from_env() -> Option<Self> {
        let server_path = std::env::var("LLAMA_SERVER_PATH").ok()?;
        let model_path = std::env::var("LLAMA_MODEL_PATH").ok()?;

        let host = std::env::var("LLAMA_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = std::env::var("LLAMA_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(8080);

        let extra_args = std::env::var("LLAMA_SERVER_ARGS")
            .ok()
            .map(|s| s.split_whitespace().map(|x| x.to_string()).collect())
            .unwrap_or_else(Vec::new);

        Some(Self {
            server_path: PathBuf::from(server_path),
            model_path: PathBuf::from(model_path),
            host,
            port,
            extra_args,
        })
    }
}

async fn wait_listening(host: &str, port: u16) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        if TcpStream::connect((host, port)).await.is_ok() {
            return Ok(());
        }
        if tokio::time::Instant::now() > deadline {
            return Err(anyhow!("llama-server did not open port in time"));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

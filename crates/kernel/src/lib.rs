mod model;

use anyhow::Result;
use futures::future::{FutureExt, Shared};
use futures_util::StreamExt;
use model::ModelManager;
use protocol::Event;
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{Mutex, mpsc, oneshot};

#[derive(Clone)]
pub struct Kernel {
    inner: Arc<Inner>,
}

struct Inner {
    next_task_id: AtomicU64,
    tasks: Mutex<HashMap<u64, oneshot::Sender<()>>>,
    model: Mutex<ModelManager>,
}

impl Kernel {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                next_task_id: AtomicU64::new(1),
                tasks: Mutex::new(HashMap::new()),
                model: Mutex::new(ModelManager::from_env()),
            }),
        }
    }

    pub async fn run_task(&self, prompt: String, events_tx: mpsc::Sender<Event>) -> u64 {
        let task_id = self.inner.next_task_id.fetch_add(1, Ordering::Relaxed);

        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
        {
            let mut tasks = self.inner.tasks.lock().await;
            tasks.insert(task_id, cancel_tx);
        }

        let _ = events_tx.send(Event::TaskStarted { task_id }).await;
        let _ = events_tx
            .send(Event::Log {
                level: 1,
                message: format!("Task {task_id} started"),
            })
            .await;

        let inner = self.inner.clone();

        tokio::spawn(async move {
            let cancel = cancel_rx.map(|_| ()).boxed().shared();

            let result = async {
                let base_url = {
                    let mut mgr = inner.model.lock().await;
                    mgr.ensure_running(events_tx.clone()).await?;
                    mgr.base_url()
                        .ok_or_else(|| anyhow::anyhow!("model manager not configured"))?
                };

                stream_llama_server(base_url, prompt, task_id, cancel, events_tx.clone()).await?;

                Ok::<(), anyhow::Error>(())
            }
            .await;

            if let Err(e) = result {
                let _ = events_tx
                    .send(Event::Error {
                        message: format!("Task {task_id} error: {e}"),
                    })
                    .await;
            }

            let _ = events_tx.send(Event::TaskFinished { task_id }).await;

            let mut tasks = inner.tasks.lock().await;
            tasks.remove(&task_id);
        });

        task_id
    }

    pub async fn cancel_task(&self, task_id: u64, events_tx: mpsc::Sender<Event>) -> bool {
        let cancel_sender = {
            let mut tasks = self.inner.tasks.lock().await;
            tasks.remove(&task_id)
        };

        match cancel_sender {
            Some(tx) => {
                let _ = tx.send(());
                let _ = events_tx
                    .send(Event::Log {
                        level: 1,
                        message: format!("Cancel requested for task {task_id}"),
                    })
                    .await;
                true
            }
            None => {
                let _ = events_tx
                    .send(Event::Error {
                        message: format!("No running task with id {task_id}"),
                    })
                    .await;
                false
            }
        }
    }

    pub async fn shutdown(&self) {
        let tasks = {
            let mut guard = self.inner.tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for (_id, tx) in tasks {
            let _ = tx.send(());
        }

        let mut mgr = self.inner.model.lock().await;
        mgr.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Stream parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum StreamMode {
    Chat,
    Completion,
}

fn sanitize_chunk(s: &str) -> String {
    let mut out = s.to_string();

    // remove known chat/template tokens
    for tok in ["<im_start>", "<im_end>", "<s>", "</s>"] {
        out = out.replace(tok, "");
    }

    // remove any <|...|> control tokens (e.g. <|eot_id|>)
    loop {
        let Some(a) = out.find("<|") else {
            break;
        };
        let Some(b_rel) = out[a + 2..].find("|>") else {
            break;
        };
        let b = a + 2 + b_rel + 2; // end index (exclusive)
        out.replace_range(a..b, "");
    }

    out
}

async fn stream_llama_server(
    base_url: String,
    prompt: String,
    task_id: u64,
    cancel: Shared<futures::future::BoxFuture<'static, ()>>,
    events_tx: mpsc::Sender<Event>,
) -> Result<()> {
    let client = reqwest::Client::new();

    // Determine mode & start stream
    let (resp, mode) = {
        // 1) completion first (cleanest for small models if supported)
        let url = format!("{base_url}/completion");
        let body = json!({ "prompt": prompt, "stream": true });
        let r = client.post(&url).json(&body).send().await?;

        if r.status().is_success() {
            (r, StreamMode::Completion)
        } else {
            // 2) fallback to chat
            let url = format!("{base_url}/v1/chat/completions");
            let body = json!({
                "model": "local",
                "stream": true,
                "messages": [{"role": "user", "content": prompt}],
            });
            (
                client.post(&url).json(&body).send().await?,
                StreamMode::Chat,
            )
        }
    };

    if !resp.status().is_success() {
        return Err(anyhow::anyhow!(
            "llama-server HTTP error: {}",
            resp.status()
        ));
    }

    let mut stream = resp.bytes_stream();
    let mut buf = String::new();

    loop {
        tokio::select! {
            _ = cancel.clone() => {
                let _ = events_tx.send(Event::Log {
                    level: 2,
                    message: format!("Task {task_id}: cancelled (closing stream)"),
                }).await;
                break;
            }

            next = stream.next() => {
                let Some(chunk) = next else { break; };
                let chunk = chunk?;
                buf.push_str(&String::from_utf8_lossy(&chunk));

                while let Some(pos) = buf.find('\n') {
                    let mut line = buf[..pos].to_string();
                    buf.drain(..=pos);

                    // handle CRLF
                    if line.ends_with('\r') { line.pop(); }
                    let line = line.trim();
                    if line.is_empty() { continue; }

                    // SSE format: data: ...
                    let json_str_opt = if let Some(rest) = line.strip_prefix("data:") {
                        let data = rest.trim();
                        if data == "[DONE]" {
                            return Ok(());
                        }
                        Some(data.to_string())
                    } else if line.starts_with('{') && line.ends_with('}') {
                        // NDJSON line
                        Some(line.to_string())
                    } else {
                        None
                    };

                    let Some(json_str) = json_str_opt else { continue; };

                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&json_str) {
                         // Mode-specific token extraction
                        let token = match mode {
                            StreamMode::Chat => v.pointer("/choices/0/delta/content")
                                .and_then(|x| x.as_str()),

                            StreamMode::Completion => v.get("content")
                                .and_then(|x| x.as_str())
                                .or_else(|| v.pointer("/choices/0/text").and_then(|x| x.as_str())),
                        };

                        // Stop signals
                        let finish = v.pointer("/choices/0/finish_reason").and_then(|x| x.as_str());
                        if matches!(finish, Some("stop" | "length")) {
                            return Ok(());
                        }

                        if let Some(t) = token {
                            let clean = sanitize_chunk(t);
                            if clean.trim().is_empty() {
                                continue;
                            }
                            let _ = events_tx.send(Event::TokenDelta {
                                task_id,
                                text: clean,
                            }).await;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

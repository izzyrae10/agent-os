use kernel::Kernel;
use protocol::{
    Command, Event, PROTOCOL_VERSION, decode_command, encode_event, frame, try_unframe,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
};
use tracing::{error, info};

const BIND_ADDR: &str = "127.0.0.1:7878";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_level(true)
        .init();

    let listener = TcpListener::bind(BIND_ADDR).await?;
    info!("agentd listening on {}", BIND_ADDR);

    // For the skeleton, handle one client at a time.
    let (stream, addr) = listener.accept().await?;
    info!("client connected from {}", addr);

    let (mut reader, mut writer) = stream.into_split();

    // Channel for outbound events to the writer task.
    let (events_tx, mut events_rx) = mpsc::channel::<Event>(1024);

    // Writer task: takes Events -> encode + frame -> write to socket
    let writer_task = tokio::spawn(async move {
        while let Some(evt) = events_rx.recv().await {
            match encode_event(&evt).and_then(|p| frame(&p)) {
                Ok(framed) => {
                    if let Err(e) = writer.write_all(&framed).await {
                        error!("write failed: {}", e);
                        break;
                    }
                }
                Err(e) => {
                    error!("encode/frame failed: {}", e);
                }
            }
        }
    });

    let kernel = Kernel::new();
    let mut buf: Vec<u8> = Vec::with_capacity(8192);

    // Reader loop: read bytes -> unframe -> decode -> handle commands
    let mut tmp = [0u8; 4096];
    loop {
        let n = match reader.read(&mut tmp).await {
            Ok(0) => {
                info!("client disconnected");
                break;
            }
            Ok(n) => n,
            Err(e) => {
                error!("read failed: {}", e);
                break;
            }
        };

        buf.extend_from_slice(&tmp[..n]);

        // Extract as many frames as possible
        loop {
            let Some((payload, consumed)) = try_unframe(&buf)? else {
                break;
            };
            buf.drain(0..consumed);

            let cmd = match decode_command(&payload) {
                Ok(c) => c,
                Err(e) => {
                    let _ = events_tx
                        .send(Event::Error {
                            message: format!("bad command frame: {}", e),
                        })
                        .await;
                    continue;
                }
            };

            handle_command(cmd, &kernel, events_tx.clone()).await;
        }
    }

    // Cleanup any tasks if client drops
    kernel.shutdown().await;

    // Dropping events_tx will end writer_task
    drop(events_tx);
    let _ = writer_task.await;

    Ok(())
}

async fn handle_command(cmd: Command, kernel: &Kernel, events_tx: mpsc::Sender<Event>) {
    match cmd {
        Command::Hello { ui_version } => {
            let _ = events_tx
                .send(Event::Log {
                    level: 0,
                    message: format!("Hello from UI version: {}", ui_version),
                })
                .await;
            let _ = events_tx
                .send(Event::HelloAck {
                    protocol_version: PROTOCOL_VERSION,
                })
                .await;
        }
        Command::RunTask { prompt } => {
            let _task_id = kernel.run_task(prompt, events_tx.clone()).await;
            // TaskStarted is emitted by kernel; UI will learn task_id from that.
        }
        Command::Cancel { task_id } => {
            let _ = kernel.cancel_task(task_id, events_tx.clone()).await;
        }
    }
}

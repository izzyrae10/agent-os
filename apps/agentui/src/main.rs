use iced::widget::{button, column, container, row, scrollable, text, text_input};
use iced::{Application, Command as IcedCommand, Element, Length, Settings, Subscription, Theme};
use std::time::{Duration, Instant};

use protocol::{Command, Event};

fn main() -> iced::Result {
    AgentUI::run(Settings::default())
}

struct AgentUI {
    net: net::NetHandle,

    // UI state
    connected: bool,
    prompt: String,

    // Current task
    current_task_id: Option<u64>,
    output: String,

    // Logs
    logs: Vec<String>,
}

#[derive(Debug, Clone)]
enum Msg {
    Tick(Instant),
    PromptChanged(String),
    RunPressed,
    CancelPressed,
}

impl Application for AgentUI {
    type Executor = iced::executor::Default;
    type Message = Msg;
    type Theme = Theme;
    type Flags = ();

    fn new(_flags: ()) -> (Self, IcedCommand<Msg>) {
        let net = net::start_client("127.0.0.1:7878".to_string(), "agentui-0.1.0".to_string());

        (
            Self {
                net,
                connected: false,
                prompt: String::new(),
                current_task_id: None,
                output: String::new(),
                logs: vec!["UI started. Connecting to kernel...".to_string()],
            },
            IcedCommand::none(),
        )
    }

    fn title(&self) -> String {
        "Agent OS Skeleton (UI)".to_string()
    }

    fn subscription(&self) -> Subscription<Msg> {
        iced::time::every(Duration::from_millis(50)).map(Msg::Tick)
    }

    fn update(&mut self, message: Msg) -> IcedCommand<Msg> {
        match message {
            Msg::Tick(_now) => {
                // Drain events from the network thread without blocking.
                while let Ok(evt) = self.net.events_rx.try_recv() {
                    self.handle_event(evt);
                }
                IcedCommand::none()
            }

            Msg::PromptChanged(s) => {
                self.prompt = s;
                IcedCommand::none()
            }

            Msg::RunPressed => {
                let prompt = self.prompt.trim().to_string();
                if prompt.is_empty() {
                    self.push_log("Prompt is empty; not starting task.".to_string());
                    return IcedCommand::none();
                }

                // Clear previous output for clarity.
                self.output.clear();

                if let Err(e) = self.net.commands_tx.send(Command::RunTask { prompt }) {
                    self.push_log(format!("Failed to send RunTask: {e}"));
                } else {
                    self.push_log("RunTask sent.".to_string());
                }

                IcedCommand::none()
            }

            Msg::CancelPressed => {
                if let Some(task_id) = self.current_task_id {
                    if let Err(e) = self.net.commands_tx.send(Command::Cancel { task_id }) {
                        self.push_log(format!("Failed to send Cancel: {e}"));
                    } else {
                        self.push_log(format!("Cancel sent for task {task_id}."));
                    }
                } else {
                    self.push_log("No running task to cancel.".to_string());
                }
                IcedCommand::none()
            }
        }
    }

    fn view(&self) -> Element<'_, Msg> {
        let status = if self.connected {
            "Connected"
        } else {
            "Connecting..."
        };

        let header = row![text("Status: ").size(16), text(status).size(16),].spacing(8);

        let controls = row![
            text_input("Enter prompt…", &self.prompt)
                .on_input(Msg::PromptChanged)
                .padding(10)
                .width(Length::Fill),
            button("Run").on_press(Msg::RunPressed).padding(10),
            button("Cancel").on_press(Msg::CancelPressed).padding(10),
        ]
        .spacing(10);

        let output_box = container(
            scrollable(
                text(if self.output.is_empty() {
                    "(output will appear here)".to_string()
                } else {
                    self.output.clone()
                })
                .size(16),
            )
            .height(Length::Fill),
        )
        .padding(10)
        .width(Length::Fill);

        let logs_column = self
            .logs
            .iter()
            .fold(column![], |col, line| col.push(text(line).size(14)));

        let logs_box = container(scrollable(logs_column).height(Length::Fill))
            .padding(10)
            .width(Length::FillPortion(1));

        let content = column![
            header,
            controls,
            row![output_box, logs_box].spacing(10).height(Length::Fill),
        ]
        .spacing(10)
        .padding(12)
        .height(Length::Fill);

        container(content).into()
    }
}

impl AgentUI {
    fn handle_event(&mut self, evt: Event) {
        match evt {
            Event::HelloAck { protocol_version } => {
                self.connected = true;
                self.push_log(format!("Kernel says hello. Protocol v{protocol_version}."));
            }
            Event::TaskStarted { task_id } => {
                self.current_task_id = Some(task_id);
                self.output.clear();
                self.push_log(format!("Task {task_id} started."));
            }
            Event::TokenDelta { task_id, text } => {
                // Only append if it matches the current task (safety).
                if Some(task_id) == self.current_task_id {
                    self.output.push_str(&text);
                }
            }
            Event::TaskFinished { task_id } => {
                self.push_log(format!("Task {task_id} finished."));
                if Some(task_id) == self.current_task_id {
                    self.current_task_id = None;
                }
            }
            Event::Log { level, message } => {
                let tag = match level {
                    0 => "INFO",
                    1 => "OK",
                    2 => "WARN",
                    _ => "LOG",
                };
                self.push_log(format!("[{tag}] {message}"));
            }
            Event::Error { message } => {
                self.push_log(format!("[ERROR] {message}"));
            }
        }
    }

    fn push_log(&mut self, line: String) {
        self.logs.push(line);
        // Keep logs bounded (avoid memory growth during long runs)
        const MAX_LOGS: usize = 500;
        if self.logs.len() > MAX_LOGS {
            let extra = self.logs.len() - MAX_LOGS;
            self.logs.drain(0..extra);
        }
    }
}

mod net {
    use protocol::{decode_event, encode_command, frame, try_unframe, Command, Event};
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    pub struct NetHandle {
        pub commands_tx: mpsc::Sender<Command>,
        pub events_rx: mpsc::Receiver<Event>,
    }

    pub fn start_client(addr: String, ui_version: String) -> NetHandle {
        let (commands_tx, commands_rx) = mpsc::channel::<Command>();
        let (events_tx, events_rx) = mpsc::channel::<Event>();

        thread::spawn(move || {
            // Connect
            let mut stream = match TcpStream::connect(&addr) {
                Ok(s) => s,
                Err(e) => {
                    let _ = events_tx.send(Event::Error {
                        message: format!("Failed to connect to {addr}: {e}"),
                    });
                    return;
                }
            };

            let _ = stream.set_nonblocking(true);

            // Send Hello
            let _ = send_command(&mut stream, &Command::Hello { ui_version });

            let mut buf: Vec<u8> = Vec::with_capacity(8192);
            let mut tmp = [0u8; 4096];

            loop {
                // 1) Read any incoming bytes (non-blocking)
                match stream.read(&mut tmp) {
                    Ok(0) => {
                        let _ = events_tx.send(Event::Error {
                            message: "Kernel disconnected.".to_string(),
                        });
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);

                        // Extract all frames
                        loop {
                            match try_unframe(&buf) {
                                Ok(Some((payload, consumed))) => {
                                    buf.drain(0..consumed);

                                    match decode_event(&payload) {
                                        Ok(evt) => {
                                            let _ = events_tx.send(evt);
                                        }
                                        Err(e) => {
                                            let _ = events_tx.send(Event::Error {
                                                message: format!("Bad event frame: {e}"),
                                            });
                                        }
                                    }
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    let _ = events_tx.send(Event::Error {
                                        message: format!("Unframe error: {e}"),
                                    });
                                    buf.clear();
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        // nothing to read right now
                    }
                    Err(e) => {
                        let _ = events_tx.send(Event::Error {
                            message: format!("Read error: {e}"),
                        });
                        break;
                    }
                }

                // 2) Send any pending commands (non-blocking)
                while let Ok(cmd) = commands_rx.try_recv() {
                    if let Err(e) = send_command(&mut stream, &cmd) {
                        let _ = events_tx.send(Event::Error {
                            message: format!("Send error: {e}"),
                        });
                        return;
                    }
                }

                // Prevent busy spin
                thread::sleep(Duration::from_millis(5));
            }
        });

        NetHandle {
            commands_tx,
            events_rx,
        }
    }

    fn send_command(stream: &mut TcpStream, cmd: &Command) -> Result<(), String> {
        let payload = encode_command(cmd).map_err(|e| e.to_string())?;
        let framed = frame(&payload).map_err(|e| e.to_string())?;
        stream.write_all(&framed).map_err(|e| e.to_string())
    }
}

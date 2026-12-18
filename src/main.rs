use anyhow::{Context, Result, bail, ensure};
use fltk::app::{App, Receiver, Sender};
use fltk::enums::Color;
use fltk::frame::Frame;
use fltk::image::SvgImage;
use fltk::misc::Progress as ProgressBar;
use fltk::{app, prelude::*, window::Window};
use human_repr::{HumanCount, HumanDuration, HumanThroughput};
use iroh::Endpoint;
use iroh::endpoint::presets;
use qrcode::QrCode;
use qrcode::render::svg;
use rand::Rng;
use std::env;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::fs::File;
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

use qftf::*;

const URL_PREFIX_ENV: &str = "QFTF_URL_PREFIX";
const DEFAULT_URL_PREFIX: &str = "https://cibyr.github.io/qftf-web/";
/// How often the text in the window is updated
const UPDATE_PERIOD: Duration = Duration::from_millis(500);
/// How often the progress bar is updated
const PROGRESS_PERIOD: Duration = Duration::from_millis(50);

/// What the transfer task tells the UI
enum Event {
    /// The transfer has started
    Started { name: String, size: u64 },
    /// This many bytes have been transferred so far
    Progress(u64),
    /// The transfer is over, one way or the other
    Finished(Result<()>),
}

#[derive(Clone, Copy)]
enum Direction {
    Sending,
    Receiving,
}

impl Direction {
    fn verb(self) -> &'static str {
        match self {
            Direction::Sending => "Sending",
            Direction::Receiving => "Receiving",
        }
    }
}

struct UI {
    app: App,
    window: Window,
    frame: Frame,
    progress_bar: ProgressBar,
}

impl UI {
    /// Create the UI (initially showing the URL code for the given URL)
    fn create(title: &str, url: &str) -> Result<Self> {
        let app = app::App::default();

        let code = QrCode::new(url).context("couldn't make a QR code")?;
        let svg = code
            .render::<svg::Color>()
            .quiet_zone(true)
            .min_dimensions(400, 400)
            .build();
        let image = SvgImage::from_data(&svg)?;
        let width = image.width();
        let height = image.height();

        let mut window = Window::default().with_size(width, height).with_label(title);

        let mut frame = Frame::default().with_size(width, height).center_of(&window);
        frame.set_image(Some(image));

        let mut progress_bar = ProgressBar::default().with_size(width, 20);
        progress_bar.set_selection_color(Color::Blue);
        progress_bar.hide();

        window.end();
        window.show();

        Ok(Self {
            app,
            window,
            frame,
            progress_bar,
        })
    }

    /// UI during transfer. Returns when the transfer is over or the window is closed.
    fn display_progress(&mut self, direction: Direction, events: Receiver<Event>) -> Result<()> {
        let mut name = String::new();
        let mut size = 0;
        let mut start = Instant::now();
        let mut last_update = None;
        while self.app.wait() {
            while let Some(event) = events.recv() {
                let bytes = match event {
                    Event::Started {
                        name: file_name,
                        size: file_size,
                    } => {
                        if matches!(direction, Direction::Receiving) {
                            self.window
                                .set_label(&format!("QFTF - Receiving {file_name}"));
                        }
                        self.progress_bar.set_minimum(0.0);
                        self.progress_bar.set_maximum(file_size as f64);
                        self.progress_bar.show();
                        name = file_name;
                        size = file_size;
                        start = Instant::now();
                        continue;
                    }
                    Event::Progress(bytes) => bytes,
                    Event::Finished(result) => return result,
                };

                self.progress_bar.set_value(bytes as f64);
                let now = Instant::now();
                if last_update.is_some_and(|last| now - last < UPDATE_PERIOD) {
                    continue;
                }

                let seconds_so_far = (now - start).as_secs_f64();
                let rate = bytes as f64 / seconds_so_far;
                let remaining_bytes = size.saturating_sub(bytes);
                let remaining_time = Duration::try_from_secs_f64(remaining_bytes as f64 / rate)
                    .map(|d| d.human_duration().to_string());
                self.frame.set_image::<SvgImage>(None);
                self.frame.set_label(&format!(
                    "{} {}\n\n{} / {}\n\n{} remaining ({})",
                    direction.verb(),
                    name,
                    bytes.human_count_bytes(),
                    size.human_count_bytes(),
                    remaining_time.as_deref().unwrap_or("forever"),
                    rate.human_throughput_bytes()
                ));
                last_update = Some(now);
            }
        }

        bail!("window closed before the transfer finished")
    }

    /// Take the window off the screen
    fn close(mut self) {
        self.window.hide();
        app::flush();
    }
}

// The plan:
// Parse arguments (filename to send, no args to receive)
// Sender:
//  * create endpoint, stat file -> fill out FileTransfer struct
//  * display QR code ("qftf-tx:<encoded struct>")
//  * listen on the endpoint, waiting for receiver to supply token
//  * stream the file over the connection
//    * display progress
//  * (maybe) append some kind of hash or CRC?
// Receiver:
//  * create endpoint
//  * display QR code ("qftf-rx:<EndpointAddr>")
//  * listen on the endpoint, waiting for app to supply FT struct
//  * connect to sender's endpoint, send token
//  * receive the file over the connection (stream to disk)
//    * display progress
//  * (maybe) check hash/CRC?
// Web App:
//  * Scan both QR codes
//  * (maybe) display metadata
//  * Connect to receiver, send FT struct
//
// The protocol itself is in lib.rs. What's here is the files and the window.

/// Create an endpoint, it allows creating and accepting
/// connections in the iroh p2p world
async fn bind_endpoint() -> Result<Endpoint> {
    let endpoint = Endpoint::builder(presets::N0)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;

    // Wait for us to have a home relay
    endpoint.online().await;

    Ok(endpoint)
}

fn url_prefix() -> String {
    env::var(URL_PREFIX_ENV).unwrap_or_else(|_| DEFAULT_URL_PREFIX.to_string())
}

/// Pass progress on to the UI, but no faster than it has any use for
fn report_progress(events: Sender<Event>) -> impl FnMut(u64) {
    let mut last_report = Instant::now();
    move |bytes| {
        let now = Instant::now();
        if now - last_report >= PROGRESS_PERIOD {
            events.send(Event::Progress(bytes));
            last_report = now;
        }
    }
}

/// A file that is being received. Unless the transfer completes, it is
/// deleted again rather than left looking like the real thing.
struct PartialFile {
    file: File,
    path: PathBuf,
    complete: bool,
}

impl PartialFile {
    async fn create(path: &Path) -> Result<Self> {
        let file = File::create_new(path)
            .await
            .with_context(|| format!("couldn't create {}", path.display()))?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            complete: false,
        })
    }
}

impl Drop for PartialFile {
    fn drop(&mut self) {
        if !self.complete
            && let Err(cause) = std::fs::remove_file(&self.path)
        {
            warn!("couldn't delete partial {}: {}", self.path.display(), cause);
        }
    }
}

/// Run `transfer` in the background and the UI in the foreground
async fn run<F, Fut>(
    endpoint: Endpoint,
    mut ui: UI,
    direction: Direction,
    transfer: F,
) -> Result<()>
where
    F: FnOnce(Endpoint, Sender<Event>) -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let (sender, receiver) = app::channel::<Event>();
    let transfer = transfer(endpoint.clone(), sender);
    let task = tokio::spawn(async move {
        let result = transfer.await;
        sender.send(Event::Finished(result));
    });

    let result = ui.display_progress(direction, receiver);
    ui.close();
    if result.is_ok() {
        println!("Done!");
    }

    // If the window was closed early then the transfer is still going. Stop
    // it, and wait for it to clean up after itself.
    task.abort();
    task.await.ok();

    // Hang up properly. A peer that just sees us vanish can't tell whether
    // the transfer worked.
    endpoint.close().await;

    result
}

async fn send_file(path: &str) -> Result<()> {
    // Open the file, learn its length
    let path = Path::new(path);
    let file = File::open(path)
        .await
        .with_context(|| format!("couldn't open {}", path.display()))?;
    let metadata = file.metadata().await?;
    ensure!(metadata.is_file(), "{} is not a file", path.display());
    let file_name = path
        .file_name()
        .with_context(|| format!("{} has no file name", path.display()))?;

    // Generate a random 8-byte token
    let mut token = [0u8; 8];
    rand::rng().fill_bytes(&mut token);

    let endpoint = bind_endpoint().await?;

    let transfer = FileTransfer {
        addr: endpoint.addr(),
        name: file_name.to_string_lossy().into_owned(),
        size: metadata.len(),
        token,
    };

    info!("Sending {:?}", &transfer);
    let url = tx_url(&url_prefix(), &transfer)?;
    println!("URL: {url}");

    let title = format!("QFTF - Sending {}", transfer.name);
    let ui = UI::create(&title, &url)?;

    run(
        endpoint,
        ui,
        Direction::Sending,
        |endpoint, events| async move {
            let upload = wait_for_receiver(&endpoint, &transfer.token).await?;
            events.send(Event::Started {
                name: transfer.name,
                size: transfer.size,
            });
            upload
                .send(file, transfer.size, report_progress(events))
                .await
        },
    )
    .await
}

async fn receive_file() -> Result<()> {
    let endpoint = bind_endpoint().await?;

    //  * display QR code ("qftf-rx:<EndpointAddr>")
    let url = rx_url(&url_prefix(), &endpoint.addr())?;
    println!("URL: {url}");

    let title = "QFTF - Waiting to receive...";
    let ui = UI::create(title, &url)?;

    run(
        endpoint,
        ui,
        Direction::Receiving,
        |endpoint, events| async move {
            let download = wait_for_transfer(&endpoint).await?;
            let transfer = download.transfer.clone();
            let mut partial = PartialFile::create(transfer.file_name()?).await?;
            events.send(Event::Started {
                name: transfer.name,
                size: transfer.size,
            });
            download
                .receive(&endpoint, &mut partial.file, report_progress(events))
                .await?;
            partial.complete = true;
            Ok(())
        },
    )
    .await
}

fn usage() -> ! {
    eprintln!("usage: qftf [file]");
    std::process::exit(2)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(EnvFilter::from_default_env())
        .init();

    let args: Vec<String> = env::args().collect();
    match args.len() {
        1 => receive_file().await,
        2 => send_file(&args[1]).await,
        _ => usage(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn partial_file_is_deleted_unless_complete() -> Result<()> {
        let dir = tempfile::tempdir()?;

        let abandoned = dir.path().join("abandoned");
        let mut partial = PartialFile::create(&abandoned).await?;
        partial.file.write_all(b"half of it").await?;
        partial.file.flush().await?;
        assert!(abandoned.exists());
        drop(partial);
        assert!(!abandoned.exists());

        let finished = dir.path().join("finished");
        let mut partial = PartialFile::create(&finished).await?;
        partial.file.write_all(b"all of it").await?;
        partial.file.flush().await?;
        partial.complete = true;
        drop(partial);
        assert_eq!(tokio::fs::read(&finished).await?, b"all of it");

        // and we never write over a file that's already there
        assert!(PartialFile::create(&finished).await.is_err());
        Ok(())
    }
}

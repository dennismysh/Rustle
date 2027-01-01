//! Work on other threads, and the way from there to Postgres.
//!
//! A Postgres connection is a process with one thread, and nothing of Postgres may be called from any other. Rustle
//! needs more: room on the stack for deeply nested queries, and threads to run them. So Rustle works on threads of its
//! own, and the thread of Postgres waits for it. Meanwhile it runs the SQL that Rustle asks for and looks out for
//! `Ctrl+C` and time limits.
use pgrx::PgMemoryContexts;
use pgrx::prelude::*;
use rustle_lang::error::{Error, Result};
use rustle_lang::store::remote::Cell;
use rustle_lang::store::{Each, Inside, Told};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};

type Rows = Vec<Vec<Cell>>;

/// How many rows travel together.
const ROWS: i64 = 4096;
/// The same room on the stack that the `rustle` program has.
const STACK: usize = 64 << 20;

struct Ask {
    sql: String,
    binds: Vec<String>,
    to: mpsc::Sender<Rows>,
}

enum News<T> {
    Ask(Ask),
    /// Something that the work made, and perhaps not the last.
    Made(T),
    Done(Result<()>),
}

/// The end that Rustle has. It waits while Postgres has enough to do.
struct Link<T>(SyncSender<News<T>>);

/// Where the work puts what it makes.
pub struct Out<T>(SyncSender<News<T>>);

fn stopped() -> Error {
    Error::Engine("the query was stopped".into())
}

impl<T> Out<T> {
    pub fn put(&self, made: T) -> Result<()> {
        self.0.send(News::Made(made)).map_err(|_| stopped())
    }
}

#[async_trait::async_trait]
impl<T: Send + 'static> Inside for Link<T> {
    async fn read(&mut self, sql: String, binds: &[String], each: Each<'_>) -> std::result::Result<(), Told> {
        let (to, mut rows) = mpsc::channel(4);
        let gone = || Told::Postgres("the query was stopped".into());
        self.0.send(News::Ask(Ask { sql, binds: binds.to_vec(), to })).map_err(|_| gone())?;
        loop {
            // No rows at all mean the end. Without that, something went wrong in between.
            let some = rows.recv().await.ok_or_else(gone)?;
            if some.is_empty() {
                return Ok(());
            }
            for row in some {
                each(row).map_err(Told::Ours)?;
            }
        }
    }
}

/// Work that goes on elsewhere. Dropping this stops it and waits for its threads, however the query ended: Postgres must
/// never go on without that.
pub struct Work<T> {
    news: Option<Receiver<News<T>>>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl<T> Drop for Work<T> {
    fn drop(&mut self) {
        // Whoever waits to say something finds out that nobody listens.
        drop((self.stop.take(), self.news.take()));
        if let Some(t) = self.thread.take() {
            _ = t.join();
        }
    }
}

/// Signals are for the thread of Postgres. Threads that start while this exists never get any.
struct Quiet(libc::sigset_t);

impl Quiet {
    fn new() -> Quiet {
        // SAFETY: both sets are plain data, and filled before they are read.
        unsafe {
            let (mut all, mut was) = (std::mem::zeroed(), std::mem::zeroed());
            libc::sigfillset(&mut all);
            libc::pthread_sigmask(libc::SIG_SETMASK, &all, &mut was);
            Quiet(was)
        }
    }
}
impl Drop for Quiet {
    fn drop(&mut self) {
        // SAFETY: this is the set that was there before.
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.0, std::ptr::null_mut()) };
    }
}

/// Starts some work on other threads. It gets a link to this database.
pub fn start<T, F>(threads: usize, work: impl FnOnce(Box<dyn Inside>, Out<T>) -> F + Send + 'static) -> Result<Work<T>>
where
    T: Send + 'static,
    F: Future<Output = Result<()>>,
{
    // SAFETY: this is the thread of Postgres, and it only reads a setting.
    if unsafe { pg_sys::GetDatabaseEncoding() } != pg_sys::pg_enc::PG_UTF8 as i32 {
        return Err(Error::Unsupported("databases whose encoding isn't UTF8".into()));
    }
    let (send, news) = sync_channel::<News<T>>(4);
    let (stop, told) = oneshot::channel::<()>();
    let quiet = Quiet::new();
    let started = std::thread::Builder::new().name("rustle".into()).stack_size(STACK).spawn(move || {
        let done = catch_unwind(AssertUnwindSafe(|| {
            let mut rt = if threads > 1 {
                let mut rt = tokio::runtime::Builder::new_multi_thread();
                rt.worker_threads(threads).thread_name("rustle").thread_stack_size(16 << 20);
                rt
            } else {
                tokio::runtime::Builder::new_current_thread()
            };
            let rt = rt.enable_time().build().map_err(|e| Error::Engine(format!("can't start threads: {e}")))?;
            let (link, out) = (Box::new(Link(send.clone())), Out(send.clone()));
            rt.block_on(async {
                tokio::select! {
                    done = work(link, out) => done,
                    _ = told => Err(stopped()),
                }
            })
        }));
        let broken = |_| Err(Error::Engine("Rustle panicked; this is a bug in Rustle".into()));
        _ = send.send(News::Done(done.unwrap_or_else(broken)));
    });
    drop(quiet);
    let thread = started.map_err(|e| Error::Engine(format!("can't start a thread: {e}")))?;
    Ok(Work { news: Some(news), stop: Some(stop), thread: Some(thread) })
}

impl<T> Work<T> {
    /// The next thing that the work makes. Until then, this runs the queries that the work has for Postgres.
    pub fn next(&mut self) -> Result<Option<T>> {
        let Some(news) = &self.news else { return Ok(None) };
        loop {
            pgrx::check_for_interrupts();
            match news.recv_timeout(Duration::from_millis(20)) {
                Ok(News::Ask(ask)) => answer(ask),
                Ok(News::Made(made)) => return Ok(Some(made)),
                Ok(News::Done(done)) => {
                    self.news = None;
                    return done.map(|()| None);
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(Error::Engine("Rustle stopped without an answer".into()));
                }
            }
        }
    }
}

/// Work on one other thread that makes one thing.
pub fn run<T, F>(work: impl FnOnce(Box<dyn Inside>) -> F + Send + 'static) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T>>,
{
    let mut all = start(1, async move |link, out: Out<T>| out.put(work(link).await?))?;
    let made = all.next()?;
    made.ok_or_else(stopped)
}

/// Runs a query in the transaction that this is part of, as the user who asked. An error ends the whole statement.
fn answer(ask: Ask) {
    Spi::connect(|client| {
        let binds: Vec<_> = ask.binds.iter().map(|b| b.as_str().into()).collect();
        let mut scratch = PgMemoryContexts::new("rows for Rustle");
        let mut cursor = client.open_cursor(ask.sql.as_str(), &binds);
        loop {
            let some = cursor.fetch(ROWS).unwrap_or_else(|e| error!("{e}"));
            // SAFETY: it belongs to the fetch above.
            let table = unsafe { pg_sys::SPI_tuptable };
            let count = some.columns().unwrap_or_else(|e| error!("{e}"));
            let whole = |i| some.column_type_oid(i).is_ok_and(|t| t.value() == pg_sys::INT8OID);
            let whole: Vec<bool> = (1..=count).map(whole).collect();
            let mut rows: Rows = Vec::with_capacity(some.len());
            let copy = |_: &mut PgMemoryContexts| {
                for row in some {
                    let cell = |(i, whole): (usize, &bool)| {
                        if *whole {
                            row.get::<i64>(i + 1).map(|v| v.map_or(Cell::Null, Cell::Int))
                        } else {
                            row.get::<String>(i + 1).map(|v| v.map_or(Cell::Null, Cell::Text))
                        }
                        .unwrap_or_else(|e| error!("{e}"))
                    };
                    rows.push(whole.iter().enumerate().map(cell).collect());
                }
            };
            // Postgres would keep these rows, and what it needs to read them, until the last one is here.
            // SAFETY: the copies are on Rust's side, and nothing looks at the table again.
            unsafe {
                scratch.switch_to(copy);
                scratch.reset();
                pg_sys::SPI_freetuptable(table);
            }
            let last = (rows.len() as i64) < ROWS;
            if !(rows.is_empty() || hand_over(&ask.to, rows)) {
                return;
            }
            if last {
                hand_over(&ask.to, vec![]);
                return;
            }
        }
    });
}

/// Whether anyone still wants more.
fn hand_over(to: &mpsc::Sender<Rows>, mut rows: Rows) -> bool {
    loop {
        match to.try_send(rows) {
            Ok(()) => return true,
            Err(TrySendError::Closed(_)) => return false,
            Err(TrySendError::Full(back)) => {
                rows = back;
                pgrx::check_for_interrupts();
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    }
}

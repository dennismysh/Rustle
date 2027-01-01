//! Work on other threads, and the way from there to Postgres.
//!
//! A Postgres connection is a process with one thread, and nothing of Postgres may be called from any other. Rustle
//! needs more: room on the stack for deeply nested queries, and threads to run them. So Rustle works on threads of its
//! own, and the thread of Postgres waits for it. Meanwhile it runs the SQL that Rustle asks for and looks out for
//! `Ctrl+C` and time limits.
use pgrx::prelude::*;
use rustle_lang::error::{Error, Result};
use rustle_lang::store::remote::Cell;
use rustle_lang::store::{Each, Inside, Told};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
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
    Done(Result<T>),
}

/// The end that Rustle has.
struct Link<T>(Sender<News<T>>);

#[async_trait::async_trait]
impl<T: Send + 'static> Inside for Link<T> {
    async fn read(&mut self, sql: String, binds: &[String], each: Each<'_>) -> std::result::Result<(), Told> {
        let (to, mut rows) = mpsc::channel(4);
        let gone = |_| Told::Postgres("the query was stopped".into());
        self.0.send(News::Ask(Ask { sql, binds: binds.to_vec(), to })).map_err(gone)?;
        while let Some(some) = rows.recv().await {
            for row in some {
                each(row).map_err(Told::Ours)?;
            }
        }
        Ok(())
    }
}

/// Stops the work and waits for its threads, however this ends: Postgres must never go on without that.
struct Work {
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for Work {
    fn drop(&mut self) {
        drop(self.stop.take());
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

/// Does some work on other threads. It gets a link to this database.
pub fn run<T, F>(threads: usize, work: impl FnOnce(Box<dyn Inside>) -> F + Send + 'static) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T>>,
{
    // SAFETY: this is the thread of Postgres, and it only reads a setting.
    if unsafe { pg_sys::GetDatabaseEncoding() } != pg_sys::pg_enc::PG_UTF8 as i32 {
        return Err(Error::Unsupported("databases whose encoding isn't UTF8".into()));
    }
    let (send, get) = channel::<News<T>>();
    let (stop, stopped) = oneshot::channel::<()>();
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
            let link = Box::new(Link(send.clone()));
            rt.block_on(async {
                tokio::select! {
                    done = work(link) => done,
                    _ = stopped => Err(Error::Engine("the query was stopped".into())),
                }
            })
        }));
        let broken = |_| Err(Error::Engine("Rustle panicked; this is a bug in Rustle".into()));
        _ = send.send(News::Done(done.unwrap_or_else(broken)));
    });
    drop(quiet);
    let thread = started.map_err(|e| Error::Engine(format!("can't start a thread: {e}")))?;
    let work = Work { stop: Some(stop), thread: Some(thread) };
    let done = wait(&get);
    drop(work);
    done
}

fn wait<T>(news: &Receiver<News<T>>) -> Result<T> {
    loop {
        pgrx::check_for_interrupts();
        match news.recv_timeout(Duration::from_millis(20)) {
            Ok(News::Ask(ask)) => answer(ask),
            Ok(News::Done(done)) => return done,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                return Err(Error::Engine("Rustle stopped without an answer".into()));
            }
        }
    }
}

/// Runs a query in the transaction that this is part of, as the user who asked. An error ends the whole statement.
fn answer(ask: Ask) {
    Spi::connect(|client| {
        let binds: Vec<_> = ask.binds.iter().map(|b| b.as_str().into()).collect();
        let mut cursor = client.open_cursor(ask.sql.as_str(), &binds);
        loop {
            let some = cursor.fetch(ROWS).unwrap_or_else(|e| error!("{e}"));
            let count = some.columns().unwrap_or_else(|e| error!("{e}"));
            let whole = |i| some.column_type_oid(i).is_ok_and(|t| t.value() == pg_sys::INT8OID);
            let whole: Vec<bool> = (1..=count).map(whole).collect();
            let mut rows: Rows = Vec::with_capacity(some.len());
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
            let last = (rows.len() as i64) < ROWS;
            if !hand_over(&ask.to, rows) || last {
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

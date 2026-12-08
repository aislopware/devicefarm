//! Subprocess execution abstraction for agents and drivers.
//!
//! `CommandRunner` decouples host CLI tooling (`adb`, `emulator`, `xcrun simctl`,
//! `xcrun devicectl`, `launchctl`, `memory_pressure`, `vphone`, `agent-device`)
//! from `tokio::process::Command` so unit and contract tests can inject deterministic
//! outputs via `FakeRunner`.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context as _;
use tokio::io::AsyncWriteExt as _;

/// Specification of a single subprocess invocation.
#[must_use]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub env_clear: bool,
    pub cwd: Option<PathBuf>,
    pub stdin: Option<Vec<u8>>,
    pub timeout: Option<Duration>,
}

impl CommandSpec {
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            ..Self::default()
        }
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    pub fn env_clear(mut self) -> Self {
        self.env_clear = true;
        self
    }

    pub fn cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    pub fn stdin(mut self, data: impl Into<Vec<u8>>) -> Self {
        self.stdin = Some(data.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// Captured exit status and standard streams of a finished subprocess.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandOutput {
    pub status: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl CommandOutput {
    pub fn ok(stdout: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 0,
            stdout: stdout.into(),
            stderr: Vec::new(),
        }
    }

    pub fn fail(status: i32, stderr: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            stdout: Vec::new(),
            stderr: stderr.into(),
        }
    }

    pub fn success(&self) -> bool {
        self.status == 0
    }

    pub fn stdout_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.stdout)
    }

    pub fn stderr_str(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.stderr)
    }
}

/// Object-safe boxed future returned by [`CommandRunner::run`].
pub type RunnerFuture<'a> = Pin<Box<dyn Future<Output = anyhow::Result<CommandOutput>> + Send + 'a>>;

/// Executes external commands and returns their captured output.
pub trait CommandRunner: Send + Sync {
    fn run(&self, spec: CommandSpec) -> RunnerFuture<'_>;
}

/// Production [`CommandRunner`] backed by `tokio::process::Command`.
#[derive(Clone, Copy, Debug, Default)]
pub struct RealRunner;

impl CommandRunner for RealRunner {
    fn run(&self, spec: CommandSpec) -> RunnerFuture<'_> {
        Box::pin(async move { run_real(spec).await })
    }
}

async fn run_real(spec: CommandSpec) -> anyhow::Result<CommandOutput> {
    let mut cmd = tokio::process::Command::new(&spec.program);
    cmd.args(&spec.args)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(if spec.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    if spec.env_clear {
        cmd.env_clear();
    }
    for (k, v) in &spec.env {
        cmd.env(k, v);
    }
    if let Some(cwd) = &spec.cwd {
        cmd.current_dir(cwd);
    }

    let mut child = cmd.spawn().with_context(|| format!("spawn {}", spec.program))?;

    if let Some(input) = spec.stdin
        && let Some(mut stdin) = child.stdin.take()
    {
        stdin.write_all(&input).await?;
        drop(stdin);
    }

    let output = if let Some(dur) = spec.timeout {
        tokio::time::timeout(dur, child.wait_with_output())
            .await
            .with_context(|| format!("{} timed out after {}s", spec.program, dur.as_secs()))??
    } else {
        child.wait_with_output().await?
    };

    Ok(CommandOutput {
        status: output.status.code().unwrap_or(-1),
        stdout: output.stdout,
        stderr: output.stderr,
    })
}

type MatchPredicate = Box<dyn Fn(&CommandSpec) -> bool + Send + Sync>;
type MatchHandler = Box<dyn Fn(&CommandSpec) -> anyhow::Result<CommandOutput> + Send + Sync>;

struct FakeRule {
    predicate: MatchPredicate,
    handler: MatchHandler,
    once: bool,
}

#[derive(Default)]
struct FakeState {
    rules: Vec<FakeRule>,
    queue: VecDeque<anyhow::Result<CommandOutput>>,
    recorded: Vec<CommandSpec>,
}

/// Deterministic in-memory [`CommandRunner`] for testing drivers without real host tools.
#[derive(Clone, Default)]
pub struct FakeRunner {
    state: Arc<Mutex<FakeState>>,
}

impl std::fmt::Debug for FakeRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let recorded = self.recorded();
        f.debug_struct("FakeRunner")
            .field("recorded_count", &recorded.len())
            .finish()
    }
}

impl FakeRunner {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue a fallback result consumed in FIFO order when no rule matches.
    pub fn push_result(&self, result: anyhow::Result<CommandOutput>) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.queue.push_back(result);
    }

    pub fn push_ok(&self, stdout: impl Into<Vec<u8>>) {
        self.push_result(Ok(CommandOutput::ok(stdout)));
    }

    pub fn push_fail(&self, status: i32, stderr: impl Into<Vec<u8>>) {
        self.push_result(Ok(CommandOutput::fail(status, stderr)));
    }

    /// Register a reusable rule matching `program` and an `args` prefix.
    pub fn on_prefix(&self, program: impl Into<String>, args_prefix: &[&str], output: CommandOutput) {
        self.add_prefix_rule(program.into(), args_prefix, output, false);
    }

    /// Register a one-shot rule matching `program` and an `args` prefix.
    pub fn on_prefix_once(&self, program: impl Into<String>, args_prefix: &[&str], output: CommandOutput) {
        self.add_prefix_rule(program.into(), args_prefix, output, true);
    }

    /// Register a custom predicate/handler rule.
    pub fn on_match<P, H>(&self, predicate: P, handler: H, once: bool)
    where
        P: Fn(&CommandSpec) -> bool + Send + Sync + 'static,
        H: Fn(&CommandSpec) -> anyhow::Result<CommandOutput> + Send + Sync + 'static,
    {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.rules.push(FakeRule {
            predicate: Box::new(predicate),
            handler: Box::new(handler),
            once,
        });
    }

    fn add_prefix_rule(&self, program: String, args_prefix: &[&str], output: CommandOutput, once: bool) {
        let prefix: Vec<String> = args_prefix.iter().map(|s| (*s).to_string()).collect();
        self.on_match(
            move |spec| {
                spec.program == program && spec.args.len() >= prefix.len() && spec.args[..prefix.len()] == prefix[..]
            },
            move |_| Ok(output.clone()),
            once,
        );
    }

    /// Return all invocations executed so far.
    pub fn recorded(&self) -> Vec<CommandSpec> {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.recorded.clone()
    }

    /// Clear recorded invocations.
    pub fn clear_recorded(&self) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.recorded.clear();
    }
}

impl CommandRunner for FakeRunner {
    fn run(&self, spec: CommandSpec) -> RunnerFuture<'_> {
        let result = {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            st.recorded.push(spec.clone());
            if let Some(idx) = st.rules.iter().position(|r| (r.predicate)(&spec)) {
                let res = (st.rules[idx].handler)(&spec);
                if st.rules[idx].once {
                    st.rules.remove(idx);
                }
                res
            } else if let Some(queued) = st.queue.pop_front() {
                queued
            } else {
                Err(anyhow::anyhow!(
                    "FakeRunner: unexpected command: {} {}",
                    spec.program,
                    spec.args.join(" ")
                ))
            }
        };
        Box::pin(async move { result })
    }
}

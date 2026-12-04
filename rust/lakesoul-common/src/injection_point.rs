// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Named fault-injection points, modelled on PostgreSQL 18's injection points.
//!
//! Code marks a place where a fault is worth simulating with [`run`]:
//!
//! ```ignore
//! lakesoul_common::injection_point::run("write-file-flush", Some(&table)).await?;
//! ```
//!
//! A point does nothing until an action is attached to it, and nothing at all
//! unless the process turned fault injection on with [`enable`]. The disabled
//! check is one relaxed atomic load, so points stay in release builds.
//!
//! Every process has one registry: the server, its subscriber and index
//! children, a distributed worker, and a test process that runs workers as
//! tasks each arm their own points.
//!
//! # Actions
//!
//! An action is a chain of steps separated by `->`, optionally preceded by a
//! `when(<arg>)` filter:
//!
//! ```text
//! action := [ "when(" arg ")" ] step { "->" step }
//! step   := [ percent "%" ] [ count "*" ] kind [ "(" argument ")" ]
//! ```
//!
//! | kind | effect |
//! |---|---|
//! | `off` | nothing; skips hits in a chain, as in `2*off->error` |
//! | `error[(message)]` | the site fails with `error triggered for injection point <name>` |
//! | `notice[(message)]` | logs `notice triggered for injection point <name>` and continues |
//! | `wait` | blocks the site until [`wakeup`] or [`detach`] |
//! | `sleep(ms)` | delays the site |
//! | `panic[(message)]` | panics in the calling task |
//! | `exit[(code)]` | ends the process at once, without cleanup (default code 1) |
//!
//! `error`, `notice` and `wait` behave as they do in PostgreSQL's
//! `injection_points_attach`; the other kinds are LakeSoul extensions.
//!
//! A step with `count*` fires that many times and then hands over to the
//! next step; a step without a count fires on every hit and must be the last.
//! When every step is used up the point stays attached but does nothing.
//! `percent%` makes a step fire on that share of hits only; a hit it does
//! not fire on passes and does not use up the count. `when(arg)` limits the
//! point to hits whose site argument equals `arg`; other hits pass and are
//! not counted. Sites pass, for example, the `namespace.table` they write, so
//! concurrent tests in one process can each fault their own table.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

/// Logging target of every fired action.
const TARGET: &str = "injection_point";

static GLOBAL: Registry = Registry::new();

/// Turns fault injection on for this process. There is no way back: a point
/// that fired may already have changed what the process did.
pub fn enable() {
    GLOBAL.enable();
}

/// Whether [`enable`] was called in this process.
pub fn is_enabled() -> bool {
    GLOBAL.is_enabled()
}

/// Attaches `action` to the point `name`, like PostgreSQL's
/// `injection_points_attach(name, action)`.
pub fn attach(name: &str, action: &str) -> Result<(), InjectionPointError> {
    GLOBAL.attach(name, action)
}

/// Attaches every `name=action` entry of a `;`-separated list, as read from
/// a start-up setting. Nothing is attached unless every entry is valid.
pub fn attach_all(spec: &str) -> Result<(), InjectionPointError> {
    GLOBAL.attach_all(spec)
}

/// Detaches the point `name` and releases its waiters.
pub fn detach(name: &str) -> Result<(), InjectionPointError> {
    GLOBAL.detach(name)
}

/// Releases every site waiting on the point `name`; fails when none waits,
/// like PostgreSQL's `injection_points_wakeup`.
pub fn wakeup(name: &str) -> Result<(), InjectionPointError> {
    GLOBAL.wakeup(name)
}

/// How many hits the attached point `name` has seen, `None` when it is not
/// attached.
pub fn calls(name: &str) -> Option<u64> {
    GLOBAL.calls(name)
}

/// Every attached point, ordered by name.
pub fn list() -> Vec<PointInfo> {
    GLOBAL.list()
}

/// Runs the point `name`. `arg` identifies what the site works on; it
/// appears in messages and is what `when(arg)` compares.
///
/// Returns the injected error of an `error` step; every other step returns
/// `Ok` once it is done (or never returns, for `panic` and `exit`).
pub async fn run(name: &str, arg: Option<&str>) -> Result<(), InjectedError> {
    GLOBAL.run(name, arg).await
}

/// An attached point, as [`list`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointInfo {
    pub name: String,
    /// The action as it was attached.
    pub action: String,
    pub calls: u64,
    /// Sites currently blocked in a `wait` step.
    pub waiters: usize,
}

/// The failure an `error` step injects into its site.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InjectedError {
    point: String,
    arg: Option<String>,
    message: Option<String>,
}

impl InjectedError {
    /// The name of the point that fired.
    pub fn point(&self) -> &str {
        &self.point
    }
}

impl fmt::Display for InjectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&triggered(
            "error",
            &self.point,
            self.arg.as_deref(),
            self.message.as_deref(),
        ))
    }
}

impl std::error::Error for InjectedError {}

impl From<InjectedError> for std::io::Error {
    fn from(error: InjectedError) -> Self {
        std::io::Error::other(error)
    }
}

/// Why a point could not be attached, detached or woken up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InjectionPointError {
    /// Fault injection was not enabled in this process.
    Disabled,
    InvalidName(String),
    InvalidAction { action: String, reason: String },
    /// A start-up entry without `=`.
    InvalidSetting(String),
    AlreadyAttached(String),
    NotAttached(String),
    NoWaiter(String),
}

impl fmt::Display for InjectionPointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("fault injection is not enabled in this process"),
            Self::InvalidName(name) => write!(
                f,
                "invalid injection point name \"{name}\": use letters, digits, '-', '_' or '.'"
            ),
            Self::InvalidAction { action, reason } => write!(
                f,
                "incorrect action \"{action}\" for injection point creation: {reason}"
            ),
            Self::InvalidSetting(entry) => write!(
                f,
                "invalid injection point setting \"{entry}\": expected name=action"
            ),
            Self::AlreadyAttached(name) => {
                write!(f, "injection point \"{name}\" already defined")
            }
            Self::NotAttached(name) => write!(f, "could not detach injection point \"{name}\""),
            Self::NoWaiter(name) => {
                write!(f, "could not find injection point {name} to wake up")
            }
        }
    }
}

impl std::error::Error for InjectionPointError {}

/// The points of one process. Only [`GLOBAL`] is used outside tests.
struct Registry {
    enabled: AtomicBool,
    points: RwLock<BTreeMap<String, Arc<Point>>>,
}

impl Registry {
    const fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            points: RwLock::new(BTreeMap::new()),
        }
    }

    fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    fn attach(&self, name: &str, action: &str) -> Result<(), InjectionPointError> {
        let point = self.prepare(name, action)?;
        self.insert(vec![point])
    }

    fn attach_all(&self, spec: &str) -> Result<(), InjectionPointError> {
        let mut points = Vec::new();
        for entry in split_top_level(spec, ";") {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let (name, action) = entry
                .split_once('=')
                .ok_or_else(|| InjectionPointError::InvalidSetting(entry.to_string()))?;
            points.push(self.prepare(name.trim(), action.trim())?);
        }
        self.insert(points)
    }

    fn prepare(&self, name: &str, action: &str) -> Result<Point, InjectionPointError> {
        if !self.is_enabled() {
            return Err(InjectionPointError::Disabled);
        }
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
        {
            return Err(InjectionPointError::InvalidName(name.to_string()));
        }
        let parsed =
            Action::parse(action).map_err(|reason| InjectionPointError::InvalidAction {
                action: action.to_string(),
                reason,
            })?;
        Ok(Point::new(name.to_string(), action.trim().to_string(), parsed))
    }

    /// Inserts every point or none of them.
    fn insert(&self, points: Vec<Point>) -> Result<(), InjectionPointError> {
        let mut attached = self.points.write().unwrap_or_else(PoisonError::into_inner);
        let mut names = BTreeSet::new();
        for point in &points {
            if attached.contains_key(&point.name) || !names.insert(point.name.as_str()) {
                return Err(InjectionPointError::AlreadyAttached(point.name.clone()));
            }
        }
        for point in points {
            attached.insert(point.name.clone(), Arc::new(point));
        }
        Ok(())
    }

    fn detach(&self, name: &str) -> Result<(), InjectionPointError> {
        let point = self
            .points
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name)
            .ok_or_else(|| InjectionPointError::NotAttached(name.to_string()))?;
        // A waiter holds the point; without a wakeup it would wait forever.
        point.release();
        Ok(())
    }

    fn wakeup(&self, name: &str) -> Result<(), InjectionPointError> {
        match self.point(name) {
            Some(point) if point.waiters.load(Ordering::SeqCst) > 0 => {
                point.release();
                Ok(())
            }
            _ => Err(InjectionPointError::NoWaiter(name.to_string())),
        }
    }

    fn calls(&self, name: &str) -> Option<u64> {
        self.point(name)
            .map(|point| point.calls.load(Ordering::Relaxed))
    }

    fn list(&self) -> Vec<PointInfo> {
        self.points
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .map(|point| PointInfo {
                name: point.name.clone(),
                action: point.text.clone(),
                calls: point.calls.load(Ordering::Relaxed),
                waiters: point.waiters.load(Ordering::SeqCst),
            })
            .collect()
    }

    fn point(&self, name: &str) -> Option<Arc<Point>> {
        self.points
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    async fn run(&self, name: &str, arg: Option<&str>) -> Result<(), InjectedError> {
        if !self.is_enabled() {
            return Ok(());
        }
        match self.point(name) {
            Some(point) => point.hit(arg).await,
            None => Ok(()),
        }
    }
}

struct Point {
    name: String,
    /// The action as attached, for listings.
    text: String,
    action: Action,
    progress: Mutex<Progress>,
    calls: AtomicU64,
    waiters: AtomicUsize,
    /// Bumped by every wakeup; a waiter returns once it changes.
    wakeups: tokio::sync::watch::Sender<u64>,
}

/// Where a point is in its chain of steps.
#[derive(Default)]
struct Progress {
    step: usize,
    /// Times the current step fired.
    fired: u64,
}

impl Point {
    fn new(name: String, text: String, action: Action) -> Self {
        Self {
            name,
            text,
            action,
            progress: Mutex::default(),
            calls: AtomicU64::new(0),
            waiters: AtomicUsize::new(0),
            wakeups: tokio::sync::watch::Sender::new(0),
        }
    }

    async fn hit(&self, arg: Option<&str>) -> Result<(), InjectedError> {
        if let Some(when) = &self.action.when
            && arg != Some(when.as_str())
        {
            return Ok(());
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        let Some(kind) = self.next() else {
            return Ok(());
        };
        match kind {
            Kind::Off => Ok(()),
            Kind::Error(message) => {
                let error = InjectedError {
                    point: self.name.clone(),
                    arg: arg.map(str::to_string),
                    message,
                };
                tracing::info!(target: TARGET, point = %self.name, "{error}");
                Err(error)
            }
            Kind::Notice(message) => {
                tracing::warn!(
                    target: TARGET,
                    point = %self.name,
                    "{}",
                    triggered("notice", &self.name, arg, message.as_deref())
                );
                Ok(())
            }
            Kind::Wait => {
                tracing::info!(
                    target: TARGET,
                    point = %self.name,
                    "{}",
                    triggered("wait", &self.name, arg, None)
                );
                self.wait().await;
                Ok(())
            }
            Kind::Sleep(delay) => {
                tracing::info!(
                    target: TARGET,
                    point = %self.name,
                    delay_ms = delay.as_millis(),
                    "{}",
                    triggered("sleep", &self.name, arg, None)
                );
                tokio::time::sleep(delay).await;
                Ok(())
            }
            Kind::Panic(message) => {
                panic!("{}", triggered("panic", &self.name, arg, message.as_deref()))
            }
            Kind::Exit(code) => {
                tracing::error!(
                    target: TARGET,
                    point = %self.name,
                    code,
                    "{}",
                    triggered("exit", &self.name, arg, None)
                );
                std::process::exit(code)
            }
        }
    }

    /// The step this hit fires, if any, advancing the chain.
    fn next(&self) -> Option<Kind> {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        let step = self.action.steps.get(progress.step)?;
        if let Some(percent) = step.percent
            && random_unit() * 100.0 >= percent
        {
            return None;
        }
        progress.fired += 1;
        if step.count.is_some_and(|count| progress.fired >= count) {
            progress.step += 1;
            progress.fired = 0;
        }
        Some(step.kind.clone())
    }

    async fn wait(&self) {
        let mut wakeups = self.wakeups.subscribe();
        let seen = *wakeups.borrow_and_update();
        self.waiters.fetch_add(1, Ordering::SeqCst);
        // Counted down on every exit, including a cancelled statement that
        // drops this future.
        let _waiting = Waiting(&self.waiters);
        let _ = wakeups.wait_for(|bumped| *bumped != seen).await;
    }

    fn release(&self) {
        self.wakeups
            .send_modify(|bumped| *bumped = bumped.wrapping_add(1));
    }
}

struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Action {
    when: Option<String>,
    steps: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq)]
struct Step {
    /// Share of hits the step fires on, in percent; `None` for every hit.
    percent: Option<f64>,
    /// Times the step fires before the next one takes over.
    count: Option<u64>,
    kind: Kind,
}

#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Off,
    Error(Option<String>),
    Notice(Option<String>),
    Wait,
    Sleep(Duration),
    Panic(Option<String>),
    Exit(i32),
}

impl Action {
    fn parse(text: &str) -> Result<Self, String> {
        let mut rest = text.trim();
        let mut when = None;
        if let Some(after) = rest.strip_prefix("when(") {
            let end = after
                .find(')')
                .ok_or_else(|| "when( has no closing parenthesis".to_string())?;
            let arg = after[..end].trim();
            if arg.is_empty() {
                return Err("when() needs an argument".to_string());
            }
            when = Some(arg.to_string());
            rest = after[end + 1..].trim_start();
        }
        let steps = split_top_level(rest, "->")
            .into_iter()
            .map(Step::parse)
            .collect::<Result<Vec<_>, _>>()?;
        if let Some((_, init)) = steps.split_last()
            && init.iter().any(|step| step.count.is_none())
        {
            return Err("only the last step may fire without a count".to_string());
        }
        Ok(Self { when, steps })
    }
}

impl Step {
    fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        if text.is_empty() {
            return Err("empty step".to_string());
        }
        let (head, argument) = match text.find('(') {
            Some(open) => {
                let inner = text[open + 1..]
                    .strip_suffix(')')
                    .ok_or_else(|| format!("\"{text}\" must end with ')'"))?;
                (&text[..open], Some(inner.trim()))
            }
            None => (text, None),
        };
        let (percent, head) = match head.split_once('%') {
            Some((percent, rest)) => {
                let percent: f64 = percent
                    .trim()
                    .parse()
                    .map_err(|_| format!("\"{}\" is not a percentage", percent.trim()))?;
                if !(0.0..=100.0).contains(&percent) {
                    return Err(format!("{percent}% is not between 0% and 100%"));
                }
                (Some(percent), rest)
            }
            None => (None, head),
        };
        let (count, head) = match head.split_once('*') {
            Some((count, rest)) => {
                let count: u64 = count
                    .trim()
                    .parse()
                    .map_err(|_| format!("\"{}\" is not a count", count.trim()))?;
                if count == 0 {
                    return Err("a count must be at least 1".to_string());
                }
                (Some(count), rest)
            }
            None => (None, head),
        };
        let message = || argument.filter(|text| !text.is_empty()).map(str::to_string);
        let no_argument = |kind: Kind, name: &str| match argument {
            None => Ok(kind),
            Some(_) => Err(format!("{name} takes no argument")),
        };
        let kind = match head.trim() {
            "off" => no_argument(Kind::Off, "off")?,
            "wait" => no_argument(Kind::Wait, "wait")?,
            "error" => Kind::Error(message()),
            "notice" => Kind::Notice(message()),
            "panic" => Kind::Panic(message()),
            "sleep" => {
                let millis = argument
                    .ok_or_else(|| "sleep needs a duration: sleep(<ms>)".to_string())?;
                let millis: u64 = millis
                    .parse()
                    .map_err(|_| format!("\"{millis}\" is not a number of milliseconds"))?;
                Kind::Sleep(Duration::from_millis(millis))
            }
            "exit" => Kind::Exit(match argument {
                None => 1,
                Some(code) => code
                    .parse()
                    .map_err(|_| format!("\"{code}\" is not an exit code"))?,
            }),
            other => {
                return Err(format!(
                    "unknown kind \"{other}\"; expected off, error, notice, wait, sleep, \
                     panic or exit"
                ));
            }
        };
        Ok(Self {
            percent,
            count,
            kind,
        })
    }
}

/// Splits `text` at each `separator` outside parentheses, so a message may
/// contain one.
fn split_top_level<'a>(text: &'a str, separator: &str) -> Vec<&'a str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    let mut index = 0;
    while index < text.len() {
        let rest = &text[index..];
        if rest.starts_with('(') {
            depth += 1;
        } else if rest.starts_with(')') {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && rest.starts_with(separator) {
            parts.push(&text[start..index]);
            index += separator.len();
            start = index;
            continue;
        }
        index += rest.chars().next().map_or(1, char::len_utf8);
    }
    parts.push(&text[start..]);
    parts
}

/// `<what> triggered for injection point <point> (<arg>): <message>`, the
/// PostgreSQL wording with LakeSoul's optional message.
fn triggered(what: &str, point: &str, arg: Option<&str>, message: Option<&str>) -> String {
    let mut text = format!("{what} triggered for injection point {point}");
    if let Some(arg) = arg {
        let _ = write!(text, " ({arg})");
    }
    if let Some(message) = message {
        let _ = write!(text, ": {message}");
    }
    text
}

/// A uniform value in `[0, 1)`. Each `RandomState` gets fresh SipHash keys,
/// which is random enough to pick the hits a percentage step fires on.
fn random_unit() -> f64 {
    let bits = RandomState::new().hash_one(0u8);
    (bits >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enabled() -> Registry {
        let registry = Registry::new();
        registry.enable();
        registry
    }

    fn leaked() -> &'static Registry {
        Box::leak(Box::new(enabled()))
    }

    fn kinds(text: &str) -> Vec<Kind> {
        Action::parse(text)
            .unwrap()
            .steps
            .into_iter()
            .map(|step| step.kind)
            .collect()
    }

    #[test]
    fn parses_postgres_actions_and_extensions() {
        assert_eq!(kinds("error"), [Kind::Error(None)]);
        assert_eq!(kinds(" notice "), [Kind::Notice(None)]);
        assert_eq!(kinds("wait"), [Kind::Wait]);
        assert_eq!(
            kinds("error(disk full)"),
            [Kind::Error(Some("disk full".into()))]
        );
        assert_eq!(kinds("sleep(250)"), [Kind::Sleep(Duration::from_millis(250))]);
        assert_eq!(kinds("exit"), [Kind::Exit(1)]);
        assert_eq!(kinds("exit(137)"), [Kind::Exit(137)]);
        assert_eq!(kinds("panic"), [Kind::Panic(None)]);

        let action = Action::parse("when(ns.t) 25%2*error(a -> b; c)->off").unwrap();
        assert_eq!(action.when.as_deref(), Some("ns.t"));
        assert_eq!(
            action.steps,
            [
                Step {
                    percent: Some(25.0),
                    count: Some(2),
                    kind: Kind::Error(Some("a -> b; c".into())),
                },
                Step {
                    percent: None,
                    count: None,
                    kind: Kind::Off,
                },
            ]
        );
    }

    #[test]
    fn rejects_malformed_actions() {
        for (action, reason) in [
            ("", "empty step"),
            ("explode", "unknown kind \"explode\""),
            ("sleep", "sleep needs a duration"),
            ("sleep(soon)", "not a number of milliseconds"),
            ("wait(1)", "wait takes no argument"),
            ("error(oops", "must end with ')'"),
            ("101%error", "not between 0% and 100%"),
            ("0*error", "at least 1"),
            ("error->off", "only the last step may fire without a count"),
            ("when()error", "when() needs an argument"),
            ("exit(x)", "not an exit code"),
        ] {
            let error = Action::parse(action).expect_err(action);
            assert!(error.contains(reason), "{action:?}: {error}");
        }
    }

    #[tokio::test]
    async fn disabled_registry_runs_nothing_and_refuses_to_attach() {
        let registry = Registry::new();
        assert_eq!(
            registry.attach("p", "error"),
            Err(InjectionPointError::Disabled)
        );
        assert_eq!(registry.run("p", None).await, Ok(()));
    }

    #[tokio::test]
    async fn error_fires_with_the_postgres_message() {
        let registry = enabled();
        assert_eq!(registry.run("p", None).await, Ok(()), "unattached");
        registry.attach("p", "error").unwrap();
        assert_eq!(
            registry.attach("p", "notice").unwrap_err().to_string(),
            "injection point \"p\" already defined"
        );
        let error = registry.run("p", None).await.unwrap_err();
        assert_eq!(error.to_string(), "error triggered for injection point p");
        assert_eq!(error.point(), "p");
        let error = registry.run("p", Some("ns.t")).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "error triggered for injection point p (ns.t)"
        );
        assert_eq!(registry.calls("p"), Some(2));

        registry.detach("p").unwrap();
        assert_eq!(registry.calls("p"), None);
        assert_eq!(registry.run("p", None).await, Ok(()));
        assert_eq!(
            registry.detach("p").unwrap_err().to_string(),
            "could not detach injection point \"p\""
        );
    }

    #[tokio::test]
    async fn counts_chain_steps_and_then_go_inert() {
        let registry = enabled();
        registry
            .attach("p", "2*off->1*error(second)->1*notice")
            .unwrap();
        let mut outcomes = Vec::new();
        for _ in 0..6 {
            outcomes.push(registry.run("p", None).await.is_err());
        }
        assert_eq!(outcomes, [false, false, true, false, false, false]);
        assert_eq!(registry.calls("p"), Some(6));
    }

    #[tokio::test]
    async fn percentages_fire_on_a_share_of_hits() {
        let registry = enabled();
        registry.attach("never", "0%error").unwrap();
        registry.attach("always", "100%error").unwrap();
        registry.attach("half", "50%error").unwrap();
        let mut half = 0;
        for _ in 0..400 {
            assert!(registry.run("never", None).await.is_ok());
            assert!(registry.run("always", None).await.is_err());
            half += usize::from(registry.run("half", None).await.is_err());
        }
        assert!((100..=300).contains(&half), "50% fired {half} of 400 times");
    }

    #[tokio::test]
    async fn when_limits_the_point_to_one_argument() {
        let registry = enabled();
        registry.attach("p", "when(ns.mine) error").unwrap();
        assert_eq!(registry.run("p", Some("ns.other")).await, Ok(()));
        assert_eq!(registry.run("p", None).await, Ok(()));
        assert!(registry.run("p", Some("ns.mine")).await.is_err());
        assert_eq!(registry.calls("p"), Some(1), "only matching hits count");
    }

    #[tokio::test]
    async fn wait_blocks_until_wakeup_or_detach() {
        let registry = leaked();
        registry.attach("p", "wait").unwrap();
        assert_eq!(
            registry.wakeup("p").unwrap_err().to_string(),
            "could not find injection point p to wake up"
        );
        let waiter = tokio::spawn(registry.run("p", None));
        while registry.list()[0].waiters == 0 {
            tokio::task::yield_now().await;
        }
        assert!(!waiter.is_finished());
        registry.wakeup("p").unwrap();
        assert_eq!(waiter.await.unwrap(), Ok(()));
        assert_eq!(registry.list()[0].waiters, 0);

        let waiter = tokio::spawn(registry.run("p", None));
        while registry.list()[0].waiters == 0 {
            tokio::task::yield_now().await;
        }
        registry.detach("p").unwrap();
        assert_eq!(waiter.await.unwrap(), Ok(()));
    }

    #[tokio::test]
    async fn a_cancelled_waiter_is_no_longer_counted() {
        let registry = enabled();
        registry.attach("p", "wait").unwrap();
        let waited =
            tokio::time::timeout(Duration::from_millis(20), registry.run("p", None)).await;
        assert!(waited.is_err(), "the wait should still be blocked");
        assert_eq!(registry.list()[0].waiters, 0);
    }

    #[tokio::test]
    async fn panic_unwinds_the_calling_task() {
        let registry = leaked();
        registry.attach("p", "panic(boom)").unwrap();
        let panicked = tokio::spawn(registry.run("p", Some("x")))
            .await
            .unwrap_err();
        let payload = panicked.into_panic();
        let message = payload.downcast_ref::<String>().unwrap();
        assert_eq!(message, "panic triggered for injection point p (x): boom");
    }

    #[test]
    fn attach_all_is_all_or_nothing() {
        let registry = enabled();
        registry
            .attach_all(" a=error ; b = when(x) 1*sleep(5)->notice(semi;colon) ;")
            .unwrap();
        let listed: Vec<_> = registry
            .list()
            .into_iter()
            .map(|point| (point.name, point.action))
            .collect();
        assert_eq!(
            listed,
            [
                ("a".to_string(), "error".to_string()),
                (
                    "b".to_string(),
                    "when(x) 1*sleep(5)->notice(semi;colon)".to_string()
                ),
            ]
        );

        assert!(matches!(
            registry.attach_all("c=error;d=explode"),
            Err(InjectionPointError::InvalidAction { .. })
        ));
        assert_eq!(
            registry.attach_all("c=error;missing"),
            Err(InjectionPointError::InvalidSetting("missing".into()))
        );
        assert_eq!(
            registry.attach_all("c=error;a=off"),
            Err(InjectionPointError::AlreadyAttached("a".into()))
        );
        assert_eq!(registry.list().len(), 2, "no partial attachment");
        assert_eq!(
            registry.attach("bad name", "error"),
            Err(InjectionPointError::InvalidName("bad name".into()))
        );
    }
}

//! Incremental reader for the local rollout named by Codex's SessionStart hook.
//! Rollout content stays private. Only typed lifecycle fields leave this module.

use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::Deserialize;

use crate::api::schema::{AgentMode, AgentTurnOutcome, PaneAgentLifecycle};

const POLL_INTERVAL: Duration = Duration::from_millis(150);
const MAX_RECORD_BYTES: usize = 256 * 1024;
const MAX_POLL_BYTES: usize = 256 * 1024;
const SESSION_START_WINDOW: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct CodexRollout {
    root: PathBuf,
    path: PathBuf,
    session_id: String,
    file: Option<File>,
    offset: u64,
    bound_at: SystemTime,
    last_poll: Option<Instant>,
    partial: Vec<u8>,
    discarding: bool,
    disabled: bool,
    current: PaneAgentLifecycle,
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "payload", rename_all = "snake_case")]
enum Record {
    SessionMeta { id: String },
    EventMsg(TurnEvent),
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum TurnEvent {
    #[serde(rename = "task_started", alias = "turn_started")]
    Started {
        turn_id: String,
        collaboration_mode_kind: Option<AgentMode>,
        started_at: Option<u64>,
    },
    #[serde(rename = "task_complete", alias = "turn_complete")]
    Completed {
        turn_id: String,
        error: Option<serde::de::IgnoredAny>,
    },
    TurnAborted {
        turn_id: Option<String>,
    },
}

impl CodexRollout {
    pub(crate) fn bind(root: &Path, path: &Path, session_id: String) -> Option<Self> {
        let uuid = uuid::Uuid::parse_str(&session_id).ok()?;
        let expected_suffix = format!("-{uuid}.jsonl");
        let filename = path.file_name()?.to_str()?;
        if !filename.starts_with("rollout-") || !filename.ends_with(&expected_suffix) {
            return None;
        }
        // SessionStart can precede the first write, including creation of
        // the sessions directory and its date subdirectories.
        let canonical_root = root.parent()?.canonicalize().ok()?.join(root.file_name()?);
        let relative = path
            .strip_prefix(root)
            .or_else(|_| path.strip_prefix(&canonical_root))
            .ok()?;
        if !relative
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
        {
            return None;
        }
        let path = canonical_root.join(relative);
        let baseline = match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => metadata.len(),
            Ok(_) => return None,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(_) => return None,
        };
        Some(Self {
            root: canonical_root,
            path,
            session_id,
            file: None,
            offset: baseline,
            bound_at: SystemTime::now(),
            last_poll: None,
            partial: Vec::new(),
            discarding: false,
            disabled: false,
            current: PaneAgentLifecycle::default(),
        })
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    fn is_due(&self, now: Instant) -> bool {
        !self.disabled
            && self
                .last_poll
                .is_none_or(|last| now.duration_since(last) >= POLL_INTERVAL)
    }

    pub(crate) fn poll(&mut self, now: Instant) -> Option<PaneAgentLifecycle> {
        if !self.is_due(now) {
            return None;
        }
        self.last_poll = Some(now);
        let previous = self.current.clone();
        if self.file.is_none() {
            self.open()?;
        }
        let mut chunk = [0; 16 * 1024];
        for _ in 0..MAX_POLL_BYTES / chunk.len() {
            let file = self.file.as_mut()?;
            let count = file.read(&mut chunk).ok()?;
            if count == 0 {
                if file
                    .metadata()
                    .is_ok_and(|metadata| metadata.len() < self.offset)
                {
                    self.disabled = true;
                    self.partial.clear();
                }
                break;
            }
            self.offset += count as u64;
            for line in chunk[..count].split_inclusive(|byte| *byte == b'\n') {
                let complete = line.ends_with(b"\n");
                if self.partial.len() + line.len() > MAX_RECORD_BYTES {
                    self.discarding = true;
                    self.partial.clear();
                }
                if !self.discarding {
                    self.partial.extend_from_slice(line);
                }
                if complete {
                    if let Ok(Record::EventMsg(event)) = serde_json::from_slice(&self.partial) {
                        self.apply(event);
                    }
                    self.partial.clear();
                    self.discarding = false;
                }
            }
        }
        (self.current != previous).then(|| self.current.clone())
    }

    fn open(&mut self) -> Option<()> {
        let root = self.root.canonicalize().ok()?;
        let parent = self.path.parent()?.canonicalize().ok()?;
        if !parent.starts_with(&root) {
            self.disabled = true;
            return None;
        }
        if !fs::symlink_metadata(&self.path).ok()?.is_file() {
            self.disabled = true;
            return None;
        }
        let mut file = File::open(&self.path).ok()?;
        let mut header = Vec::new();
        use std::io::{BufRead, BufReader};
        BufReader::new((&mut file).take(MAX_RECORD_BYTES as u64))
            .read_until(b'\n', &mut header)
            .ok()?;
        if !header.ends_with(b"\n") {
            self.disabled = header.len() == MAX_RECORD_BYTES;
            return None;
        }
        if !matches!(serde_json::from_slice(&header), Ok(Record::SessionMeta { id }) if id == self.session_id)
        {
            self.disabled = true;
            return None;
        }
        if self.offset > header.len() as u64 {
            self.read_in_flight_start(&mut file, header.len() as u64)?;
            file.seek(SeekFrom::Start(self.offset - 1)).ok()?;
            let mut last = [0];
            file.read_exact(&mut last).ok()?;
            self.discarding = last[0] != b'\n';
        }
        self.offset = self.offset.max(header.len() as u64);
        file.seek(SeekFrom::Start(self.offset)).ok()?;
        self.file = Some(file);
        Some(())
    }

    // Codex can append task_started immediately before invoking SessionStart.
    // Correlate that in-flight start without replaying an existing outcome.
    fn read_in_flight_start(&mut self, file: &mut File, header_end: u64) -> Option<()> {
        let bound_at = self.bound_at.duration_since(UNIX_EPOCH).ok()?.as_secs();
        let mut start = self
            .offset
            .saturating_sub(MAX_RECORD_BYTES as u64)
            .max(header_end);
        if start > header_end {
            start -= 1;
        }
        file.seek(SeekFrom::Start(start)).ok()?;
        let mut tail = Vec::new();
        file.take(self.offset - start).read_to_end(&mut tail).ok()?;
        let mut started = None;
        for line in tail
            .split_inclusive(|byte| *byte == b'\n')
            .filter(|line| line.ends_with(b"\n"))
        {
            let Ok(Record::EventMsg(event)) = serde_json::from_slice(line) else {
                continue;
            };
            match event {
                TurnEvent::Started { started_at, .. } => {
                    started = started_at
                        .filter(|when| {
                            *when <= bound_at && bound_at - *when <= SESSION_START_WINDOW.as_secs()
                        })
                        .map(|_| event);
                }
                TurnEvent::Completed { ref turn_id, .. }
                | TurnEvent::TurnAborted {
                    turn_id: Some(ref turn_id),
                } if matches!(&started, Some(TurnEvent::Started { turn_id: active, .. }) if active == turn_id) =>
                {
                    started = None;
                }
                _ => {}
            }
        }
        if let Some(event) = started {
            self.apply(event);
        }
        Some(())
    }

    fn apply(&mut self, event: TurnEvent) {
        match event {
            TurnEvent::Started {
                turn_id,
                collaboration_mode_kind,
                ..
            } if uuid::Uuid::parse_str(&turn_id).is_ok()
                && self.current.turn_id.as_ref() != Some(&turn_id) =>
            {
                self.current = PaneAgentLifecycle {
                    mode: collaboration_mode_kind,
                    turn_id: Some(turn_id),
                    ..Default::default()
                };
            }
            TurnEvent::Completed { turn_id, error }
                if self.current.turn_id.as_ref() == Some(&turn_id)
                    && self.current.outcome.is_none() =>
            {
                self.current.outcome = Some(if error.is_some() {
                    AgentTurnOutcome::Failed
                } else {
                    AgentTurnOutcome::Succeeded
                });
            }
            TurnEvent::TurnAborted {
                turn_id: Some(turn_id),
            } if self.current.turn_id.as_ref() == Some(&turn_id)
                && self.current.outcome.is_none() =>
            {
                self.current.outcome = Some(AgentTurnOutcome::Interrupted);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SESSION: &str = "11111111-1111-4111-8111-111111111111";
    const OLD: &str = "22222222-2222-4222-8222-222222222222";
    const TURN: &str = "33333333-3333-4333-8333-333333333333";
    const NEXT: &str = "44444444-4444-4444-8444-444444444444";

    struct TempDirectory(PathBuf);

    impl TempDirectory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("herdr-rollout-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn event(kind: &str, turn: &str, fields: &str) -> String {
        format!("{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"{kind}\",\"turn_id\":\"{turn}\"{fields}}}}}\n")
    }

    fn history() -> String {
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{SESSION}\"}}}}\n")
            + &event("task_started", OLD, "")
            + &event(
                "task_complete",
                OLD,
                ",\"last_agent_message\":\"old history\"",
            )
    }

    #[test]
    fn rollout_ignores_history_and_correlates_partial_terminal_records() {
        use std::io::Write;
        let temp = TempDirectory::new();
        let path = temp
            .0
            .join(format!("rollout-2026-12-07T15-00-00-{SESSION}.jsonl"));
        fs::write(&path, history()).unwrap();
        let mut rollout = CodexRollout::bind(&temp.0, &path, SESSION.into()).unwrap();
        let now = Instant::now();
        assert_eq!(rollout.poll(now), None);
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        write!(
            file,
            "{}",
            event(
                "task_started",
                TURN,
                ",\"collaboration_mode_kind\":\"plan\""
            )
        )
        .unwrap();
        write!(file, "{}", event("task_complete", OLD, "")).unwrap();
        let end = event(
            "task_complete",
            TURN,
            ",\"last_agent_message\":\"private plan\"",
        );
        write!(file, "{}", end.trim_end()).unwrap();
        let working = rollout.poll(now + POLL_INTERVAL).unwrap();
        assert_eq!(working.turn_id.as_deref(), Some(TURN));
        assert_eq!(working.mode, Some(AgentMode::Plan));
        assert_eq!(working.outcome, None);
        writeln!(file).unwrap();
        let completed = rollout.poll(now + POLL_INTERVAL * 2).unwrap();
        assert_eq!(completed.outcome, Some(AgentTurnOutcome::Succeeded));
        assert!(!serde_json::to_string(&completed)
            .unwrap()
            .contains("private plan"));
        write!(file, "{}", event("task_complete", TURN, "")).unwrap();
        assert_eq!(rollout.poll(now + POLL_INTERVAL * 3), None);
        write!(
            file,
            "{}{}",
            event("task_started", NEXT, ""),
            event(
                "task_complete",
                NEXT,
                ",\"error\":{\"message\":\"private error\"}"
            )
        )
        .unwrap();
        let failed = rollout.poll(now + POLL_INTERVAL * 4).unwrap();
        assert_eq!(failed.outcome, Some(AgentTurnOutcome::Failed));
        assert_eq!(failed.turn_id.as_deref(), Some(NEXT));
    }

    #[test]
    fn session_start_correlates_the_first_turn_without_replaying_history() {
        let temp = TempDirectory::new();
        let path = temp
            .0
            .join(format!("rollout-2026-12-07T15-00-00-{SESSION}.jsonl"));
        let now_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let started = event("task_started", TURN, &format!(",\"started_at\":{now_unix}"));
        fs::write(&path, history() + &started).unwrap();
        let mut rollout = CodexRollout::bind(&temp.0, &path, SESSION.into()).unwrap();
        let now = Instant::now();
        let initial = rollout.poll(now).unwrap();
        assert_eq!(initial.turn_id.as_deref(), Some(TURN));
        assert_eq!(initial.outcome, None);

        fs::write(
            &path,
            history() + &started + &event("task_complete", TURN, ""),
        )
        .unwrap();
        assert_eq!(
            rollout.poll(now + POLL_INTERVAL).unwrap().outcome,
            Some(AgentTurnOutcome::Succeeded),
        );
        let mut resumed = CodexRollout::bind(&temp.0, &path, SESSION.into()).unwrap();
        assert_eq!(resumed.poll(now), None);
    }

    #[test]
    fn rollout_verifies_session_header_and_waits_for_a_new_lazy_file() {
        let temp = TempDirectory::new();
        let root = temp.0.join("sessions");
        let path = root
            .join("2026/12/07")
            .join(format!("rollout-2026-12-07T15-00-00-{SESSION}.jsonl"));
        let mut rollout = CodexRollout::bind(&root, &path, SESSION.into()).unwrap();
        let now = Instant::now();
        assert_eq!(rollout.poll(now), None);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let header = history().lines().next().unwrap().to_owned();
        fs::write(
            &path,
            format!(
                "{header}\n{}{}",
                event("task_started", TURN, ""),
                event("turn_aborted", TURN, "")
            ),
        )
        .unwrap();
        assert_eq!(
            rollout.poll(now + POLL_INTERVAL).unwrap().outcome,
            Some(AgentTurnOutcome::Interrupted),
        );
        let mut wrong = CodexRollout::bind(&root, &path, SESSION.into()).unwrap();
        fs::write(&path, history().replace(SESSION, OLD)).unwrap();
        assert_eq!(wrong.poll(now), None);
        assert!(wrong.disabled);
        assert!(CodexRollout::bind(&root, &path, OLD.into()).is_none());
    }
}

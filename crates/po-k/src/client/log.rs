//! A session's event log on the client: append-only JSON lines.
//!
//! The client numbers events and writes them here before anything is sent, so
//! a lost connection or a restarted server loses nothing: the server says what
//! it has and the link reads on from there.

use anyhow::{Context, Result};
use pok_proto::{Event, StatusFold};
use serde_json::Value;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Events kept in memory; older ones are read back from the file.
const TAIL: usize = 500;

pub struct EventLog {
    path: PathBuf,
    file: File,
    last_seq: i64,
    tail: VecDeque<Event>,
    fold: StatusFold,
}

impl EventLog {
    pub fn open(path: &Path) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("opening {}", path.display()))?;
        let mut last_seq = 0;
        let mut tail = VecDeque::new();
        let mut fold = StatusFold::default();
        let mut good = 0u64;
        let mut reader = BufReader::new(&mut file);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = reader.read_until(b'\n', &mut line)?;
            // A crash can leave half a line at the end; everything before it
            // is intact.
            let Some(ev) = (n > 0 && line.ends_with(b"\n")).then(|| serde_json::from_slice::<Event>(&line).ok()).flatten() else { break };
            good += n as u64;
            last_seq = ev.seq;
            fold.apply(ev.seq, &ev.kind, &ev.payload);
            push(&mut tail, ev);
        }
        drop(reader);
        if file.metadata()?.len() > good {
            tracing::warn!(path = %path.display(), "event log had an incomplete tail; cut");
            file.set_len(good)?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self { path: path.into(), file, last_seq, tail, fold })
    }

    pub fn last_seq(&self) -> i64 {
        self.last_seq
    }

    /// The session's status after the last event.
    pub fn status(&self) -> &StatusFold {
        &self.fold
    }

    pub fn append(&mut self, kind: &str, payload: Value) -> Result<i64> {
        let ev = Event { seq: self.last_seq + 1, ts: crate::util::now_iso(), kind: kind.into(), payload };
        let mut line = serde_json::to_vec(&ev)?;
        line.push(b'\n');
        self.file.write_all(&line).with_context(|| format!("writing {}", self.path.display()))?;
        self.last_seq = ev.seq;
        self.fold.apply(ev.seq, &ev.kind, &ev.payload);
        push(&mut self.tail, ev);
        Ok(self.last_seq)
    }

    /// Never hand out a `seq` the server already stored (the log can be behind
    /// after a power cut).
    pub fn skip_to(&mut self, seq: i64) {
        self.last_seq = self.last_seq.max(seq);
    }

    /// Up to `limit` events after `seq`.
    pub fn since(&self, seq: i64, limit: usize) -> Result<Vec<Event>> {
        if seq >= self.last_seq {
            return Ok(Vec::new());
        }
        if self.tail.front().is_some_and(|e| e.seq <= seq + 1) {
            return Ok(self.tail.iter().filter(|e| e.seq > seq).take(limit).cloned().collect());
        }
        let mut out = Vec::new();
        for line in BufReader::new(File::open(&self.path)?).lines() {
            let Ok(ev) = serde_json::from_str::<Event>(&line?) else { break };
            if ev.seq > seq {
                out.push(ev);
                if out.len() == limit {
                    break;
                }
            }
        }
        Ok(out)
    }
}

fn push(tail: &mut VecDeque<Event>, ev: Event) {
    if tail.len() == TAIL {
        tail.pop_front();
    }
    tail.push_back(ev);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn appends_number_and_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("events.jsonl");
        let mut l = EventLog::open(&p).unwrap();
        assert_eq!(l.append("a", json!({})).unwrap(), 1);
        assert_eq!(l.append("b", json!({ "x": "line\nbreak" })).unwrap(), 2);
        drop(l);
        let mut l = EventLog::open(&p).unwrap();
        assert_eq!(l.last_seq(), 2);
        assert!(!l.status().in_turn());
        l.append("user_prompt", json!({})).unwrap();
        drop(l);
        let mut l = EventLog::open(&p).unwrap();
        assert!(l.status().in_turn(), "the status survives a reopen");
        assert_eq!(l.append("c", json!({})).unwrap(), 4);
        let kinds: Vec<_> = l.since(1, 10).unwrap().into_iter().map(|e| e.kind).collect();
        assert_eq!(kinds, ["b", "user_prompt", "c"]);
        assert!(l.since(4, 10).unwrap().is_empty());
    }

    #[test]
    fn a_half_written_line_is_cut() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("events.jsonl");
        let mut l = EventLog::open(&p).unwrap();
        l.append("a", json!({})).unwrap();
        drop(l);
        OpenOptions::new().append(true).open(&p).unwrap().write_all(br#"{"seq":2,"ts":"#).unwrap();
        let mut l = EventLog::open(&p).unwrap();
        assert_eq!(l.append("b", json!({})).unwrap(), 2);
        drop(l);
        assert_eq!(EventLog::open(&p).unwrap().since(0, 10).unwrap().len(), 2);
    }

    #[test]
    fn old_events_come_from_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut l = EventLog::open(&dir.path().join("e")).unwrap();
        for _ in 0..TAIL + 50 {
            l.append("k", json!({})).unwrap();
        }
        let page = l.since(0, 10).unwrap();
        assert_eq!((page[0].seq, page.len()), (1, 10));
        assert_eq!(l.since(TAIL as i64, 1000).unwrap().len(), 50);
    }

    #[test]
    fn never_reuses_numbers_the_server_has() {
        let dir = tempfile::tempdir().unwrap();
        let mut l = EventLog::open(&dir.path().join("e")).unwrap();
        l.append("a", json!({})).unwrap();
        l.skip_to(9);
        assert_eq!(l.append("b", json!({})).unwrap(), 10);
        l.skip_to(3);
        assert_eq!(l.last_seq(), 10);
        assert_eq!(l.since(1, 10).unwrap().len(), 1);
    }
}

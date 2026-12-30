use std::collections::BTreeMap;

use anyhow::Result;
use base64::Engine as _;
use uuid::Uuid;

use crate::events::{
    ServerWireEvent, TaskRecord, TaskSource, TaskState, TaskStateFile, TaskStateMutation,
    TaskStateMutationChunk, TaskStateSnapshot, unix_now_sec, MAX_DATACHANNEL_EVENT_BYTES,
    MAX_SPOKEN_SUMMARY_BYTES,
};

const CHUNK_RAW_BYTES: usize = 36_000; // Base64 expands 36 KB -> 48 KB (< 64 KiB DataChannel cap)
pub(crate) const SUPERSEDED_REASON: &str = "Superseded by a new instruction";

/// Monotonic server-side task, note-file, and history-item store enforcing Skydive `TaskStateMutation` wire invariants:
/// 1. `base_revision` increments strictly by `+1` on every mutation.
/// 2. At most ONE task has `state == TaskState::Active` at any time.
/// 3. `TaskSource::SpokenSummary` `request` is safely UTF-8 truncated to `<= 512` bytes.
/// 4. Mutations exceeding `64 KiB` on the wire are split into `TaskStateMutationChunk` frames.
#[derive(Debug, Clone)]
pub struct TaskStateStore {
    revision: u64,
    next_task_id: u64,
    tasks: BTreeMap<u64, TaskRecord>,
    files: BTreeMap<String, TaskStateFile>,
    items: BTreeMap<String, serde_json::Value>,
}

impl Default for TaskStateStore {
    fn default() -> Self {
        Self::new(None)
    }
}

impl TaskStateStore {
    pub fn new(initial: Option<&TaskStateSnapshot>) -> Self {
        Self::new_with_checkpoint(initial, None)
    }

    /// Initialize from either a full `TaskStateSnapshot` or a resumed `TaskStateCheckpoint` revision
    /// so `session.created` and subsequent `memory.update` `base_revision` match `Skydive.app`'s store!
    pub fn new_with_checkpoint(
        initial: Option<&TaskStateSnapshot>,
        checkpoint_revision: Option<u64>,
    ) -> Self {
        match (initial, checkpoint_revision) {
            (Some(snap), _) => {
                let mut tasks = BTreeMap::new();
                let mut max_id = 0u64;
                for mut t in snap.tasks.clone() {
                    sanitize_task(&mut t);
                    max_id = max_id.max(t.id);
                    tasks.insert(t.id, t);
                }
                let mut files = BTreeMap::new();
                for f_val in &snap.files {
                    if let Ok(f) = serde_json::from_value::<TaskStateFile>(f_val.clone()) {
                        files.insert(f.id.clone(), f);
                    }
                }
                let mut items = BTreeMap::new();
                for it_val in &snap.items {
                    if let Some(id) = it_val.get("id").and_then(|v| v.as_str()) {
                        items.insert(id.to_string(), it_val.clone());
                    }
                }
                let next_task_id = snap.next_task_id.max(max_id + 1).max(1);
                Self {
                    revision: snap.revision,
                    next_task_id,
                    tasks,
                    files,
                    items,
                }
            }
            (None, Some(rev)) => Self {
                revision: rev,
                next_task_id: rev.saturating_add(1).max(1),
                tasks: BTreeMap::new(),
                files: BTreeMap::new(),
                items: BTreeMap::new(),
            },
            (None, None) => Self {
                revision: 0,
                next_task_id: 1,
                tasks: BTreeMap::new(),
                files: BTreeMap::new(),
                items: BTreeMap::new(),
            },
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn next_task_id(&self) -> u64 {
        self.next_task_id
    }

    pub fn allocate_task_id(&mut self) -> u64 {
        let id = self.next_task_id;
        self.next_task_id += 1;
        id
    }

    pub fn tasks(&self) -> &BTreeMap<u64, TaskRecord> {
        &self.tasks
    }

    pub fn files(&self) -> &BTreeMap<String, TaskStateFile> {
        &self.files
    }

    pub fn items(&self) -> &BTreeMap<String, serde_json::Value> {
        &self.items
    }

    pub fn active_task(&self) -> Option<&TaskRecord> {
        self.tasks.values().find(|t| t.state == TaskState::Active)
    }

    /// Upsert `task` (demoting any other currently `Active` task to `Queued` if `task.state == Active`)
    /// and return `(new_revision, wire_events_to_send)`.
    pub fn upsert_task(
        &mut self,
        task: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        self.install_task(task, origin_event_id, TaskState::Queued, None)
    }

    /// Like `upsert_task`, but an `Active` `task` closes the one it displaces as superseded.
    /// Both changes share one revision, so clients never see a queued or idle state between them.
    pub(crate) fn replace_task(
        &mut self,
        task: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        self.install_task(task, origin_event_id, TaskState::Done, Some(SUPERSEDED_REASON))
    }

    fn install_task(
        &mut self,
        mut task: TaskRecord,
        origin_event_id: Option<String>,
        displaced_state: TaskState,
        displaced_reason: Option<&str>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        sanitize_task(&mut task);
        if task.id >= self.next_task_id {
            self.next_task_id = task.id + 1;
        }

        let now = unix_now_sec();
        let mut upserts = Vec::new();

        if task.state == TaskState::Active {
            for existing in self.tasks.values_mut() {
                if existing.id != task.id && existing.state == TaskState::Active {
                    existing.state = displaced_state;
                    if let Some(reason) = displaced_reason {
                        existing.reason = Some(reason.to_owned());
                    }
                    existing.changed = Some(now);
                    existing.deactivated = Some(now);
                    upserts.push(existing.clone());
                }
            }
        }

        task.changed = Some(now);
        self.tasks.insert(task.id, task.clone());
        upserts.push(task);

        self.commit_mutation(
            origin_event_id,
            upserts,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    }

    pub fn finish_task(
        &mut self,
        task_id: u64,
        origin_event_id: Option<String>,
    ) -> Result<Option<(u64, Vec<ServerWireEvent>)>> {
        self.finish_with_reason(task_id, origin_event_id, None)
    }

    pub(crate) fn finish_with_reason(
        &mut self,
        task_id: u64,
        origin_event_id: Option<String>,
        reason: Option<&str>,
    ) -> Result<Option<(u64, Vec<ServerWireEvent>)>> {
        let Some(mut existing) = self.tasks.get(&task_id).cloned() else {
            return Ok(None);
        };
        let now = unix_now_sec();
        existing.state = TaskState::Done;
        if let Some(message) = reason {
            existing.reason = Some(message.to_owned());
        }
        existing.changed = Some(now);
        existing.deactivated = Some(now);
        let res = self.upsert_task(existing, origin_event_id)?;
        Ok(Some(res))
    }

    pub fn delete_task(
        &mut self,
        task_id: u64,
        origin_event_id: Option<String>,
    ) -> Result<Option<(u64, Vec<ServerWireEvent>)>> {
        if self.tasks.remove(&task_id).is_none() {
            return Ok(None);
        }
        let res = self.commit_mutation(
            origin_event_id,
            Vec::new(),
            vec![task_id],
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )?;
        Ok(Some(res))
    }

    /// Upsert a `TaskStateFile` (`upsert_files` in `memory.update` for `SkydiveNotesWindow`).
    pub fn upsert_file(
        &mut self,
        mut file: TaskStateFile,
        origin_event_id: Option<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        if let Some(prev) = self.files.get(&file.id) {
            if file.revision <= prev.revision {
                file.revision = prev.revision + 1;
            }
        } else if file.revision == 0 {
            file.revision = 1;
        }
        let val = serde_json::to_value(&file)?;
        self.files.insert(file.id.clone(), file);
        self.commit_mutation(
            origin_event_id,
            Vec::new(),
            Vec::new(),
            vec![val],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    }

    /// Convenience helper to upsert a UTF-8 Markdown note file into `upsert_files` (auto-incrementing `revision`).
    pub fn upsert_markdown_note(
        &mut self,
        file_id: impl Into<String>,
        owner_task_id: Option<u64>,
        markdown: &str,
        origin_event_id: Option<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        let id = file_id.into();
        let next_rev = self
            .files
            .get(&id)
            .map(|f| f.revision + 1)
            .unwrap_or(1);
        let file = TaskStateFile::from_markdown_note(id, owner_task_id, next_rev, markdown);
        self.upsert_file(file, origin_event_id)
    }

    pub fn delete_file(
        &mut self,
        file_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<(u64, Vec<ServerWireEvent>)>> {
        if self.files.remove(file_id).is_none() {
            return Ok(None);
        }
        let res = self.commit_mutation(
            origin_event_id,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![file_id.to_string()],
            Vec::new(),
            Vec::new(),
        )?;
        Ok(Some(res))
    }

    pub fn upsert_item(
        &mut self,
        item: serde_json::Value,
        origin_event_id: Option<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
            self.items.insert(id.to_string(), item.clone());
        }
        self.commit_mutation(
            origin_event_id,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![item],
            Vec::new(),
        )
    }

    pub fn delete_item(
        &mut self,
        item_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<(u64, Vec<ServerWireEvent>)>> {
        self.items.remove(item_id);
        let res = self.commit_mutation(
            origin_event_id,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![item_id.to_string()],
        )?;
        Ok(Some(res))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_mutation(
        &mut self,
        origin_event_id: Option<String>,
        upsert_tasks: Vec<TaskRecord>,
        delete_task_ids: Vec<u64>,
        upsert_files: Vec<serde_json::Value>,
        delete_file_ids: Vec<String>,
        upsert_items: Vec<serde_json::Value>,
        delete_item_ids: Vec<String>,
    ) -> Result<(u64, Vec<ServerWireEvent>)> {
        let base_revision = self.revision;
        self.revision += 1;
        let mutation = TaskStateMutation {
            update_id: format!("upd_{}", Uuid::new_v4().simple()),
            base_revision,
            origin_event_id,
            next_task_id: self.next_task_id,
            upsert_tasks,
            delete_task_ids,
            upsert_files,
            delete_file_ids,
            upsert_items,
            delete_item_ids,
        };
        let events = encode_mutation_events(mutation)?;
        Ok((self.revision, events))
    }
}

pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn sanitize_task(task: &mut TaskRecord) {
    if task.source == TaskSource::SpokenSummary && task.request.len() > MAX_SPOKEN_SUMMARY_BYTES {
        task.request = truncate_utf8_bytes(&task.request, MAX_SPOKEN_SUMMARY_BYTES);
    }
}

pub fn encode_mutation_events(mutation: TaskStateMutation) -> Result<Vec<ServerWireEvent>> {
    let direct = ServerWireEvent::MemoryUpdate {
        update: Some(mutation.clone()),
        chunk: None,
    };
    let direct_json = serde_json::to_vec(&direct)?;
    if direct_json.len() <= MAX_DATACHANNEL_EVENT_BYTES {
        return Ok(vec![direct]);
    }

    let raw = serde_json::to_vec(&mutation)?;
    let total_chunks = raw.len().div_ceil(CHUNK_RAW_BYTES).max(1);
    let mut out = Vec::with_capacity(total_chunks);
    for (idx, slice) in raw.chunks(CHUNK_RAW_BYTES).enumerate() {
        let b64 = base64::engine::general_purpose::STANDARD.encode(slice);
        out.push(ServerWireEvent::MemoryUpdate {
            update: None,
            chunk: Some(TaskStateMutationChunk {
                update_id: mutation.update_id.clone(),
                chunk_index: idx,
                chunk_count: total_chunks,
                data: b64,
            }),
        });
    }
    Ok(out)
}

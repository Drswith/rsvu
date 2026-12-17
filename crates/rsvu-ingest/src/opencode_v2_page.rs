//! Short-transaction bounded keyset pagination over OpenCode v2 `session_message`
//! and `session_part` tables (`DRS-212`).

use rusqlite::{Connection, params};
use serde_json::Value;

use rsvu_core::SessionId;
use rsvu_storage::{
    ExternalRow, ExternalSqlErr, SqlKeyValue, classify_external_sql_err, hash_external_row_fields,
};

use crate::opencode_v2::OpencodeDetectedSchema;

/// Stateful keyset pagination cursor for streaming OpenCode v2 messages and parts across
/// bounded short read-only transactions.
#[derive(Debug, Clone, Default)]
pub struct OpencodeV2PageCursor {
    session_filter: Option<SessionId>,
    after_msg: Option<(String, i64, String)>,
    resume_msg: Option<ResumeV2Message>,
    eof: bool,
}

impl OpencodeV2PageCursor {
    /// Creates a new cursor for scanning either all sessions (`None`) or a single session (`Some`).
    #[must_use]
    pub fn new(session_filter: Option<SessionId>) -> Self {
        Self {
            session_filter,
            after_msg: None,
            resume_msg: None,
            eof: false,
        }
    }

    /// Creates a cursor scoped to one OpenCode session identifier.
    #[must_use]
    pub fn for_session(session_id: SessionId) -> Self {
        Self::new(Some(session_id))
    }
}

#[derive(Debug, Clone)]
struct ResumeV2Message {
    sid: String,
    order_key: i64,
    mid: String,
    time_created: i64,
    data: String,
    has_parts: bool,
    last_ordinal: i64,
}

struct FetchedV2Msg {
    mid: String,
    sid: String,
    msg_type: String,
    order_key: i64,
    time_created: i64,
    data: String,
}

/// Reads the next bounded page of OpenCode v2 rows (`user` messages, `session_part` rows,
/// or inline `session_message.data.content` fallback blocks) within one short read-only tx.
///
/// Returns `Ok(None)` strictly on true EOF; `Ok(Some(empty))` means filtered-only messages were
/// scanned and the caller should continue polling the cursor in a fresh transaction.
pub fn read_opencode_v2_next_page(
    conn: &Connection,
    schema: &OpencodeDetectedSchema,
    cursor: &mut OpencodeV2PageCursor,
    max_rows: usize,
    max_bytes: usize,
) -> Result<Option<Vec<ExternalRow>>, ExternalSqlErr> {
    if cursor.eof {
        return Ok(None);
    }
    let max_rows = max_rows.max(1);
    let max_bytes = max_bytes.max(1024);
    let mut out = Vec::new();
    let mut approx_bytes = 0_usize;

    if let Some(mut rem) = cursor.resume_msg.take() {
        let finished = drain_resume_message(
            conn,
            schema,
            &mut rem,
            max_rows,
            max_bytes,
            &mut out,
            &mut approx_bytes,
        )?;
        if !finished {
            cursor.resume_msg = Some(rem);
            return Ok(Some(out));
        }
        cursor.after_msg = Some((rem.sid, rem.order_key, rem.mid));
        if out.len() >= max_rows || approx_bytes >= max_bytes {
            return Ok(Some(out));
        }
    }

    let msg_batch_limit = max_rows.saturating_sub(out.len()).clamp(1, 256);
    let remaining_bytes = max_bytes.saturating_sub(approx_bytes);
    let (msgs, stopped_by_budget) =
        fetch_v2_message_batch(conn, schema, cursor, msg_batch_limit, remaining_bytes)?;
    if msgs.is_empty() {
        cursor.eof = true;
        return Ok(if out.is_empty() { None } else { Some(out) });
    }

    let fetched_len = msgs.len();
    let mut consumed = 0_usize;
    let mut has_parts_stmt = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_part WHERE session_id = ?1 AND message_id = ?2)",
        )
        .map_err(classify_external_sql_err)?;

    for msg in msgs {
        if !out.is_empty() && (out.len() >= max_rows || approx_bytes >= max_bytes) {
            break;
        }
        consumed = consumed.saturating_add(1);
        match msg.msg_type.as_str() {
            "user" => {
                push_v2_row(
                    &mut out,
                    &mut approx_bytes,
                    format!("v2m:{}", msg.mid),
                    vec![
                        Some(msg.mid.clone()),
                        Some(msg.sid.clone()),
                        Some(msg.time_created.to_string()),
                        Some(msg.data),
                        Some("user_message".to_owned()),
                        None,
                    ],
                );
                cursor.after_msg = Some((msg.sid, msg.order_key, msg.mid));
            }
            "assistant" => {
                let has_parts: bool = has_parts_stmt
                    .query_row(params![&msg.sid, &msg.mid], |r| r.get(0))
                    .map_err(classify_external_sql_err)?;
                let mut rem = ResumeV2Message {
                    sid: msg.sid,
                    order_key: msg.order_key,
                    mid: msg.mid,
                    time_created: msg.time_created,
                    data: msg.data,
                    has_parts,
                    last_ordinal: -1,
                };
                let finished = drain_resume_message(
                    conn,
                    schema,
                    &mut rem,
                    max_rows,
                    max_bytes,
                    &mut out,
                    &mut approx_bytes,
                )?;
                if !finished {
                    cursor.resume_msg = Some(rem);
                    return Ok(Some(out));
                }
                cursor.after_msg = Some((rem.sid, rem.order_key, rem.mid));
            }
            _ => {
                cursor.after_msg = Some((msg.sid, msg.order_key, msg.mid));
            }
        }
    }

    if !stopped_by_budget
        && consumed == fetched_len
        && fetched_len < msg_batch_limit
        && cursor.resume_msg.is_none()
    {
        cursor.eof = true;
        if out.is_empty() {
            return Ok(None);
        }
    }
    Ok(Some(out))
}

fn fetch_v2_message_batch(
    conn: &Connection,
    schema: &OpencodeDetectedSchema,
    cursor: &OpencodeV2PageCursor,
    batch_limit: usize,
    remaining_bytes: usize,
) -> Result<(Vec<FetchedV2Msg>, bool), ExternalSqlErr> {
    let ord_col = if schema.message_has_seq_col {
        "seq"
    } else {
        "time_created"
    };
    let type_expr = if schema.message_has_type_col {
        "type"
    } else {
        "''"
    };
    let type_filter = if schema.message_has_type_col {
        "type IN ('user', 'assistant')"
    } else {
        "1 = 1"
    };
    let limit_i64 = i64::try_from(batch_limit).unwrap_or(256);

    let mut out = Vec::new();
    let stopped = match (&cursor.session_filter, &cursor.after_msg) {
        (Some(target_sid), None) => {
            let sql = format!(
                "SELECT id, session_id, {type_expr}, {ord_col}, time_created, data
                 FROM session_message
                 WHERE session_id = ?1 AND {type_filter}
                 ORDER BY {ord_col} ASC, id ASC LIMIT ?2"
            );
            let mut st = conn.prepare(&sql).map_err(classify_external_sql_err)?;
            let mut rows = st
                .query(params![target_sid.as_str(), limit_i64])
                .map_err(classify_external_sql_err)?;
            collect_fetched_msgs(
                &mut rows,
                schema.message_has_type_col,
                remaining_bytes,
                &mut out,
            )?
        }
        (Some(target_sid), Some((_, prev_ord, prev_id))) => {
            let sql = format!(
                "SELECT id, session_id, {type_expr}, {ord_col}, time_created, data
                 FROM session_message
                 WHERE session_id = ?1 AND {type_filter}
                   AND ({ord_col} > ?2 OR ({ord_col} = ?2 AND id > ?3))
                 ORDER BY {ord_col} ASC, id ASC LIMIT ?4"
            );
            let mut st = conn.prepare(&sql).map_err(classify_external_sql_err)?;
            let mut rows = st
                .query(params![target_sid.as_str(), *prev_ord, prev_id, limit_i64])
                .map_err(classify_external_sql_err)?;
            collect_fetched_msgs(
                &mut rows,
                schema.message_has_type_col,
                remaining_bytes,
                &mut out,
            )?
        }
        (None, None) => {
            let sql = format!(
                "SELECT id, session_id, {type_expr}, {ord_col}, time_created, data
                 FROM session_message
                 WHERE {type_filter}
                 ORDER BY session_id ASC, {ord_col} ASC, id ASC LIMIT ?1"
            );
            let mut st = conn.prepare(&sql).map_err(classify_external_sql_err)?;
            let mut rows = st
                .query(params![limit_i64])
                .map_err(classify_external_sql_err)?;
            collect_fetched_msgs(
                &mut rows,
                schema.message_has_type_col,
                remaining_bytes,
                &mut out,
            )?
        }
        (None, Some((prev_sid, prev_ord, prev_id))) => {
            let sql = format!(
                "SELECT id, session_id, {type_expr}, {ord_col}, time_created, data
                 FROM session_message
                 WHERE {type_filter}
                   AND (session_id > ?1 OR (session_id = ?1 AND ({ord_col} > ?2 OR ({ord_col} = ?2 AND id > ?3))))
                 ORDER BY session_id ASC, {ord_col} ASC, id ASC LIMIT ?4"
            );
            let mut st = conn.prepare(&sql).map_err(classify_external_sql_err)?;
            let mut rows = st
                .query(params![prev_sid, *prev_ord, prev_id, limit_i64])
                .map_err(classify_external_sql_err)?;
            collect_fetched_msgs(
                &mut rows,
                schema.message_has_type_col,
                remaining_bytes,
                &mut out,
            )?
        }
    };
    Ok((out, stopped))
}

fn collect_fetched_msgs(
    rows: &mut rusqlite::Rows<'_>,
    has_type_col: bool,
    remaining_bytes: usize,
    out: &mut Vec<FetchedV2Msg>,
) -> Result<bool, ExternalSqlErr> {
    let mut fetched_bytes = 0_usize;
    while let Some(r) = rows.next().map_err(classify_external_sql_err)? {
        if !out.is_empty() && fetched_bytes >= remaining_bytes {
            return Ok(true);
        }
        let mid: String = r.get(0).map_err(classify_external_sql_err)?;
        let sid: String = r.get(1).map_err(classify_external_sql_err)?;
        let raw_type: String = r.get(2).map_err(classify_external_sql_err)?;
        let order_key: i64 = r.get(3).map_err(classify_external_sql_err)?;
        let time_created: i64 = r.get(4).map_err(classify_external_sql_err)?;
        let data: String = r.get(5).map_err(classify_external_sql_err)?;
        fetched_bytes = fetched_bytes.saturating_add(64).saturating_add(data.len());
        let msg_type = if has_type_col {
            raw_type.trim().to_ascii_lowercase()
        } else {
            serde_json::from_str::<Value>(&data)
                .ok()
                .and_then(|v| {
                    v.get("role")
                        .or_else(|| v.get("type"))
                        .and_then(Value::as_str)
                        .map(|s| s.trim().to_ascii_lowercase())
                })
                .unwrap_or_else(|| "assistant".to_owned())
        };
        out.push(FetchedV2Msg {
            mid,
            sid,
            msg_type,
            order_key,
            time_created,
            data,
        });
    }
    Ok(false)
}

fn drain_resume_message(
    conn: &Connection,
    schema: &OpencodeDetectedSchema,
    rem: &mut ResumeV2Message,
    max_rows: usize,
    max_bytes: usize,
    out: &mut Vec<ExternalRow>,
    approx_bytes: &mut usize,
) -> Result<bool, ExternalSqlErr> {
    if rem.has_parts {
        drain_v2_session_parts(conn, schema, rem, max_rows, max_bytes, out, approx_bytes)
    } else {
        drain_v2_inline_content(rem, max_rows, max_bytes, out, approx_bytes)
    }
}

fn drain_v2_session_parts(
    conn: &Connection,
    schema: &OpencodeDetectedSchema,
    rem: &mut ResumeV2Message,
    max_rows: usize,
    max_bytes: usize,
    out: &mut Vec<ExternalRow>,
    approx_bytes: &mut usize,
) -> Result<bool, ExternalSqlErr> {
    let type_col = if schema.part_has_type_col {
        "type"
    } else {
        "NULL"
    };
    let call_col = if schema.part_has_call_id_col {
        "call_id"
    } else {
        "NULL"
    };
    let sql = format!(
        "SELECT ordinal, {type_col}, {call_col}, time_created, data
         FROM session_part
         WHERE session_id = ?1 AND message_id = ?2 AND ordinal > ?3
         ORDER BY ordinal ASC LIMIT ?4"
    );
    let mut st = conn
        .prepare_cached(&sql)
        .map_err(classify_external_sql_err)?;
    let page_limit = i64::try_from(
        max_rows
            .saturating_sub(out.len())
            .saturating_add(16)
            .clamp(16, 256),
    )
    .unwrap_or(64);
    let mut rows = st
        .query(params![&rem.sid, &rem.mid, rem.last_ordinal, page_limit])
        .map_err(classify_external_sql_err)?;
    let mut fetched = 0_i64;
    while let Some(r) = rows.next().map_err(classify_external_sql_err)? {
        fetched = fetched.saturating_add(1);
        if !out.is_empty() && (out.len() >= max_rows || *approx_bytes >= max_bytes) {
            return Ok(false);
        }
        let ordinal: i64 = r.get(0).map_err(classify_external_sql_err)?;
        let ptype_col: Option<String> = r.get(1).map_err(classify_external_sql_err)?;
        let call_id: Option<String> = r.get(2).map_err(classify_external_sql_err)?;
        let time_created: i64 = r.get(3).map_err(classify_external_sql_err)?;
        let data: String = r.get(4).map_err(classify_external_sql_err)?;
        rem.last_ordinal = ordinal;

        let eff_type = ptype_col
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if eff_type == Some("reasoning") {
            continue;
        }
        push_v2_row(
            out,
            approx_bytes,
            format!("v2p:{}:{ordinal}", rem.mid),
            vec![
                Some(rem.mid.clone()),
                Some(rem.sid.clone()),
                Some(time_created.to_string()),
                Some(data),
                eff_type.map(str::to_owned),
                call_id,
            ],
        );
    }
    Ok(fetched < page_limit)
}

fn drain_v2_inline_content(
    rem: &mut ResumeV2Message,
    max_rows: usize,
    max_bytes: usize,
    out: &mut Vec<ExternalRow>,
    approx_bytes: &mut usize,
) -> Result<bool, ExternalSqlErr> {
    let Ok(val) = serde_json::from_str::<Value>(&rem.data) else {
        return Ok(true);
    };
    let Some(items) = val.get("content").and_then(Value::as_array) else {
        return Ok(true);
    };
    for (idx, item) in items.iter().enumerate() {
        let ordinal = i64::try_from(idx).unwrap_or(i64::MAX);
        if ordinal <= rem.last_ordinal {
            continue;
        }
        if !out.is_empty() && (out.len() >= max_rows || *approx_bytes >= max_bytes) {
            return Ok(false);
        }
        rem.last_ordinal = ordinal;
        let item_type = item.get("type").and_then(Value::as_str);
        if !matches!(item_type, Some("text" | "tool" | "patch")) {
            continue;
        }
        if let Ok(item_json) = serde_json::to_string(item) {
            push_v2_row(
                out,
                approx_bytes,
                format!("v2c:{}:{ordinal}", rem.mid),
                vec![
                    Some(rem.mid.clone()),
                    Some(rem.sid.clone()),
                    Some(rem.time_created.to_string()),
                    Some(item_json),
                    item_type.map(str::to_owned),
                    None,
                ],
            );
        }
    }
    Ok(true)
}

fn push_v2_row(
    out: &mut Vec<ExternalRow>,
    approx_bytes: &mut usize,
    pk: String,
    fields: Vec<Option<String>>,
) {
    let content_sha256 = hash_external_row_fields(&fields);
    let added = 64_usize.saturating_add(
        fields
            .iter()
            .map(|f| f.as_deref().map_or(0, str::len))
            .sum::<usize>(),
    );
    *approx_bytes = approx_bytes.saturating_add(added);
    out.push(ExternalRow {
        change_seq: SqlKeyValue::None,
        pk: SqlKeyValue::Text(pk),
        fields,
        content_sha256,
    });
}

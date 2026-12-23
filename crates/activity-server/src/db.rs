use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;

pub fn open(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    migrate(&conn)?;
    Ok(conn)
}

pub fn open_in_memory() -> rusqlite::Result<Connection> {
    let conn = Connection::open_in_memory()?;
    migrate(&conn)?;
    Ok(conn)
}

fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS users (
            name TEXT PRIMARY KEY,
            share_presence INTEGER NOT NULL DEFAULT 1,
            created_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS follows (
            follower TEXT NOT NULL,
            followee TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (follower, followee)
        );
        CREATE TABLE IF NOT EXISTS reactions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_user TEXT NOT NULL,
            to_user TEXT NOT NULL,
            song_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            UNIQUE (from_user, to_user, song_id, kind)
        );
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_user TEXT NOT NULL,
            body TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS blocks (
            blocker TEXT NOT NULL,
            blocked TEXT NOT NULL,
            PRIMARY KEY (blocker, blocked)
        );
        CREATE TABLE IF NOT EXISTS message_reactions (
            message_id INTEGER NOT NULL,
            user TEXT NOT NULL,
            emoji TEXT NOT NULL,
            PRIMARY KEY (message_id, user, emoji)
        );
        CREATE TABLE IF NOT EXISTS avatars (
            user TEXT PRIMARY KEY,
            png BLOB NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS profiles (
            user TEXT PRIMARY KEY,
            summary TEXT NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS listening (
            user TEXT PRIMARY KEY,
            date TEXT NOT NULL,
            songs TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS day_lists (
            user TEXT NOT NULL,
            date TEXT NOT NULL,
            candidates TEXT,
            songs TEXT,
            PRIMARY KEY (user, date)
        );
        CREATE TABLE IF NOT EXISTS mix_playlists (
            user TEXT NOT NULL,
            mix TEXT NOT NULL,
            playlist TEXT NOT NULL,
            written TEXT,
            PRIMARY KEY (user, mix)
        );",
    )?;
    let has_share_mixes: bool = conn.prepare("SELECT 1 FROM pragma_table_info('users') WHERE name = 'share_mixes'")?.exists([])?;
    if !has_share_mixes {
        conn.execute("ALTER TABLE users ADD COLUMN share_mixes INTEGER NOT NULL DEFAULT 0", [])?;
    }
    // Databases made before chat replies existed get the column (the table is the same otherwise).
    let has_reply: bool = conn.prepare("SELECT 1 FROM pragma_table_info('messages') WHERE name = 'reply_to'")?.exists([])?;
    if !has_reply {
        conn.execute("ALTER TABLE messages ADD COLUMN reply_to INTEGER", [])?;
    }
    let has_to: bool = conn.prepare("SELECT 1 FROM pragma_table_info('messages') WHERE name = 'to_user'")?.exists([])?;
    if !has_to {
        conn.execute("ALTER TABLE messages ADD COLUMN to_user TEXT", [])?;
    }
    let has_song: bool = conn.prepare("SELECT 1 FROM pragma_table_info('messages') WHERE name = 'song_id'")?.exists([])?;
    if !has_song {
        conn.execute("ALTER TABLE messages ADD COLUMN song_id TEXT", [])?;
    }
    Ok(())
}

/// Make sure the user exists (sharing is on by default, as everyone on the server sees everyone today).
pub fn touch_user(conn: &Connection, name: &str, now_secs: u64) -> rusqlite::Result<()> {
    conn.execute("INSERT OR IGNORE INTO users (name, share_presence, created_at) VALUES (?1, 1, ?2)", params![name, now_secs as i64])?;
    Ok(())
}

// ---- one person, however the name is written ----
//
// Navidrome finds a user name however its letters are cased (`COLLATE NOCASE`), so the service does too. `name` in
// `users` is the spelling first seen, and everything is stored under it. Two rows that differ only in case are either
// left over from an older version (merged at the next login) or, on a server that tells them apart, two people.

/// The stored spellings of `name`, the oldest first.
pub fn spellings(conn: &Connection, name: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT name FROM users WHERE name = ?1 COLLATE NOCASE ORDER BY created_at, rowid")?.query_map(params![name], |r| r.get(0))?.collect()
}

/// The user a typed `name` means: exactly that one, else the oldest of its spellings, else nobody yet (the name as it is).
pub fn canonical(conn: &Connection, name: &str) -> rusqlite::Result<String> {
    let mut all = spellings(conn, name)?;
    Ok(match all.iter().position(|s| s == name) {
        Some(i) => all.swap_remove(i),
        None => all.into_iter().next().unwrap_or_else(|| name.to_string()),
    })
}

/// When the user called exactly `name` was first seen, in seconds; `None` when there is no such user.
pub fn user_since(conn: &Connection, name: &str) -> rusqlite::Result<Option<u64>> {
    conn.query_row("SELECT created_at FROM users WHERE name = ?1", params![name], |r| r.get::<_, i64>(0).map(|v| v as u64)).optional()
}

/// Blocks placed on `name` before that person first signed in may spell it otherwise: give them the real spelling.
pub fn adopt_blocks(conn: &Connection, name: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE OR IGNORE blocks SET blocked = ?1 WHERE blocked = ?1 COLLATE NOCASE AND blocked NOT IN (SELECT name FROM users)", params![name])?;
    Ok(())
}

/// Everything that names a user in a row of its own list: two identical rows mean the same, so one may go.
const RELATIONS: [(&str, &str); 7] = [("follows", "follower"), ("follows", "followee"), ("blocks", "blocker"), ("blocks", "blocked"), ("reactions", "from_user"), ("reactions", "to_user"), ("message_reactions", "user")];
/// What a user has one of (or one a day): when both names have it, the kept name's stays in use.
const OWNED: [&str; 5] = ["avatars", "profiles", "listening", "day_lists", "mix_playlists"];

/// Moves everything stored under `from` to `into`, which keeps its own wherever both have something: relationships that
/// are the same under both names become one; a second picture, profile or listening history stays where it was, unused.
/// Nothing is overwritten. When there is no user `into` yet, `from` is renamed.
pub fn merge_users(conn: &Connection, from: &str, into: &str) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    if user_since(&tx, into)?.is_some() {
        tx.execute("DELETE FROM users WHERE name = ?1", params![from])?;
    } else {
        tx.execute("UPDATE users SET name = ?2 WHERE name = ?1", params![from, into])?;
    }
    for (table, column) in RELATIONS {
        tx.execute(&format!("UPDATE OR IGNORE {table} SET {column} = ?2 WHERE {column} = ?1"), params![from, into])?;
        // What is left is already there under the kept name.
        tx.execute(&format!("DELETE FROM {table} WHERE {column} = ?1"), params![from])?;
    }
    // Following, blocking or reacting to "yourself" can only have been between the two spellings.
    tx.execute("DELETE FROM follows WHERE follower = ?1 AND followee = ?1", params![into])?;
    tx.execute("DELETE FROM blocks WHERE blocker = ?1 AND blocked = ?1", params![into])?;
    tx.execute("DELETE FROM reactions WHERE from_user = ?1 AND to_user = ?1", params![into])?;
    tx.execute("UPDATE messages SET from_user = ?2 WHERE from_user = ?1", params![from, into])?;
    tx.execute("UPDATE messages SET to_user = ?2 WHERE to_user = ?1", params![from, into])?;
    for table in OWNED {
        tx.execute(&format!("UPDATE OR IGNORE {table} SET user = ?2 WHERE user = ?1"), params![from, into])?;
    }
    tx.commit()
}

/// Every other place that names a user.
const ALSO_NAMED: [(&str, &str); 2] = [("messages", "from_user"), ("messages", "to_user")];

/// Removes what is stored under `name` (and under spellings of it that are nobody's), so that someone who gets the name
/// later starts with nothing. `None` when there is no such user; else the other users spelled alike, who are kept.
pub fn remove_user(conn: &Connection, name: &str) -> rusqlite::Result<Option<Vec<String>>> {
    let tx = conn.unchecked_transaction()?;
    if tx.execute("DELETE FROM users WHERE name = ?1", params![name])? == 0 {
        return Ok(None);
    }
    for (table, column) in RELATIONS.into_iter().chain(ALSO_NAMED).chain(OWNED.map(|t| (t, "user"))) {
        remove_nobodys(&tx, table, column, name)?;
    }
    tx.execute("DELETE FROM message_reactions WHERE message_id NOT IN (SELECT id FROM messages)", [])?;
    let others = spellings(&tx, name)?;
    tx.commit()?;
    Ok(Some(others))
}

/// Deletes the rows of `table` that name, in any spelling of `name`, someone who is not a user.
fn remove_nobodys(conn: &Connection, table: &str, column: &str, name: &str) -> rusqlite::Result<usize> {
    conn.execute(&format!("DELETE FROM {table} WHERE {column} = ?1 COLLATE NOCASE AND {column} NOT IN (SELECT name FROM users)"), params![name])
}

/// Gives `old`'s data the name `new`, which must not be in use. The words say why not.
pub fn rename_user(conn: &Connection, old: &str, new: &str) -> Result<(), String> {
    let failed = |e: rusqlite::Error| format!("the database: {e}");
    if new.trim() != new || new.is_empty() || new.chars().count() > 128 || new.chars().any(char::is_control) {
        return Err("that is not a user name".into());
    }
    if user_since(conn, old).map_err(failed)?.is_none() {
        return Err(format!("there is no user {old}"));
    }
    let taken = || format!("{new} already has data here; remove it first (--remove-user)");
    let in_use = spellings(conn, new).map_err(failed)?;
    if in_use.iter().any(|s| s == new || s != old) {
        return Err(taken());
    }
    if !old.eq_ignore_ascii_case(new) {
        for table in OWNED {
            if conn.prepare(&format!("SELECT 1 FROM {table} WHERE user = ?1 COLLATE NOCASE")).and_then(|mut s| s.exists(params![new])).map_err(failed)? {
                return Err(taken());
            }
        }
    }
    merge_users(conn, old, new).map_err(failed)?;
    // What older versions left under other spellings of the old name must not wait for whoever gets it next.
    for table in OWNED {
        remove_nobodys(conn, table, "user", old).map_err(failed)?;
    }
    adopt_blocks(conn, new).map_err(failed)
}

pub fn share_presence(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row("SELECT share_presence FROM users WHERE name = ?1", params![name], |r| r.get::<_, i64>(0)).map(|v| v != 0).or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(true),
        e => Err(e),
    })
}

pub fn set_share_presence(conn: &Connection, name: &str, on: bool) -> rusqlite::Result<()> {
    conn.execute("UPDATE users SET share_presence = ?2 WHERE name = ?1", params![name, on as i64])?;
    Ok(())
}

/// Follow someone. Returns false when it was already so.
pub fn follow(conn: &Connection, follower: &str, followee: &str, now_secs: u64) -> rusqlite::Result<bool> {
    Ok(conn.execute("INSERT OR IGNORE INTO follows (follower, followee, created_at) VALUES (?1, ?2, ?3)", params![follower, followee, now_secs as i64])? > 0)
}

pub fn unfollow(conn: &Connection, follower: &str, followee: &str) -> rusqlite::Result<bool> {
    Ok(conn.execute("DELETE FROM follows WHERE follower = ?1 AND followee = ?2", params![follower, followee])? > 0)
}

/// Who `user` follows, by name. A pair where either blocked the other is left out (such a follow can be left over
/// from before blocking refused it).
pub fn following(conn: &Connection, user: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("SELECT followee FROM follows WHERE follower = ?1 AND followee NOT IN ({HIDDEN}) ORDER BY followee"))?;
    let rows = stmt.query_map(params![user], |r| r.get::<_, String>(0))?;
    rows.collect()
}

/// Who follows `user`, by name.
pub fn followers(conn: &Connection, user: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("SELECT follower FROM follows WHERE followee = ?1 AND follower NOT IN ({HIDDEN}) ORDER BY follower"))?;
    let rows = stmt.query_map(params![user], |r| r.get::<_, String>(0))?;
    rows.collect()
}

/// Do we know this user (they have signed in at least once)?
pub fn user_exists(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row("SELECT 1 FROM users WHERE name = ?1", params![name], |_| Ok(())).map(|_| true).or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(false),
        e => Err(e),
    })
}

// ---- blocks ----

/// How many people one user can block.
pub const MAX_BLOCKS: i64 = 500;

/// Is `user`'s block list full (so that `target` cannot be added)?
pub fn block_list_full(conn: &Connection, user: &str, target: &str) -> rusqlite::Result<bool> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM blocks WHERE blocker = ?1", params![user], |r| r.get(0))?;
    Ok(count >= MAX_BLOCKS && !is_blocked(conn, user, target)?)
}

/// Everyone who is hidden from the user `?1`: those they blocked, and those who blocked them. Blocking works both ways.
const HIDDEN: &str = "SELECT blocked FROM blocks WHERE blocker = ?1 UNION SELECT blocker FROM blocks WHERE blocked = ?1";

/// Has either of these two blocked the other?
pub fn either_blocked(conn: &Connection, a: &str, b: &str) -> rusqlite::Result<bool> {
    Ok(is_blocked(conn, a, b)? || is_blocked(conn, b, a)?)
}

pub fn block(conn: &Connection, blocker: &str, blocked: &str) -> rusqlite::Result<()> {
    conn.execute("INSERT OR IGNORE INTO blocks (blocker, blocked) VALUES (?1, ?2)", params![blocker, blocked])?;
    Ok(())
}

pub fn unblock(conn: &Connection, blocker: &str, blocked: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM blocks WHERE blocker = ?1 AND blocked = ?2", params![blocker, blocked])?;
    Ok(())
}

pub fn blocked_by(conn: &Connection, blocker: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare("SELECT blocked FROM blocks WHERE blocker = ?1 ORDER BY blocked")?;
    let rows = stmt.query_map(params![blocker], |r| r.get::<_, String>(0))?;
    rows.collect()
}

/// Has `blocker` blocked `blocked`?
pub fn is_blocked(conn: &Connection, blocker: &str, blocked: &str) -> rusqlite::Result<bool> {
    conn.query_row("SELECT 1 FROM blocks WHERE blocker = ?1 AND blocked = ?2", params![blocker, blocked], |_| Ok(())).map(|_| true).or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(false),
        e => Err(e),
    })
}

// ---- reactions ----

/// Record a reaction; the same person reacting the same way to the same song again changes nothing.
/// Returns whether it was new.
pub fn add_reaction(conn: &Connection, from: &str, to: &str, song_id: &str, kind: &str, now_ms: u64) -> rusqlite::Result<bool> {
    use activity_core::social::{REACTION_KEEP_MS, REACTION_REPEAT_MS};
    conn.execute("DELETE FROM reactions WHERE created_at < ?1", params![now_ms.saturating_sub(REACTION_KEEP_MS) as i64])?;
    // An older one like it goes, so that this one is a new row: new in the inbox, and sent live.
    conn.execute(
        "DELETE FROM reactions WHERE from_user = ?1 AND to_user = ?2 AND song_id = ?3 AND kind = ?4 AND created_at <= ?5",
        params![from, to, song_id, kind, now_ms.saturating_sub(REACTION_REPEAT_MS) as i64],
    )?;
    Ok(conn.execute("INSERT OR IGNORE INTO reactions (from_user, to_user, song_id, kind, created_at) VALUES (?1, ?2, ?3, ?4, ?5)", params![from, to, song_id, kind, now_ms as i64])? > 0)
}

pub struct ReactionRow {
    pub from: String,
    pub song_id: String,
    pub kind: String,
    pub created_at_ms: u64,
}

/// Reactions `user` received since `since_ms`, newest first, from people neither of the two has blocked.
pub fn reactions_for(conn: &Connection, user: &str, since_ms: u64, limit: u32) -> rusqlite::Result<Vec<ReactionRow>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT from_user, song_id, kind, created_at FROM reactions
         WHERE to_user = ?1 AND created_at >= ?2 AND from_user NOT IN ({HIDDEN})
         ORDER BY id DESC LIMIT ?3",
    ))?;
    let rows = stmt.query_map(params![user, since_ms as i64, limit], |r| Ok(ReactionRow { from: r.get(0)?, song_id: r.get(1)?, kind: r.get(2)?, created_at_ms: r.get::<_, i64>(3)? as u64 }))?;
    rows.collect()
}

// ---- chat ----

/// Remove the messages older than `keep_ms` and the reactions that belonged to them.
pub fn prune_messages(conn: &Connection, now_ms: u64, keep_ms: u64) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM messages WHERE created_at < ?1", params![now_ms.saturating_sub(keep_ms) as i64])?;
    conn.execute("DELETE FROM message_reactions WHERE message_id NOT IN (SELECT id FROM messages)", [])?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn add_message(conn: &Connection, from: &str, body: &str, reply_to: Option<i64>, to: Option<&str>, song_id: Option<&str>, now_ms: u64, keep_ms: u64) -> rusqlite::Result<i64> {
    prune_messages(conn, now_ms, keep_ms)?;
    conn.execute("INSERT INTO messages (from_user, body, reply_to, to_user, song_id, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)", params![from, body, reply_to, to, song_id, now_ms as i64])?;
    Ok(conn.last_insert_rowid())
}

fn preview(body: &str) -> String {
    body.chars().take(activity_core::social::REPLY_PREVIEW_CHARS).collect()
}

/// A short look at message `id` for a reply: who wrote it and its first words; both `None` when it is gone. A whisper
/// is never quoted (the reply is read by people the whisper was not for), nor is a person `viewer` has a block with.
pub fn reply_ref(conn: &Connection, id: i64, viewer: &str) -> rusqlite::Result<activity_core::ReplyRef> {
    let found = conn.query_row(&format!("SELECT from_user, body FROM messages WHERE id = ?2 AND to_user IS NULL AND from_user NOT IN ({HIDDEN})"), params![viewer, id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)));
    match found {
        Ok((from, body)) => Ok(activity_core::ReplyRef { id, from: Some(from), body: Some(preview(&body)) }),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(activity_core::ReplyRef { id, from: None, body: None }),
        Err(e) => Err(e),
    }
}

/// Can `viewer` see message `id`? A whisper only its two people can, and nobody can see a message of someone they
/// have a block with; a missing message counts as not visible.
pub fn message_visible_to(conn: &Connection, id: i64, viewer: &str) -> rusqlite::Result<bool> {
    match conn.query_row("SELECT from_user, to_user FROM messages WHERE id = ?1", params![id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))) {
        Ok((from, to)) => Ok(to.is_none_or(|t| t == viewer || from == viewer) && !either_blocked(conn, viewer, &from)?),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Is message `id` a whisper (for two people only)?
pub fn is_whisper(conn: &Connection, id: i64) -> rusqlite::Result<bool> {
    conn.prepare("SELECT 1 FROM messages WHERE id = ?1 AND to_user IS NOT NULL")?.exists(params![id])
}

pub fn message_exists(conn: &Connection, id: i64) -> rusqlite::Result<bool> {
    conn.query_row("SELECT 1 FROM messages WHERE id = ?1", params![id], |_| Ok(())).map(|_| true).or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(false),
        e => Err(e),
    })
}

/// The newest `limit` messages after id `after`, oldest first, leaving out people `viewer` has a block with.
pub fn messages_for(conn: &Connection, viewer: &str, after: i64, limit: u32) -> rusqlite::Result<Vec<activity_core::ChatMessage>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT id, from_user, body, created_at, reply_to, to_user, song_id FROM (
            SELECT id, from_user, body, created_at, reply_to, to_user, song_id FROM messages
            WHERE id > ?2 AND from_user NOT IN ({HIDDEN})
              AND (to_user IS NULL OR to_user = ?1 OR from_user = ?1)
            ORDER BY id DESC LIMIT ?3
         ) ORDER BY id",
    ))?;
    let rows: Vec<(activity_core::ChatMessage, Option<i64>)> = stmt
        .query_map(params![viewer, after, limit], |r| Ok((activity_core::ChatMessage { id: r.get(0)?, from: r.get(1)?, body: r.get(2)?, created_at_ms: r.get::<_, i64>(3)? as u64, reply: None, to: r.get(5)?, song_id: r.get(6)?, reactions: Vec::new() }, r.get::<_, Option<i64>>(4)?)))?
        .collect::<rusqlite::Result<_>>()?;
    rows.into_iter()
        .map(|(mut m, reply_to)| {
            if let Some(id) = reply_to {
                m.reply = Some(reply_ref(conn, id, viewer)?);
            }
            m.reactions = message_reactions(conn, m.id, viewer)?;
            Ok(m)
        })
        .collect()
}

/// Delete a message, but only if `user` wrote it. Returns whether one was deleted.
pub fn delete_own_message(conn: &Connection, user: &str, id: i64) -> rusqlite::Result<bool> {
    let gone = conn.execute("DELETE FROM messages WHERE id = ?1 AND from_user = ?2", params![id, user])? > 0;
    if gone {
        conn.execute("DELETE FROM message_reactions WHERE message_id = ?1", params![id])?;
    }
    Ok(gone)
}

/// The emoji on message `id` as `viewer` sees them (people the viewer has a block with do not count).
pub fn message_reactions(conn: &Connection, id: i64, viewer: &str) -> rusqlite::Result<Vec<activity_core::social::MessageReaction>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT emoji, COUNT(*), MAX(user = ?1) FROM message_reactions
         WHERE message_id = ?2 AND user NOT IN ({HIDDEN})
         GROUP BY emoji ORDER BY MIN(rowid)",
    ))?;
    let rows = stmt.query_map(params![viewer, id], |r| Ok(activity_core::social::MessageReaction { emoji: r.get(0)?, count: r.get::<_, i64>(1)? as u32, mine: r.get::<_, i64>(2)? != 0 }))?;
    rows.collect()
}

/// Put `emoji` on a message, or take it off again when `user` already did. `None` when the message already carries
/// too many different emoji. Returns whether it is on now.
pub fn toggle_message_reaction(conn: &Connection, id: i64, user: &str, emoji: &str) -> rusqlite::Result<Option<bool>> {
    if conn.execute("DELETE FROM message_reactions WHERE message_id = ?1 AND user = ?2 AND emoji = ?3", params![id, user, emoji])? > 0 {
        return Ok(Some(false));
    }
    let kinds: i64 = conn.query_row("SELECT COUNT(DISTINCT emoji) FROM message_reactions WHERE message_id = ?1", params![id], |r| r.get(0))?;
    let known: bool = conn.prepare("SELECT 1 FROM message_reactions WHERE message_id = ?1 AND emoji = ?2")?.exists(params![id, emoji])?;
    if !known && kinds as usize >= activity_core::social::MAX_MESSAGE_EMOJI {
        return Ok(None);
    }
    conn.execute("INSERT INTO message_reactions (message_id, user, emoji) VALUES (?1, ?2, ?3)", params![id, user, emoji])?;
    Ok(Some(true))
}

// ---- profiles ----

pub fn put_profile(conn: &Connection, user: &str, summary_json: &str, now_ms: u64) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO profiles (user, summary, updated_at) VALUES (?1, ?2, ?3) ON CONFLICT(user) DO UPDATE SET summary = ?2, updated_at = ?3", params![user, summary_json, now_ms as i64])?;
    Ok(())
}

pub fn get_profile(conn: &Connection, user: &str) -> rusqlite::Result<Option<(String, u64)>> {
    match conn.query_row("SELECT summary, updated_at FROM profiles WHERE user = ?1", params![user], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))) {
        Ok(v) => Ok(Some(v)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e),
    }
}

pub fn delete_profile(conn: &Connection, user: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM profiles WHERE user = ?1", params![user])?;
    Ok(())
}

// ---- avatars ----

pub fn put_avatar(conn: &Connection, user: &str, png: &[u8], now_ms: u64) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO avatars (user, png, updated_at) VALUES (?1, ?2, ?3) ON CONFLICT(user) DO UPDATE SET png = ?2, updated_at = ?3", params![user, png, now_ms as i64])?;
    Ok(())
}

pub fn get_avatar(conn: &Connection, user: &str) -> rusqlite::Result<Option<(Vec<u8>, u64)>> {
    match conn.query_row("SELECT png, updated_at FROM avatars WHERE user = ?1", params![user], |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, i64>(1)? as u64))) {
        Ok(v) => Ok(Some(v)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e),
    }
}

pub fn delete_avatar(conn: &Connection, user: &str) -> rusqlite::Result<bool> {
    Ok(conn.execute("DELETE FROM avatars WHERE user = ?1", params![user])? > 0)
}

// ---- mixes: what people who share have listened to, each one's list of the day, and the playlists made of them ----

/// How many day lists are kept for each person; the newest 14 before today are not suggested again.
const DAY_LISTS_KEPT: u32 = 20;

fn list(json: Option<String>) -> Vec<String> {
    json.and_then(|j| serde_json::from_str(&j).ok()).unwrap_or_default()
}

pub fn share_mixes(conn: &Connection, user: &str) -> rusqlite::Result<bool> {
    Ok(conn.query_row("SELECT share_mixes FROM users WHERE name = ?1", params![user], |r| r.get::<_, i64>(0)).optional()?.unwrap_or(0) != 0)
}

pub fn set_share_mixes(conn: &Connection, user: &str, on: bool) -> rusqlite::Result<()> {
    conn.execute("UPDATE users SET share_mixes = ?2 WHERE name = ?1", params![user, on as i64])?;
    Ok(())
}

/// Delete everything kept for this person's mixes; the playlists that were recorded are returned, so they can be deleted.
pub fn forget_mixes(conn: &Connection, user: &str) -> rusqlite::Result<Vec<String>> {
    let playlists = conn.prepare("SELECT playlist FROM mix_playlists WHERE user = ?1")?.query_map(params![user], |r| r.get(0))?.collect::<rusqlite::Result<Vec<String>>>()?;
    for table in ["listening", "day_lists", "mix_playlists"] {
        conn.execute(&format!("DELETE FROM {table} WHERE user = ?1"), params![user])?;
    }
    Ok(playlists)
}

pub fn put_listening(conn: &Connection, user: &str, date: &str, songs_json: &str) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO listening (user, date, songs) VALUES (?1, ?2, ?3) ON CONFLICT(user) DO UPDATE SET date = ?2, songs = ?3", params![user, date, songs_json])?;
    Ok(())
}

/// The date and the songs this person last sent.
pub fn listening(conn: &Connection, user: &str) -> rusqlite::Result<Option<(String, String)>> {
    conn.query_row("SELECT date, songs FROM listening WHERE user = ?1", params![user], |r| Ok((r.get(0)?, r.get(1)?))).optional()
}

/// What the others who share have listened to, leaving out anyone blocked by this person or who blocked them.
pub fn others_listening(conn: &Connection, user: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT l.songs FROM listening l JOIN users u ON u.name = l.user
         WHERE u.share_mixes = 1 AND u.name != ?1
           AND NOT EXISTS (SELECT 1 FROM blocks b WHERE (b.blocker = ?1 AND b.blocked = u.name) OR (b.blocker = u.name AND b.blocked = ?1))
         ORDER BY u.name",
    )?
    .query_map(params![user], |r| r.get(0))?
    .collect()
}

/// The songs of the last 14 lists before `date`.
pub fn recent_songs(conn: &Connection, user: &str, date: &str) -> rusqlite::Result<Vec<String>> {
    let lists = conn
        .prepare("SELECT songs FROM day_lists WHERE user = ?1 AND date < ?2 AND songs IS NOT NULL ORDER BY date DESC LIMIT 14")?
        .query_map(params![user, date], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(lists.into_iter().flat_map(|j| list(Some(j))).collect())
}

/// The day's candidates (`None` until they are made) and list (`None` until one is saved).
pub type Day = (Option<Vec<String>>, Option<Vec<String>>);

pub fn day_list(conn: &Connection, user: &str, date: &str) -> rusqlite::Result<Day> {
    let row = conn.query_row("SELECT candidates, songs FROM day_lists WHERE user = ?1 AND date = ?2", params![user, date], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<String>>(1)?))).optional()?;
    let (candidates, songs) = row.unwrap_or_default();
    Ok((candidates.map(|j| list(Some(j))), songs.map(|j| list(Some(j)))))
}

/// Keep what is not there yet for that date: the first candidates and the first list stay.
pub fn keep_day(conn: &Connection, user: &str, date: &str, candidates: Option<&str>, songs: Option<&str>) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO day_lists (user, date, candidates, songs) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(user, date) DO UPDATE SET candidates = COALESCE(candidates, ?3), songs = COALESCE(songs, ?4)",
        params![user, date, candidates, songs],
    )?;
    conn.execute("DELETE FROM day_lists WHERE user = ?1 AND date NOT IN (SELECT date FROM day_lists WHERE user = ?1 ORDER BY date DESC LIMIT ?2)", params![user, DAY_LISTS_KEPT])?;
    Ok(())
}

/// The recorded playlist of a mix and the date it was last written.
pub fn mix_playlist(conn: &Connection, user: &str, mix: &str) -> rusqlite::Result<Option<(String, Option<String>)>> {
    conn.query_row("SELECT playlist, written FROM mix_playlists WHERE user = ?1 AND mix = ?2", params![user, mix], |r| Ok((r.get(0)?, r.get(1)?))).optional()
}

/// Record a mix's playlist: the first one stays, unless `replaces` names it. The new one has not been written yet.
pub fn put_mix_playlist(conn: &Connection, user: &str, mix: &str, playlist: &str, replaces: Option<&str>) -> rusqlite::Result<()> {
    conn.execute("INSERT OR IGNORE INTO mix_playlists (user, mix, playlist) VALUES (?1, ?2, ?3)", params![user, mix, playlist])?;
    if let Some(old) = replaces {
        conn.execute("UPDATE mix_playlists SET playlist = ?3, written = NULL WHERE user = ?1 AND mix = ?2 AND playlist = ?4", params![user, mix, playlist, old])?;
    }
    Ok(())
}

/// Note that the playlist holds the list of `date`; an earlier date does not take it back.
pub fn mix_written(conn: &Connection, user: &str, mix: &str, date: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE mix_playlists SET written = ?3 WHERE user = ?1 AND mix = ?2 AND (written IS NULL OR written < ?3)", params![user, mix, date])?;
    Ok(())
}

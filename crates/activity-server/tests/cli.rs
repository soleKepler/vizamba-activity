//! The operator's commands for a person's data, run as the built program.

use activity_server::db;
use std::{path::PathBuf, process::Command};

/// A data folder of its own, removed when the test ends.
struct Data(PathBuf);

impl Data {
    fn new(name: &str) -> Data {
        let dir = std::env::temp_dir().join(format!("activity-cli-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Data(dir)
    }

    fn open(&self) -> rusqlite::Connection {
        db::open(&self.0.join("activity.db")).unwrap()
    }

    /// Runs the program on this folder, with no `NAVIDROME_URL`; gives whether it succeeded and what it said.
    fn run(&self, args: &[&str]) -> (bool, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_soundera-activity")).args(args).env("DATA_DIR", &self.0).env_remove("NAVIDROME_URL").output().unwrap();
        (out.status.success(), format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr)))
    }
}

impl Drop for Data {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Bob with one of everything, and two others around him.
fn seed(conn: &rusqlite::Connection) {
    for (name, since) in [("alice", 1), ("bob", 2), ("cara", 3)] {
        db::touch_user(conn, name, since).unwrap();
    }
    db::follow(conn, "bob", "alice", 1).unwrap();
    db::follow(conn, "alice", "bob", 1).unwrap();
    db::follow(conn, "alice", "cara", 1).unwrap();
    db::block(conn, "cara", "bob").unwrap();
    db::add_reaction(conn, "bob", "alice", "s1", "fire", 10).unwrap();
    let said = db::add_message(conn, "bob", "hello", None, None, None, 10, u64::MAX).unwrap();
    db::add_message(conn, "alice", "for bob", None, Some("bob"), None, 11, u64::MAX).unwrap();
    db::add_message(conn, "alice", "for all", None, None, None, 12, u64::MAX).unwrap();
    db::toggle_message_reaction(conn, said, "alice", "🎉").unwrap();
    db::put_avatar(conn, "bob", b"png", 1).unwrap();
    db::put_profile(conn, "bob", "{}", 1).unwrap();
    db::put_listening(conn, "bob", "2026-01-01", "[]").unwrap();
    db::keep_day(conn, "bob", "2026-01-01", Some("[]"), None).unwrap();
    db::put_mix_playlist(conn, "bob", "today", "p1", None).unwrap();
}

/// How many rows anywhere name `user`.
fn rows_naming(conn: &rusqlite::Connection, user: &str) -> i64 {
    let columns = [("users", "name"), ("follows", "follower"), ("follows", "followee"), ("blocks", "blocker"), ("blocks", "blocked"), ("reactions", "from_user"), ("reactions", "to_user"), ("messages", "from_user"), ("messages", "to_user"), ("message_reactions", "user"), ("avatars", "user"), ("profiles", "user"), ("listening", "user"), ("day_lists", "user"), ("mix_playlists", "user")];
    columns.iter().map(|(t, c)| conn.query_row(&format!("SELECT COUNT(*) FROM {t} WHERE {c} = ?1"), [user], |r| r.get::<_, i64>(0)).unwrap()).sum()
}

#[test]
fn a_person_can_be_removed_with_everything_kept_about_them() {
    let data = Data::new("remove");
    std::fs::create_dir_all(&data.0).unwrap();
    seed(&data.open());
    let (ok, said) = data.run(&["--remove-user", "nobody"]);
    assert!(!ok && said.contains("no user"), "{said}");
    let (ok, said) = data.run(&["--remove-user", "bob"]);
    assert!(ok, "{said}");
    let conn = data.open();
    assert_eq!(rows_naming(&conn, "bob"), 0);
    assert_eq!(db::following(&conn, "alice").unwrap(), ["cara"], "the others keep theirs");
    assert_eq!(db::messages_for(&conn, "alice", 0, 50).unwrap().iter().map(|m| m.body.clone()).collect::<Vec<_>>(), ["for all"]);
    assert_eq!(conn.query_row("SELECT COUNT(*) FROM message_reactions", [], |r| r.get::<_, i64>(0)).unwrap(), 0, "nothing left on his message");
}

#[test]
fn a_renamed_person_keeps_their_data_and_the_old_name_holds_nothing() {
    let data = Data::new("rename");
    std::fs::create_dir_all(&data.0).unwrap();
    seed(&data.open());
    let (ok, said) = data.run(&["--rename-user", "bob", "cara"]);
    assert!(!ok && said.contains("already"), "nothing is merged into someone else: {said}");
    let before = rows_naming(&data.open(), "bob");
    let (ok, said) = data.run(&["--rename-user", "bob", "robert"]);
    assert!(ok, "{said}");
    let conn = data.open();
    assert_eq!((rows_naming(&conn, "bob"), rows_naming(&conn, "robert")), (0, before));
    assert_eq!(db::get_avatar(&conn, "robert").unwrap().unwrap().0, b"png");
}

#[test]
fn the_user_commands_make_nothing_where_there_is_no_database() {
    let data = Data::new("missing");
    let (ok, said) = data.run(&["--remove-user", "bob"]);
    assert!(!ok && said.contains("DATA_DIR"), "{said}");
    assert!(!data.0.exists());
}

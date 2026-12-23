//! Protocol types and the rules that need no network: session tokens and the presence board.

pub mod devices;
pub mod mixes;
pub mod party;
pub mod presence;
pub mod session;
pub mod social;

pub use presence::{PlayState, PresenceBoard, PresenceUpdate, PRESENCE_TTL_MS};
pub use session::SessionKey;
pub use social::{ChatMessage, ProfileSummary, ReactionKind, Ranked, ReplyRef};

/// Makes a text that is only shown (mostly from a music file's tags) fit to keep: control characters become spaces and
/// what is too long is cut. Refusing it instead would fail the whole call over one odd tag. Never for ids.
pub fn clean_text(text: &mut String, max_chars: usize) {
    if text.chars().count() > max_chars || text.chars().any(char::is_control) {
        *text = text.chars().take(max_chars).map(|c| if c.is_control() { ' ' } else { c }).collect();
    }
}

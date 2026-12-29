//! Joining a standing booking (`nicely serve --share NAME:MEM:MAX`, ADR 0005) with `--share NAME`.
use crate::enc;

/// The `WANT` key that joins share `name`. A nested task gets none and a warning: it carves its
/// grant from its parent's and never queues on the server, so no share's cap can hold it (waiting
/// on a slot while the parent holds its grant would be hold-and-wait).
pub fn want_key_or_warn(name: Option<&str>, nested: bool) -> String {
    match name {
        Some(name) if nested => {
            eprintln!(
                "nicely: --share {name} is ignored: a nested task runs inside its parent's grant, so the share's cap doesn't hold it; put --share on the outermost nicely"
            );
            String::new()
        }
        Some(name) => format!(" share={}", enc(name)),
        None => String::new(),
    }
}

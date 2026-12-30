use crate::enc;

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

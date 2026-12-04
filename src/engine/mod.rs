//! Layered pure-step server engine (ADR 0001).
//!
//! Layers:
//! - L0 (`wire`): strongly typed `WirePacket`s parsed once at the OS/socket boundary.
//! - L1 (`session`): connection role binding and typed `DomainFact` projection.
//! - L2 (`world`): passive carried world facts (`WorldState`), ownership tree, `PendingOps`, `Ctl`.
//! - L3 (`schedule`): pure ephemeral `SchedulePlan` projection + atomic commit.
//! - L4 (`effect`): typed `Effect`s, `EventRecord` structs, and `Snapshot` projection.
//!
//! No IO, OS calls, or clocks are permitted anywhere in `src/engine/` (enforced by unit test).
#![allow(dead_code)] // Removed once runtime::serve replaces the legacy server loop.

pub mod session;
pub mod types;
pub mod wire;
pub mod world;

#[cfg(test)]
mod purity_tests {
    /// Verifies that production code in `src/engine/` never touches IO, OS, threads, or clocks.
    #[test]
    fn engine_module_has_no_io_os_or_clock_imports() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/engine");
        let forbidden = [
            "std::io",
            "std::fs",
            "std::net",
            "std::process",
            "std::thread",
            "std::env",
            "libc::",
            "Instant::now",
            "SystemTime::now",
            "std::time::Instant",
            "std::time::SystemTime",
        ];
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            if path.file_name().and_then(|n| n.to_str()) == Some("proptests.rs") {
                continue;
            }
            let body = std::fs::read_to_string(&path).unwrap();
            // Only scan production code before `#[cfg(test)]`.
            let prod = body.split("#[cfg(test)]").next().unwrap_or(&body);
            for pat in forbidden {
                assert!(
                    !prod.contains(pat),
                    "forbidden impurity `{pat}` found in {}",
                    path.display()
                );
            }
        }
    }
}

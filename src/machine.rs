//! Test-only: `NICELY_TEST_MACHINE="cpus=N,mem_avail=MB"` gives `nicely serve` a fixed machine, so
//! a test's verdict depends on the code, never on the host it runs on. Not a user setting, and not
//! in the README: it makes the server ignore the real machine's cores, memory and memory pressure.

/// The machine a test fixes: its cores and the memory the OS reports available, MB.
#[derive(Debug, PartialEq)]
pub struct Fixed {
    pub cpus: usize,
    pub mem_avail: usize,
}

/// Parses `cpus=N,mem_avail=MB`: both keys, once each, positive integers, nothing else.
pub fn parse(_v: &str) -> Result<Fixed, String> {
    Err("not implemented".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_test_machine_is_both_keys_once_each_as_positive_integers() {
        assert_eq!(
            parse("cpus=8,mem_avail=6000"),
            Ok(Fixed {
                cpus: 8,
                mem_avail: 6000
            })
        );
        assert_eq!(
            parse("mem_avail=500,cpus=3"),
            Ok(Fixed {
                cpus: 3,
                mem_avail: 500
            })
        );
        for bad in [
            "",
            "cpus=8",
            "mem_avail=6000",
            "cpus=8,mem_avail=6000,swap=0",
            "cpus=8,cpus=4,mem_avail=6000",
            "cpus=0,mem_avail=6000",
            "cpus=8,mem_avail=0",
            "cpus=eight,mem_avail=6000",
            "cpus=8,mem_avail=6G",
            "cpus=8;mem_avail=6000",
            "cpus=8,mem_avail",
            " cpus=8,mem_avail=6000",
        ] {
            assert!(parse(bad).is_err(), "accepted {bad:?}");
        }
    }
}

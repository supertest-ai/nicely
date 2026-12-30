use std::sync::OnceLock;

#[derive(Debug, PartialEq)]
pub struct Fixed {
    pub cpus: usize,
    pub mem_avail: usize,
    pub mem_ceiling: Option<usize>,
    pub swap_used_bytes: Option<u64>,
}

const VAR: &str = "NICELY_TEST_MACHINE";
static FIXED: OnceLock<Fixed> = OnceLock::new();

pub fn fixed() -> Option<&'static Fixed> {
    FIXED.get()
}

pub fn from_env() -> Result<Option<&'static Fixed>, String> {
    #[cfg(not(debug_assertions))]
    {
        Ok(None)
    }
    #[cfg(debug_assertions)]
    {
        let Some(v) = std::env::var_os(VAR) else {
            return Ok(None);
        };
        let v = v.to_string_lossy();
        let m = parse(&v).map_err(|e| format!("{VAR}={v:?}: {e}"))?;
        Ok(Some(FIXED.get_or_init(|| m)))
    }
}

pub fn parse(v: &str) -> Result<Fixed, String> {
    let (mut cpus, mut mem_avail, mut mem_ceiling, mut swap_used_bytes) = (None, None, None, None);
    for kv in v.split(',') {
        let (k, raw) = kv
            .split_once('=')
            .ok_or_else(|| format!("{kv:?} is not key=value"))?;
        if k == "swap_used_bytes" {
            let bytes = raw.parse::<u64>().map_err(|_| {
                "swap_used_bytes must be a non-negative integer (bytes)".to_string()
            })?;
            if swap_used_bytes.replace(bytes).is_some() {
                return Err("swap_used_bytes is given twice".into());
            }
            continue;
        }
        let slot = match k {
            "cpus" => &mut cpus,
            "mem_avail" => &mut mem_avail,
            "mem_ceiling" => &mut mem_ceiling,
            _ => {
                return Err(format!(
                    "unknown key {k:?}; the keys are cpus, mem_avail, and optional mem_ceiling or swap_used_bytes"
                ));
            }
        };
        let n = raw.parse().ok().filter(|&n: &usize| n > 0).ok_or_else(|| {
            format!("{k} must be a positive integer (mem_avail and mem_ceiling in MB)")
        })?;
        if slot.replace(n).is_some() {
            return Err(format!("{k} is given twice"));
        }
    }
    match (cpus, mem_avail) {
        (Some(cpus), Some(mem_avail)) => Ok(Fixed {
            cpus,
            mem_avail,
            mem_ceiling,
            swap_used_bytes,
        }),
        _ => Err("both cpus=N and mem_avail=MB are needed".into()),
    }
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
                mem_avail: 6000,
                mem_ceiling: None,
                swap_used_bytes: None,
            })
        );
        assert_eq!(
            parse("mem_avail=500,cpus=3"),
            Ok(Fixed {
                cpus: 3,
                mem_avail: 500,
                mem_ceiling: None,
                swap_used_bytes: None,
            })
        );
        assert_eq!(
            parse("cpus=4,mem_avail=6000,mem_ceiling=8000,swap_used_bytes=0"),
            Ok(Fixed {
                cpus: 4,
                mem_avail: 6000,
                mem_ceiling: Some(8000),
                swap_used_bytes: Some(0),
            })
        );
        assert_eq!(
            parse("cpus=4,mem_avail=6000,swap_used_bytes=1048576"),
            Ok(Fixed {
                cpus: 4,
                mem_avail: 6000,
                mem_ceiling: None,
                swap_used_bytes: Some(1_048_576),
            })
        );
        for bad in [
            "",
            "cpus=8",
            "mem_avail=6000",
            "cpus=8,mem_avail=6000,swap=0",
            "cpus=8,mem_avail=6000,swap_used_bytes=-1",
            "cpus=8,mem_avail=6000,swap_used_bytes=1M",
            "cpus=8,mem_avail=6000,swap_used_bytes=0,swap_used_bytes=1",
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

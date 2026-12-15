//! NVIDIA device discovery and per-attempt isolation settings.
//!
//! Discovery runs once per agent start, before the registration claim is
//! journaled, so the server reserves only devices this process reported.
use dispatch_protocol::v1::GpuDevice;
use serde::Deserialize;
use std::{fmt, path::PathBuf, process::Command, time::Duration};

/// Mirrors the server's per-host bound (store.MaxWorkerGPUs).
pub const MAX_DEVICES: usize = 64;

#[derive(Debug, PartialEq, Eq)]
pub enum GpuError {
    /// The discovery tool could not be run or did not finish in time.
    Unavailable,
    /// Output did not match the documented CSV contract.
    Malformed,
}
impl fmt::Display for GpuError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "GPU discovery unavailable",
            Self::Malformed => "GPU discovery returned malformed inventory",
        })
    }
}
impl std::error::Error for GpuError {}

/// A source of the host's whole-device inventory. Production uses `nvidia-smi`;
/// tests and development hosts without hardware use a static list.
pub trait GpuDiscovery {
    fn discover(&self) -> Result<Vec<GpuDevice>, GpuError>;
}

/// Queries `nvidia-smi`, which ships with the NVIDIA driver and reads NVML.
/// Source: https://docs.nvidia.com/deploy/nvidia-smi/index.html (--query-gpu)
pub struct NvidiaSmi {
    pub path: PathBuf,
    pub timeout: Duration,
}

pub const NVIDIA_SMI_QUERY: &str = "--query-gpu=index,uuid,name,memory.total,compute_cap";

impl GpuDiscovery for NvidiaSmi {
    fn discover(&self) -> Result<Vec<GpuDevice>, GpuError> {
        let mut child = Command::new(&self.path)
            .args([NVIDIA_SMI_QUERY, "--format=csv,noheader,nounits"])
            .env_clear()
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|_| GpuError::Unavailable)?;
        // A wedged driver can hang nvidia-smi indefinitely. Bound startup so the
        // agent reports an explicit failure instead of never registering.
        let deadline = std::time::Instant::now() + self.timeout;
        loop {
            match child.try_wait() {
                Ok(Some(status)) if status.success() => break,
                Ok(Some(_)) | Err(_) => return Err(GpuError::Unavailable),
                Ok(None) if std::time::Instant::now() >= deadline => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(GpuError::Unavailable);
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            }
        }
        let mut output = Vec::new();
        use std::io::Read;
        child
            .stdout
            .take()
            .ok_or(GpuError::Unavailable)?
            .take(1 << 20)
            .read_to_end(&mut output)
            .map_err(|_| GpuError::Unavailable)?;
        parse_nvidia_smi(&String::from_utf8(output).map_err(|_| GpuError::Malformed)?)
    }
}

/// Static inventory from the agent configuration.
pub struct StaticDevices(pub Vec<GpuDevice>);
impl GpuDiscovery for StaticDevices {
    fn discover(&self) -> Result<Vec<GpuDevice>, GpuError> {
        validate(&self.0)?;
        Ok(self.0.clone())
    }
}

/// Parses `index, uuid, name, memory.total [MiB], compute_cap` rows. Any
/// malformed row rejects the whole inventory: registering a partial device list
/// would let the server reserve a device whose identity was never confirmed.
pub fn parse_nvidia_smi(output: &str) -> Result<Vec<GpuDevice>, GpuError> {
    let mut devices = Vec::new();
    for line in output.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let fields: Vec<_> = line.split(',').map(str::trim).collect();
        let [index, uuid, name, memory, capability] = fields[..] else {
            return Err(GpuError::Malformed);
        };
        let index: u32 = index.parse().map_err(|_| GpuError::Malformed)?;
        let memory_mib: u64 = memory.parse().map_err(|_| GpuError::Malformed)?;
        let compute_capability = parse_capability(capability).ok_or(GpuError::Malformed)?;
        devices.push(GpuDevice {
            uuid: uuid.into(),
            index,
            model: name.into(),
            memory_bytes: memory_mib.checked_mul(1 << 20).ok_or(GpuError::Malformed)?,
            compute_capability,
        });
    }
    validate(&devices)?;
    Ok(devices)
}

/// "8.6" -> 86. Minor versions are single digits for every shipped architecture.
fn parse_capability(value: &str) -> Option<u32> {
    let (major, minor) = value.split_once('.')?;
    if !(1..=2).contains(&major.len()) || minor.len() != 1 || major.starts_with('0') {
        return None;
    }
    Some(major.parse::<u32>().ok()? * 10 + minor.parse::<u32>().ok()?)
}

/// Applies the same bounds as the server and the worker_gpus CHECK constraints.
pub fn validate(devices: &[GpuDevice]) -> Result<(), GpuError> {
    if devices.len() > MAX_DEVICES {
        return Err(GpuError::Malformed);
    }
    for (i, d) in devices.iter().enumerate() {
        if !valid_uuid(&d.uuid)
            || !valid_model(&d.model)
            || d.index as usize >= MAX_DEVICES
            || d.memory_bytes == 0
            || d.memory_bytes % (1 << 20) != 0
            || d.memory_bytes >> 20 > 16_777_216
            || !(10..=999).contains(&d.compute_capability)
            || devices[..i]
                .iter()
                .any(|p| p.index == d.index || p.uuid.eq_ignore_ascii_case(&d.uuid))
        {
            return Err(GpuError::Malformed);
        }
    }
    Ok(())
}

pub fn valid_uuid(value: &str) -> bool {
    crate::gpu_uuid(value)
}

fn valid_model(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b" _.()/+-".contains(b))
}

/// How assigned devices reach the container.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum GpuIsolation {
    /// Docker `DeviceRequests` with the NVIDIA driver for exactly the assigned
    /// UUIDs. Requires the NVIDIA Container Toolkit on the host.
    #[default]
    Nvidia,
    /// Development only: set the visibility variables without requesting
    /// devices, so hosts without GPUs can exercise the full assignment path.
    /// Refused by the strict production profile.
    DevelopmentEnv,
}

/// Agent configuration for GPU hosts. Absent means a CPU-only worker.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GpuConfig {
    pub discovery: DiscoveryMode,
    #[serde(default = "default_nvidia_smi")]
    pub nvidia_smi: PathBuf,
    #[serde(default)]
    pub devices: Vec<StaticDevice>,
    #[serde(default)]
    pub isolation: GpuIsolation,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum DiscoveryMode {
    NvidiaSmi,
    Static,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticDevice {
    pub uuid: String,
    pub index: u32,
    pub model: String,
    pub memory_mib: u64,
    pub compute_capability: String,
}

fn default_nvidia_smi() -> PathBuf {
    PathBuf::from("/usr/bin/nvidia-smi")
}

impl GpuConfig {
    /// Static lists belong only to static discovery, and the tool path must be
    /// absolute so a relative name is never resolved through an attacker's PATH.
    pub fn validate(&self) -> bool {
        match self.discovery {
            DiscoveryMode::NvidiaSmi => self.devices.is_empty() && self.nvidia_smi.is_absolute(),
            DiscoveryMode::Static => !self.devices.is_empty() && self.static_devices().is_ok(),
        }
    }

    fn static_devices(&self) -> Result<Vec<GpuDevice>, GpuError> {
        let devices = self
            .devices
            .iter()
            .map(|d| {
                Ok(GpuDevice {
                    uuid: d.uuid.clone(),
                    index: d.index,
                    model: d.model.clone(),
                    memory_bytes: d
                        .memory_mib
                        .checked_mul(1 << 20)
                        .ok_or(GpuError::Malformed)?,
                    compute_capability: parse_capability(&d.compute_capability)
                        .ok_or(GpuError::Malformed)?,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        validate(&devices)?;
        Ok(devices)
    }

    pub fn discover(&self) -> Result<Vec<GpuDevice>, GpuError> {
        let mut devices = match self.discovery {
            DiscoveryMode::NvidiaSmi => NvidiaSmi {
                path: self.nvidia_smi.clone(),
                timeout: Duration::from_secs(20),
            }
            .discover()?,
            DiscoveryMode::Static => StaticDevices(self.static_devices()?).discover()?,
        };
        devices.sort_by_key(|d| d.index);
        Ok(devices)
    }
}

/// Environment that scopes CUDA and the NVIDIA runtime hook to the assigned
/// devices. CPU-only attempts get `void` so a host whose default Docker runtime
/// is `nvidia` cannot expose every device through the image's own environment.
pub fn visibility_env(devices: &[String]) -> Vec<String> {
    if devices.is_empty() {
        return vec!["NVIDIA_VISIBLE_DEVICES=void".into()];
    }
    let list = devices.join(",");
    vec![
        format!("NVIDIA_VISIBLE_DEVICES={list}"),
        format!("CUDA_VISIBLE_DEVICES={list}"),
        format!("DISPATCH_GPU_UUIDS={list}"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    // Captured format of `nvidia-smi --query-gpu=index,uuid,name,memory.total,
    // compute_cap --format=csv,noheader,nounits` on a two-GPU host.
    const TWO_GPUS: &str =
        "0, GPU-5d8f0c2a-1b3c-4d5e-8f90-123456789abc, NVIDIA A100-SXM4-80GB, 81920, 8.0\n\
1, GPU-6e9a1d3b-2c4d-5e6f-9a01-23456789abcd, NVIDIA L4, 23034, 8.9\n";

    #[test]
    fn parses_nvidia_smi_inventory() {
        let devices = parse_nvidia_smi(TWO_GPUS).unwrap();
        assert_eq!(devices.len(), 2);
        assert_eq!(devices[0].model, "NVIDIA A100-SXM4-80GB");
        assert_eq!(devices[0].memory_bytes, 81920 << 20);
        assert_eq!(devices[0].compute_capability, 80);
        assert_eq!(devices[1].index, 1);
        assert_eq!(devices[1].compute_capability, 89);
        assert!(parse_nvidia_smi("").unwrap().is_empty());
    }

    #[test]
    fn rejects_partial_or_ambiguous_inventory() {
        for bad in [
            "0, GPU-5d8f0c2a, NVIDIA L4, 23034\n",
            "0, GPU-5d8f0c2a, NVIDIA L4, [N/A], 8.9\n",
            "0, GPU-5d8f0c2a, NVIDIA L4, 23034, 8.10\n",
            "0, 5d8f0c2a-1b3c, NVIDIA L4, 23034, 8.9\n",
            "0, GPU-5d8f0c2a, NVIDIA L4, 23034, 8.9\n0, GPU-6e9a1d3b, NVIDIA L4, 23034, 8.9\n",
            "0, GPU-5d8f0c2a, NVIDIA L4, 23034, 8.9\n1, GPU-5D8F0C2A, NVIDIA L4, 23034, 8.9\n",
            "0, GPU-5d8f0c2a, NVIDIA\tL4, 23034, 8.9\n",
        ] {
            assert_eq!(parse_nvidia_smi(bad), Err(GpuError::Malformed), "{bad}");
        }
    }

    #[test]
    fn missing_or_failing_tool_is_unavailable() {
        let missing = NvidiaSmi {
            path: "/nonexistent/nvidia-smi".into(),
            timeout: Duration::from_secs(1),
        };
        assert_eq!(missing.discover(), Err(GpuError::Unavailable));
        let failing = NvidiaSmi {
            path: "/bin/false".into(),
            timeout: Duration::from_secs(1),
        };
        assert_eq!(failing.discover(), Err(GpuError::Unavailable));
    }

    #[test]
    fn hung_tool_is_bounded() {
        let dir = std::env::temp_dir().join(format!("dispatch-gpu-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("nvidia-smi");
        std::fs::write(&script, "#!/bin/sh\nexec sleep 30\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let started = std::time::Instant::now();
        let hung = NvidiaSmi {
            path: script,
            timeout: Duration::from_millis(200),
        };
        assert_eq!(hung.discover(), Err(GpuError::Unavailable));
        assert!(started.elapsed() < Duration::from_secs(5));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn fake_tool_output_is_discovered() {
        let dir = std::env::temp_dir().join(format!("dispatch-gpu-fake-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("nvidia-smi");
        std::fs::write(&script, format!("#!/bin/sh\nprintf '%s' '{TWO_GPUS}'\n")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = GpuConfig {
            discovery: DiscoveryMode::NvidiaSmi,
            nvidia_smi: script,
            devices: Vec::new(),
            isolation: GpuIsolation::Nvidia,
        };
        assert!(config.validate());
        assert_eq!(config.discover().unwrap().len(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn configuration_rules() {
        let device = StaticDevice {
            uuid: "GPU-00000000-0000-0000-0000-000000000001".into(),
            index: 0,
            model: "NVIDIA L4".into(),
            memory_mib: 23034,
            compute_capability: "8.9".into(),
        };
        let mut config = GpuConfig {
            discovery: DiscoveryMode::Static,
            nvidia_smi: default_nvidia_smi(),
            devices: vec![device.clone()],
            isolation: GpuIsolation::DevelopmentEnv,
        };
        assert!(config.validate());
        assert_eq!(config.discover().unwrap()[0].compute_capability, 89);
        config.devices.push(device);
        assert!(!config.validate(), "duplicate static device accepted");
        config.devices.clear();
        assert!(!config.validate(), "empty static inventory accepted");
        config.discovery = DiscoveryMode::NvidiaSmi;
        config.nvidia_smi = "nvidia-smi".into();
        assert!(!config.validate(), "PATH-relative tool accepted");
    }

    #[test]
    fn visibility_is_explicit_for_cpu_and_gpu_attempts() {
        assert_eq!(visibility_env(&[]), vec!["NVIDIA_VISIBLE_DEVICES=void"]);
        let env = visibility_env(&["GPU-a1b2c3d4".into(), "GPU-e5f6a7b8".into()]);
        assert!(env.contains(&"CUDA_VISIBLE_DEVICES=GPU-a1b2c3d4,GPU-e5f6a7b8".to_string()));
        assert!(env.contains(&"NVIDIA_VISIBLE_DEVICES=GPU-a1b2c3d4,GPU-e5f6a7b8".to_string()));
    }
}

//! The id and the name of this machine.
#![allow(unsafe_code)]

/// `None` when the system has none that this process can read.
///
/// The text is the one that the TypeScript SDK reads. A coordinator uses its hash to see that a
/// device replaces another one of the same machine. It proves nothing.
pub fn machine_id() -> Option<String> {
    read().filter(|id| !id.is_empty())
}

/// The `IOPlatformUUID`.
#[cfg(target_os = "macos")]
fn read() -> Option<String> {
    let mut id = [0_u8; 16];
    let patience = libc::timespec {
        tv_sec: 2,
        tv_nsec: 0,
    };
    // SAFETY: the call writes 16 bytes, and both pointers live through it.
    if unsafe { libc::gethostuuid(id.as_mut_ptr(), &patience) } != 0 {
        return None;
    }
    let hex: String = id.iter().map(|byte| format!("{byte:02X}")).collect();
    Some(
        [
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..],
        ]
        .join("-"),
    )
}

#[cfg(windows)]
fn read() -> Option<String> {
    use windows_sys::Win32::System::Registry::{HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ, RegGetValueW};
    use windows_sys::w;

    let mut text = [0_u16; 64];
    let mut bytes = size_of_val(&text) as u32;
    // SAFETY: two constant names, and a buffer of `bytes` bytes that lives through the call.
    let error = unsafe {
        RegGetValueW(
            HKEY_LOCAL_MACHINE,
            w!("SOFTWARE\\Microsoft\\Cryptography"),
            w!("MachineGuid"),
            RRF_RT_REG_SZ,
            std::ptr::null_mut(),
            text.as_mut_ptr().cast(),
            &mut bytes,
        )
    };
    // The size includes the NUL that the call puts at the end.
    let length = (bytes as usize / 2).checked_sub(1)?;
    (error == 0).then(|| String::from_utf16_lossy(&text[..length]).trim().to_owned())
}

#[cfg(not(any(target_os = "macos", windows)))]
fn read() -> Option<String> {
    ["/etc/machine-id", "/var/lib/dbus/machine-id"]
        .into_iter()
        .filter_map(|path| std::fs::read_to_string(path).ok())
        .map(|text| text.trim().to_owned())
        .find(|id| !id.is_empty())
}

/// The name of this machine in its network, for a person who has to know it again. `None` when it has
/// none that is text.
#[cfg(unix)]
pub fn host_name() -> Option<String> {
    // POSIX allows 255 bytes.
    let mut name = [0_u8; 256];
    // SAFETY: the call writes at most as many bytes as the buffer has, which lives through it.
    if unsafe { libc::gethostname(name.as_mut_ptr().cast(), name.len()) } != 0 {
        return None;
    }
    let length = name.iter().position(|byte| *byte == 0)?;
    let name = std::str::from_utf8(&name[..length]).ok()?;
    (!name.is_empty()).then(|| name.to_owned())
}

/// The name of this machine in its network, for a person who has to know it again. `None` when it has
/// none that is text.
#[cfg(windows)]
pub fn host_name() -> Option<String> {
    std::env::var("COMPUTERNAME").ok()
}

/// `true` when this process was started to outlive its terminal, as by `nohup`.
#[cfg(unix)]
pub fn ignores_hangup() -> bool {
    // SAFETY: all zeros is a valid value of this plain C structure.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    // SAFETY: the call only reads the action of the signal into a value that lives through it.
    let read = unsafe { libc::sigaction(libc::SIGHUP, std::ptr::null(), &mut action) };
    read == 0 && action.sa_sigaction == libc::SIG_IGN
}

/// The commands that the TypeScript SDK runs.
#[cfg(any(target_os = "macos", windows))]
#[test]
fn the_id_is_the_one_that_the_typescript_sdk_reads() {
    let (program, arguments) = if cfg!(windows) {
        let key = "HKLM\\SOFTWARE\\Microsoft\\Cryptography";
        ("reg", vec!["query", key, "/v", "MachineGuid"])
    } else {
        ("ioreg", vec!["-rd1", "-c", "IOPlatformExpertDevice"])
    };
    let output = std::process::Command::new(program)
        .args(arguments)
        .output()
        .unwrap();
    let id = machine_id().unwrap();
    assert_eq!(id.len(), 36);
    // The id is not for a log, so this prints none.
    assert!(String::from_utf8_lossy(&output.stdout).contains(&id));
}

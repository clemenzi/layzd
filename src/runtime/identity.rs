use super::{uid, unsafe_record};
use nix::{errno::Errno, libc, sys::signal::Signal};
#[cfg(target_os = "macos")]
use nix::{sys::signal::kill, unistd::Pid};
use serde::{Deserialize, Serialize};
#[cfg(target_os = "linux")]
use std::{
    fs,
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::PathBuf,
};
use std::{io, process::Command};

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Identity {
    pub(super) pid: i32,
    pub(super) group: i32,
    birth: String,
}

pub(super) fn group_members(group: i32) -> io::Result<Vec<i32>> {
    // ps is used only during crash recovery, never during normal supervision.
    let output = Command::new("/bin/ps")
        .args(["-ax", "-o", "pid=", "-o", "pgid=", "-o", "stat="])
        .output()?;
    if !output.status.success() {
        return Err(unsafe_record("could not inspect process groups"));
    }
    let output = std::str::from_utf8(&output.stdout)
        .map_err(|_| unsafe_record("invalid process group listing"))?;
    let mut members = Vec::new();
    for line in output.lines() {
        let mut fields = line.split_whitespace();
        let pid = fields.next().and_then(|value| value.parse::<i32>().ok());
        let pgid = fields.next().and_then(|value| value.parse::<i32>().ok());
        let status = fields.next();
        let (Some(pid), Some(pgid), Some(status)) = (pid, pgid, status) else {
            return Err(unsafe_record("invalid process group listing"));
        };
        if pgid == group && !status.starts_with('Z') {
            members.push(pid);
        }
    }
    Ok(members)
}

pub(super) fn signal_process(expected: &Identity, signal: Signal) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    let fd = {
        use std::os::fd::{FromRawFd, OwnedFd};
        // SAFETY: pidfd_open takes the PID and flags, returning an owned fd.
        let result = unsafe { libc::syscall(libc::SYS_pidfd_open, expected.pid, 0) };
        let fd = match Errno::result(result) {
            Ok(fd) => fd,
            Err(Errno::ESRCH) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        // SAFETY: successful pidfd_open returned a new descriptor.
        unsafe { OwnedFd::from_raw_fd(fd as i32) }
    };

    #[cfg(target_os = "macos")]
    let mut token = match audit_token(expected.pid) {
        Ok(token) => token,
        Err(_) if capture(expected.pid)?.is_none() => return Ok(()),
        Err(error) => return Err(error),
    };

    // Never signal a bare recorded PID or a process that left its group.
    match capture(expected.pid)? {
        None => return Ok(()),
        Some(current) if &current == expected => {}
        Some(_) => {
            return Err(unsafe_record(
                "process identity changed; refusing to signal",
            ));
        }
    };

    #[cfg(target_os = "linux")]
    // SAFETY: the pidfd identifies the verified process even if its numeric
    // PID is reused before signal delivery.
    let result = Errno::result(unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            signal as i32,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    })
    .map(|_| ());
    #[cfg(target_os = "macos")]
    // SAFETY: the audit token came from the verified process. The kernel
    // checks its PID version when delivering the signal.
    let result = match unsafe { proc_signal_with_audittoken(&mut token, signal as i32) } {
        0 => Ok(()),
        error => Err(Errno::from_raw(error)),
    };

    match result {
        Ok(()) | Err(Errno::ESRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(target_os = "linux")]
pub(super) fn capture(pid: i32) -> io::Result<Option<Identity>> {
    let path = PathBuf::from(format!("/proc/{pid}"));
    let metadata = match fs::metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if metadata.uid() != uid() {
        return Err(unsafe_record("process owner mismatch"));
    }
    let stat = match fs::read_to_string(path.join("stat")) {
        Ok(stat) => stat,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    // comm can contain spaces and parentheses. The fields after its last
    // closing parenthesis begin with field 3 (state).
    let (_, stat) = stat
        .rsplit_once(')')
        .ok_or_else(|| unsafe_record("invalid process identity"))?;
    let fields = stat.split_whitespace().collect::<Vec<_>>();
    let group = fields
        .get(2)
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| unsafe_record("invalid process group"))?;
    let start = fields
        .get(19)
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| unsafe_record("invalid process birth time"))?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    Ok(Some(Identity {
        pid,
        group,
        birth: format!("{}:{start}", boot.trim()),
    }))
}

#[cfg(target_os = "macos")]
#[repr(C)]
struct AuditToken {
    value: [u32; 8],
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn task_name_for_pid(
        task: libc::mach_port_t,
        pid: libc::pid_t,
        name: *mut libc::mach_port_t,
    ) -> libc::kern_return_t;
    fn mach_port_deallocate(
        task: libc::mach_port_t,
        name: libc::mach_port_t,
    ) -> libc::kern_return_t;
    fn proc_signal_with_audittoken(token: *mut AuditToken, signal: i32) -> i32;
}

#[cfg(target_os = "macos")]
fn audit_token(pid: i32) -> io::Result<AuditToken> {
    const TASK_AUDIT_TOKEN: u32 = 15;
    let mut task_name = 0;
    // SAFETY: the call writes one Mach port name into initialized storage.
    #[allow(deprecated)] // Avoid another dependency for this one Mach call.
    let task = unsafe { libc::mach_task_self() };
    if unsafe { task_name_for_pid(task, pid, &mut task_name) } != 0 {
        return Err(unsafe_record("could not obtain process task name"));
    }
    let mut token = AuditToken { value: [0; 8] };
    let mut count = token.value.len() as u32;
    // SAFETY: task_info writes at most count integers into the audit token.
    let result = unsafe {
        libc::task_info(
            task_name,
            TASK_AUDIT_TOKEN,
            token.value.as_mut_ptr().cast(),
            &mut count,
        )
    };
    // SAFETY: this is our send right from task_name_for_pid.
    unsafe { mach_port_deallocate(task, task_name) };
    if result != 0 || count != token.value.len() as u32 {
        return Err(unsafe_record("could not obtain process audit token"));
    }
    Ok(token)
}

#[cfg(target_os = "macos")]
pub(super) fn capture(pid: i32) -> io::Result<Option<Identity>> {
    // SAFETY: libproc fills a correctly sized, initialized proc_bsdinfo.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = size_of::<libc::proc_bsdinfo>() as i32;
    let bytes = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if bytes == 0 && kill(Pid::from_raw(pid), None) == Err(Errno::ESRCH) {
        return Ok(None);
    }
    if bytes != size || info.pbi_uid != uid() || info.pbi_pid != pid as u32 {
        return Err(unsafe_record("process identity or owner unavailable"));
    }
    Ok(Some(Identity {
        pid,
        group: info.pbi_pgid as i32,
        birth: format!("{}:{}", info.pbi_start_tvsec, info.pbi_start_tvusec),
    }))
}

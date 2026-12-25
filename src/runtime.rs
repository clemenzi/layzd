use crate::{config::Service, process};
use nix::{errno::Errno, libc, sys::signal::Signal};
mod identity;
use identity::{Identity, capture, group_members, signal_process};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, sleep};

fn unsafe_record(message: &str) -> io::Error {
    io::Error::other(message)
}

fn uid() -> u32 {
    // SAFETY: geteuid has no arguments.
    unsafe { libc::geteuid() }
}

fn private_directory(path: &Path) -> io::Result<fs::Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != uid() || metadata.mode() & 0o777 != 0o700 {
        return Err(unsafe_record(
            "runtime directory must be owned by this user with mode 0700",
        ));
    }
    Ok(metadata)
}

fn create_directory(path: &Path) -> io::Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    private_directory(path)?;
    Ok(())
}

fn private_file(path: &Path) -> io::Result<String> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.uid() != uid() || metadata.mode() & 0o777 != 0o600 {
        return Err(unsafe_record("invalid private runtime record"));
    }
    if metadata.len() > 8192 {
        return Err(unsafe_record("oversized runtime record"));
    }
    fs::read_to_string(path)
}

fn read_record<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<T> {
    toml::from_str(&private_file(path)?).map_err(|_| unsafe_record("invalid runtime record"))
}

fn write_record(path: &Path, record: &impl Serialize) -> io::Result<()> {
    let mut temporary = tempfile::Builder::new()
        .prefix(".write-")
        .tempfile_in(path.parent().unwrap())?;
    temporary.write_all(
        toml::to_string(record)
            .map_err(|_| unsafe_record("could not encode runtime record"))?
            .as_bytes(),
    )?;
    temporary.persist(path).map_err(|error| error.error)?;
    Ok(())
}

pub struct Runtime {
    root: PathBuf,
    // flock is released automatically when the daemon exits, including SIGKILL.
    _lock: File,
}

impl Runtime {
    pub fn open(root: PathBuf) -> io::Result<Self> {
        let parent = fs::metadata(root.parent().unwrap())?;
        if parent.uid() != uid() || parent.mode() & 0o022 != 0 {
            return Err(unsafe_record(
                "configuration directory must be owned by this user and not writable by others",
            ));
        }
        create_directory(&root)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .truncate(false)
            .open(root.join(".lock"))?;
        let metadata = lock.metadata()?;
        if !metadata.is_file() || metadata.uid() != uid() || metadata.mode() & 0o777 != 0o600 {
            return Err(unsafe_record("invalid runtime lock"));
        }
        // SAFETY: lock is an open file descriptor owned by this daemon.
        Errno::result(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) })
            .map_err(|_| unsafe_record("runtime directory is locked by another daemon"))?;
        Ok(Self { root, _lock: lock })
    }

    pub fn begin(
        &self,
        service: &Service,
        target: u16,
        ipc: &Path,
    ) -> io::Result<GenerationRecord> {
        let directory = private_directory(ipc.parent().unwrap())?;
        let manifest = Manifest {
            version: 1,
            service: service.name.clone(),
            target,
            foreground: service.foreground,
            custom_stop: service.stop.is_some(),
            ipc: ipc.to_owned(),
            ipc_device: directory.dev(),
            ipc_inode: directory.ino(),
            clean: false,
        };
        let path = self.root.join(&service.name);
        // Existing records are never overwritten, even if a previous write failed.
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        if let Err(error) = write_record(&path.join("generation"), &manifest) {
            let _ = fs::remove_dir(&path);
            return Err(error);
        }
        Ok(GenerationRecord { path, manifest })
    }

    pub async fn recover(
        &self,
        services: &[Service],
        reserved: &mut HashSet<u16>,
    ) -> io::Result<HashMap<String, io::Error>> {
        let mut blocked = HashMap::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if entry.file_name() == ".lock" {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let path = entry.path();
            let manifest = private_directory(&path)
                .and_then(|_| read_record::<Manifest>(&path.join("generation")));
            let result = match manifest {
                Ok(manifest)
                    if manifest.service == name
                        && manifest.version == 1
                        && manifest.target != 0 =>
                {
                    let target = manifest.target;
                    let result = recover_generation(&path, &manifest).await;
                    if result.is_err() {
                        reserved.insert(target);
                        for service in services {
                            if service.name != name && service.target == Some(target) {
                                blocked.insert(
                                    service.name.clone(),
                                    unsafe_record(
                                        "target is reserved by an unresolved stale generation",
                                    ),
                                );
                            }
                        }
                    }
                    result
                }
                Ok(_) => Err(unsafe_record(
                    "runtime record does not match service or version",
                )),
                Err(error)
                    if error.kind() == io::ErrorKind::NotFound
                        && private_directory(&path).is_ok() =>
                {
                    remove_generation(&path)
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(()) => eprintln!("{name}: recovered previous generation"),
                Err(error) => {
                    eprintln!(
                        "{name}: recovery blocked: {error}; inspect {} before restarting",
                        path.display()
                    );
                    blocked.insert(name, error);
                }
            }
        }
        Ok(blocked)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u8,
    service: String,
    target: u16,
    foreground: bool,
    custom_stop: bool,
    // The randomly named IPC directory is also the generation identity.
    ipc: PathBuf,
    ipc_device: u64,
    ipc_inode: u64,
    clean: bool,
}

pub struct GenerationRecord {
    path: PathBuf,
    manifest: Manifest,
}

impl GenerationRecord {
    pub fn backend(&self) -> PathBuf {
        self.path.join("backend")
    }

    pub fn helper(&self) -> PathBuf {
        self.path.join("helper")
    }

    pub fn stop_helper(&self) -> PathBuf {
        self.path.join("stop")
    }

    pub fn mark_clean(&mut self) -> io::Result<()> {
        self.manifest.clean = true;
        write_record(&self.path.join("generation"), &self.manifest)
    }

    pub fn remove(self) -> io::Result<()> {
        remove_generation(&self.path)
    }
}

fn remove_generation(path: &Path) -> io::Result<()> {
    // The manifest is kept until no process records remain.
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == "generation" {
            continue;
        }
        if name.to_string_lossy().starts_with(".write-") {
            private_file(&entry.path())?;
            fs::remove_file(entry.path())?;
        } else {
            return Err(unsafe_record("unresolved runtime process record"));
        }
    }
    match fs::remove_file(path.join("generation")) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    fs::remove_dir(path)
}

pub fn prepare_group(path: &Path) -> io::Result<()> {
    // An empty record deliberately means a spawn may have been interrupted.
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    Ok(())
}

pub fn record_group(path: &Path, pid: u32) -> io::Result<()> {
    let identity =
        capture(pid as i32)?.ok_or_else(|| unsafe_record("process identity unavailable"))?;
    if identity.group != pid as i32 {
        return Err(unsafe_record("process left its assigned group"));
    }
    write_record(path, &identity)
}

async fn recover_generation(path: &Path, manifest: &Manifest) -> io::Result<()> {
    if !manifest.clean && (!manifest.foreground || manifest.custom_stop) {
        return Err(unsafe_record(
            "external cleanup ownership cannot be established",
        ));
    }
    let ipc = check_ipc(manifest).await?;
    for slot in ["helper", "stop", "backend"] {
        let record = path.join(slot);
        match read_record::<Identity>(&record) {
            Ok(identity) => {
                if manifest.clean {
                    return Err(unsafe_record("clean generation retains a process record"));
                }
                recover_group(&identity).await?;
                fs::remove_file(record)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    process::confirm_stopped(manifest.target).await?;
    if ipc {
        // Recheck identity and inactivity after process cleanup before unlinking.
        if check_ipc(manifest).await? {
            match fs::remove_file(&manifest.ipc) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            fs::remove_dir(manifest.ipc.parent().unwrap())?;
        }
    }
    remove_generation(path)
}

async fn check_ipc(manifest: &Manifest) -> io::Result<bool> {
    let path = &manifest.ipc;
    let directory = path
        .parent()
        .ok_or_else(|| unsafe_record("invalid IPC path"))?;
    if path.file_name().is_none_or(|name| name != "ipc")
        || directory.parent() != Some(Path::new("/tmp"))
        || !directory
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("lzd-"))
    {
        return Err(unsafe_record("invalid IPC path"));
    }
    match private_directory(directory) {
        Ok(metadata)
            if (metadata.dev(), metadata.ino()) == (manifest.ipc_device, manifest.ipc_inode) => {}
        Ok(_) => return Err(unsafe_record("IPC directory identity changed")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_socket() && metadata.uid() == uid() => {}
        Ok(_) => return Err(unsafe_record("IPC path is not an owned socket")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    }
    match tokio::time::timeout(
        Duration::from_secs(1),
        tokio::net::UnixStream::connect(path),
    )
    .await
    {
        Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => Ok(true),
        _ => Err(unsafe_record("IPC socket inactivity cannot be confirmed")),
    }
}

async fn recover_group(expected: &Identity) -> io::Result<()> {
    if expected.pid <= 1 || expected.pid != expected.group {
        return Err(unsafe_record("invalid process group identity"));
    }
    match capture(expected.pid)? {
        Some(current) if &current == expected => {}
        Some(_) => {
            return Err(unsafe_record(
                "process identity mismatch; refusing to signal",
            ));
        }
        None if group_members(expected.group)?.is_empty() => return Ok(()),
        None => {
            return Err(unsafe_record(
                "process group leader is gone; ownership cannot be confirmed",
            ));
        }
    }

    // Snapshot the members while the original leader still identifies their
    // group. This allows cleanup to continue even if TERM makes it exit first.
    let mut known = Vec::new();
    for pid in group_members(expected.group)? {
        if let Some(member) = capture(pid)? {
            if member.group != expected.group {
                return Err(unsafe_record("process group membership changed"));
            }
            known.push(member);
        }
    }
    if known.is_empty() {
        return Ok(());
    }
    if capture(expected.pid)?.as_ref() != Some(expected) {
        return Err(unsafe_record(
            "process group leader changed during recovery",
        ));
    }
    for member in &known {
        signal_process(member, Signal::SIGTERM)?;
    }

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let members = group_members(expected.group)?;
        if members.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            // Unknown new members cannot be proven to belong to the old group
            // if the leader is gone. Keep the record for manual intervention.
            for pid in members {
                let member = known
                    .iter()
                    .find(|member| member.pid == pid)
                    .ok_or_else(|| unsafe_record("unverified process group member"))?;
                signal_process(member, Signal::SIGKILL)?;
            }
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while !group_members(expected.group)?.is_empty() {
        if Instant::now() >= deadline {
            return Err(unsafe_record("process group did not confirm shutdown"));
        }
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env, fs,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

pub const LOOPBACK: Ipv4Addr = Ipv4Addr::LOCALHOST;
const MAX_SECONDS: u64 = 365 * 24 * 60 * 60;

#[derive(Debug, PartialEq, Eq)]
pub struct Service {
    pub name: String,
    pub depends_on: Vec<String>,
    pub listen: SocketAddr,
    pub target: Option<u16>,
    pub command: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub stop: Option<Vec<String>>,
    pub foreground: bool,
    pub healthcheck: Option<Vec<String>>,
    pub healthcheck_interval: Duration,
    pub healthcheck_timeout: Duration,
    pub healthcheck_retries: usize,
    pub idle: Duration,
    pub startup_timeout: Duration,
    pub stop_timeout: Duration,
    pub failure_cooldown: Duration,
    pub failure_cooldown_max: Duration,
    pub failure_cooldown_reset: Duration,
    pub max_connections: usize,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    port: Option<u16>,
    depends_on: Option<Vec<String>>,
    command: Option<Vec<String>>,
    bind: Option<IpAddr>,
    target: Option<u16>,
    cwd: Option<PathBuf>,
    env: Option<BTreeMap<String, String>>,
    stop: Option<Vec<String>>,
    foreground: Option<bool>,
    healthcheck: Option<Vec<String>>,
    healthcheck_interval: Option<u64>,
    healthcheck_timeout: Option<u64>,
    healthcheck_retries: Option<usize>,
    idle: Option<u64>,
    startup_timeout: Option<u64>,
    stop_timeout: Option<u64>,
    failure_cooldown: Option<u64>,
    failure_cooldown_max: Option<u64>,
    failure_cooldown_reset: Option<u64>,
    max_connections: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    status_socket: Option<PathBuf>,
    #[serde(default)]
    defaults: Settings,
    services: BTreeMap<String, Settings>,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message.into())
}

pub struct Config {
    pub services: Vec<Service>,
    pub status_socket: Option<PathBuf>,
}

pub fn path() -> io::Result<PathBuf> {
    let dir = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .ok_or_else(|| invalid("HOME is unset and XDG_CONFIG_HOME is not absolute"))?;
    Ok(dir.join("lazy/services.toml"))
}

pub fn load(path: &std::path::Path) -> io::Result<Config> {
    let data = fs::read_to_string(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))?;
    parse(&data).map_err(|error| invalid(format!("{}: {error}", path.display())))
}

fn parse(data: &str) -> io::Result<Config> {
    let File {
        status_socket,
        defaults,
        services,
    } = toml::from_str(data).map_err(|error| {
        let line = error.span().map_or(1, |span| {
            data.as_bytes()[..span.start].split(|&b| b == b'\n').count()
        });
        // Deserializer diagnostics can interpolate raw values, including env
        // entries. Report the failure category and location without them.
        let message = error.message();
        let kind = [
            "unknown field",
            "missing field",
            "duplicate key",
            "invalid type",
            "invalid value",
        ]
        .into_iter()
        .find(|kind| message.starts_with(kind))
        .unwrap_or("syntax or field value");
        invalid(format!("invalid TOML configuration on line {line}: {kind}"))
    })?;
    if status_socket.as_ref().is_some_and(|path| {
        !path.is_absolute()
            || path.file_name().is_none_or(|name| name == ".status.lock")
            || path.as_os_str().as_encoded_bytes().contains(&0)
    }) {
        return Err(invalid("status_socket must be an absolute socket path"));
    }
    if defaults.port.is_some() || defaults.command.is_some() || defaults.depends_on.is_some() {
        return Err(invalid(
            "port, command and depends_on belong in a service table",
        ));
    }
    defaults
        .validate()
        .map_err(|error| invalid(format!("defaults: {error}")))?;
    let mut listeners = HashSet::new();
    let mut targets = HashSet::new();
    let mut result = Vec::new();
    for (name, settings) in services {
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(invalid(
                "service names must use ASCII letters, digits, _ or -",
            ));
        }
        let service = settings
            .resolve(&defaults, &name)
            .map_err(|error| invalid(format!("{name}: {error}")))?;
        if !listeners.insert(service.listen) {
            return Err(invalid(format!(
                "{name}: duplicate listener {}",
                service.listen
            )));
        }
        if let Some(target) = service.target
            && !targets.insert(target)
        {
            return Err(invalid(format!("{name}: duplicate target {target}")));
        }
        result.push(service);
    }
    if let Some(port) = listeners
        .into_iter()
        .filter_map(loopback_listener_port)
        .find(|port| targets.contains(port))
    {
        return Err(invalid(format!(
            "backend target {port} conflicts with a public listener"
        )));
    }
    validate_dependencies(&result)?;
    Ok(Config {
        services: result,
        status_socket,
    })
}

fn validate_dependencies(services: &[Service]) -> io::Result<()> {
    let mut remaining: HashMap<_, _> = services
        .iter()
        .map(|service| (service.name.as_str(), service.depends_on.len()))
        .collect();
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();
    for service in services {
        let mut seen = HashSet::new();
        for dependency in &service.depends_on {
            if dependency == &service.name || !remaining.contains_key(dependency.as_str()) {
                return Err(invalid(format!(
                    "{}: invalid dependency {dependency}",
                    service.name
                )));
            }
            if !seen.insert(dependency) {
                return Err(invalid(format!(
                    "{}: duplicate dependency {dependency}",
                    service.name
                )));
            }
            dependents
                .entry(dependency)
                .or_default()
                .push(&service.name);
        }
    }
    let mut ready: Vec<_> = remaining
        .iter()
        .filter_map(|(&name, &count)| (count == 0).then_some(name))
        .collect();
    let mut visited = 0;
    while let Some(name) = ready.pop() {
        visited += 1;
        for dependent in dependents.remove(name).into_iter().flatten() {
            let count = remaining.get_mut(dependent).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.push(dependent);
            }
        }
    }
    if visited != services.len() {
        return Err(invalid("service dependency cycle"));
    }
    Ok(())
}

impl Settings {
    fn validate(&self) -> io::Result<()> {
        if self.port == Some(0) || self.target == Some(0) {
            return Err(invalid("port and target must be between 1 and 65535"));
        }
        if self.max_connections == Some(0) {
            return Err(invalid("max_connections must be positive"));
        }
        if self.healthcheck_retries == Some(0) {
            return Err(invalid("healthcheck_retries must be positive"));
        }
        for (key, value, min) in [
            ("idle", self.idle, 0),
            ("startup_timeout", self.startup_timeout, 1),
            ("stop_timeout", self.stop_timeout, 1),
            ("failure_cooldown", self.failure_cooldown, 0),
            ("failure_cooldown_max", self.failure_cooldown_max, 1),
            ("failure_cooldown_reset", self.failure_cooldown_reset, 1),
            ("healthcheck_interval", self.healthcheck_interval, 1),
            ("healthcheck_timeout", self.healthcheck_timeout, 1),
        ] {
            if value.is_some_and(|seconds| !(min..=MAX_SECONDS).contains(&seconds)) {
                return Err(invalid(format!(
                    "{key} must be between {min} and {MAX_SECONDS} seconds"
                )));
            }
        }
        for (key, command) in [
            ("command", &self.command),
            ("stop", &self.stop),
            ("healthcheck", &self.healthcheck),
        ] {
            if let Some(args) = command
                && (args.first().is_none_or(String::is_empty)
                    || args.iter().any(|arg| arg.contains('\0')))
            {
                return Err(invalid(format!(
                    "{key} needs a nonempty executable and NUL-free arguments"
                )));
            }
        }
        if self
            .cwd
            .as_ref()
            .is_some_and(|path| path.as_os_str().as_encoded_bytes().contains(&0))
        {
            return Err(invalid("cwd must be NUL-free"));
        }
        for (key, value) in self.env.iter().flatten() {
            if matches!(key.as_str(), "PORT" | "HOST" | "LAZY_SOCKET") {
                return Err(invalid(format!("{key} is reserved")));
            }
            if key.is_empty() || key.contains(['=', '\0']) || value.contains('\0') {
                return Err(invalid("invalid environment entry"));
            }
        }
        Ok(())
    }

    fn resolve(self, defaults: &Self, name: &str) -> io::Result<Service> {
        self.validate()?;
        let foreground = self.foreground.or(defaults.foreground).unwrap_or(true);
        let stop = self.stop.or_else(|| defaults.stop.clone());
        if !foreground && stop.is_none() {
            return Err(invalid("foreground = false requires a stop command"));
        }
        let failure_cooldown = self
            .failure_cooldown
            .or(defaults.failure_cooldown)
            .unwrap_or(0);
        let failure_cooldown_max = self
            .failure_cooldown_max
            .or(defaults.failure_cooldown_max)
            .unwrap_or(60);
        if failure_cooldown > failure_cooldown_max {
            return Err(invalid(
                "failure_cooldown must not exceed failure_cooldown_max",
            ));
        }
        Ok(Service {
            name: name.into(),
            depends_on: self.depends_on.unwrap_or_default(),
            listen: SocketAddr::new(
                self.bind.or(defaults.bind).unwrap_or(LOOPBACK.into()),
                self.port.ok_or_else(|| invalid("missing port"))?,
            ),
            target: self.target.or(defaults.target),
            command: self.command.ok_or_else(|| invalid("missing command"))?,
            cwd: self.cwd.or_else(|| defaults.cwd.clone()),
            env: self
                .env
                .or_else(|| defaults.env.clone())
                .unwrap_or_default(),
            stop,
            foreground,
            healthcheck: self.healthcheck.or_else(|| defaults.healthcheck.clone()),
            healthcheck_interval: Duration::from_secs(
                self.healthcheck_interval
                    .or(defaults.healthcheck_interval)
                    .unwrap_or(10),
            ),
            healthcheck_timeout: Duration::from_secs(
                self.healthcheck_timeout
                    .or(defaults.healthcheck_timeout)
                    .unwrap_or(2),
            ),
            healthcheck_retries: self
                .healthcheck_retries
                .or(defaults.healthcheck_retries)
                .unwrap_or(3),
            idle: Duration::from_secs(self.idle.or(defaults.idle).unwrap_or(300)),
            startup_timeout: Duration::from_secs(
                self.startup_timeout
                    .or(defaults.startup_timeout)
                    .unwrap_or(30),
            ),
            stop_timeout: Duration::from_secs(
                self.stop_timeout.or(defaults.stop_timeout).unwrap_or(5),
            ),
            failure_cooldown: Duration::from_secs(failure_cooldown),
            failure_cooldown_max: Duration::from_secs(failure_cooldown_max),
            failure_cooldown_reset: Duration::from_secs(
                self.failure_cooldown_reset
                    .or(defaults.failure_cooldown_reset)
                    .unwrap_or(30),
            ),
            max_connections: self
                .max_connections
                .or(defaults.max_connections)
                .unwrap_or(128),
        })
    }
}

pub fn loopback_listener_port(addr: SocketAddr) -> Option<u16> {
    let overlaps = match addr.ip() {
        IpAddr::V4(ip) => ip.is_unspecified() || ip == LOOPBACK,
        IpAddr::V6(ip) => {
            ip.is_unspecified()
                || ip
                    .to_ipv4_mapped()
                    .is_some_and(|ip| ip.is_unspecified() || ip == LOOPBACK)
        }
    };
    overlaps.then_some(addr.port())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_settings_default_and_override() {
        let services = parse(
            r#"
            [services.normal]
            port = 8080
            command = ["start"]
        "#,
        )
        .unwrap()
        .services;
        let normal = &services[0];
        assert!(normal.foreground);
        assert!(normal.healthcheck.is_none());
        assert_eq!(normal.healthcheck_interval, Duration::from_secs(10));
        assert_eq!(normal.healthcheck_timeout, Duration::from_secs(2));
        assert_eq!(normal.healthcheck_retries, 3);

        let services = parse(
            r#"
            [defaults]
            foreground = false
            stop = ["stop"]
            healthcheck = ["health"]
            healthcheck_interval = 5
            healthcheck_timeout = 4
            healthcheck_retries = 2

            [services.detached]
            port = 8080
            command = ["start"]

            [services.foreground]
            port = 8081
            command = ["start"]
            foreground = true
            healthcheck = ["other"]
            healthcheck_interval = 6
            healthcheck_timeout = 3
            healthcheck_retries = 1
        "#,
        )
        .unwrap()
        .services;
        let detached = &services[0];
        assert!(!detached.foreground);
        assert_eq!(detached.stop.as_deref().unwrap(), ["stop"]);
        assert_eq!(detached.healthcheck.as_deref().unwrap(), ["health"]);
        assert_eq!(detached.healthcheck_interval, Duration::from_secs(5));
        assert_eq!(detached.healthcheck_timeout, Duration::from_secs(4));
        assert_eq!(detached.healthcheck_retries, 2);
        let foreground = &services[1];
        assert!(foreground.foreground);
        assert_eq!(foreground.healthcheck.as_deref().unwrap(), ["other"]);
        assert_eq!(foreground.healthcheck_interval, Duration::from_secs(6));
        assert_eq!(foreground.healthcheck_timeout, Duration::from_secs(3));
        assert_eq!(foreground.healthcheck_retries, 1);
    }

    #[test]
    fn failure_cooldown_defaults_and_overrides() {
        let services = parse("[services.test]\nport = 80\ncommand = [\"start\"]")
            .unwrap()
            .services;
        assert_eq!(services[0].failure_cooldown, Duration::ZERO);
        assert_eq!(services[0].failure_cooldown_max, Duration::from_secs(60));
        assert_eq!(services[0].failure_cooldown_reset, Duration::from_secs(30));

        let services = parse(
            r#"
            [defaults]
            failure_cooldown = 5
            failure_cooldown_max = 20
            failure_cooldown_reset = 15

            [services.disabled]
            port = 8080
            command = ["start"]
            failure_cooldown = 0

            [services.enabled]
            port = 8081
            command = ["start"]
            failure_cooldown_max = 10
        "#,
        )
        .unwrap()
        .services;
        assert_eq!(services[0].failure_cooldown, Duration::ZERO);
        assert_eq!(services[1].failure_cooldown, Duration::from_secs(5));
        assert_eq!(services[1].failure_cooldown_max, Duration::from_secs(10));
        assert_eq!(services[1].failure_cooldown_reset, Duration::from_secs(15));
    }

    #[test]
    fn rejects_invalid_health_settings_and_missing_detached_stop() {
        for setting in [
            "foreground = false",
            "healthcheck = []",
            r#"healthcheck = [""]"#,
            "healthcheck_interval = 0",
            "healthcheck_timeout = 0",
            "healthcheck_retries = 0",
        ] {
            assert!(
                parse(&format!(
                    "[services.test]\nport = 80\ncommand = [\"start\"]\n{setting}"
                ))
                .is_err(),
                "{setting}"
            );
        }
        assert!(
            parse(
                "[defaults]\nforeground = false\n[services.test]\nport = 80\ncommand = [\"start\"]"
            )
            .is_err()
        );
    }
}

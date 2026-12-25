# Running lazyd with systemd (Linux)

systemd can supervise lazyd as a persistent service. lazyd keeps its public TCP listeners available and manages the individual backends on demand.

Choose one deployment:

- A **user service** for backends running under your own Linux account. Enable lingering if the service must run without a login session.
- A **system service** for a machine-wide deployment that starts at boot under a designated account.

Both use the same [TOML configuration](configuration.md). Avoid running both units with overlapping TCP listener addresses.

## User service

### 1. Install the binary and configuration

From the repository root, build and install into a stable location:

```sh
cargo build --locked --release
install -d "$HOME/.local/bin" "$HOME/.config/lazy" "$HOME/.config/systemd/user"
install -m 755 target/release/lazyd "$HOME/.local/bin/lazyd"

if [ ! -f "$HOME/.config/lazy/services.toml" ]; then
    install -m 600 config.example.toml "$HOME/.config/lazy/services.toml"
fi
```

Edit `$HOME/.config/lazy/services.toml` to match your services. The following unit sets `XDG_CONFIG_HOME` explicitly to `$HOME/.config`. If you already keep your configuration in another directory, adjust the unit accordingly.

### 2. Create the unit

Save the following as `~/.config/systemd/user/lazyd.service`.

```ini
[Unit]
Description=lazyd on-demand TCP services

[Service]
Type=exec
ExecStart=%h/.local/bin/lazyd
WorkingDirectory=%h
Environment="XDG_CONFIG_HOME=%h/.config"
Environment="PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin"
Restart=on-failure
RestartSec=5s
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=60s
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=default.target
```

`%h` resolves to the home directory of the user manager. Set `PATH` to include the executables required by your start, stop and health-check commands (for example, an application runtime installed outside ordinary system directories).

### 3. Enable and start

```sh
systemd-analyze --user verify "$HOME/.config/systemd/user/lazyd.service"
systemctl --user daemon-reload
systemctl --user enable --now lazyd.service
systemctl --user status lazyd.service
journalctl --user -u lazyd.service -n 50 --no-pager
```

For unattended operation across logout and reboot, enable lingering for your account. Depending on the system policy, this may require administrator privileges.

```sh
loginctl enable-linger "$(id -un)"
loginctl show-user "$(id -un)" -p Linger
```

The user manager will then be available from boot and persist after logout. Ensure your home directory and backend files are accessible before login.

### 4. Manage the service

| Command | Action |
| --- | --- |
| `systemctl --user start lazyd.service` | Start |
| `systemctl --user stop lazyd.service` | Stop gracefully |
| `systemctl --user restart lazyd.service` | Stop and start |
| `systemctl --user status lazyd.service` | Inspect status |
| `journalctl --user -u lazyd.service -f` | Follow daemon and backend logs |
| `systemctl --user disable --now lazyd.service` | Stop and disable automatic startup |

After editing the unit itself, run `systemctl --user daemon-reload` before restarting. For TOML-only changes, send `SIGHUP` to the main daemon PID shown by `systemctl --user status lazyd.service` and check its journal.

## System service (start at boot)

Use an existing unprivileged Linux account that can access all required backend files and commands. The following example uses `alice` with home directory `/home/alice`. Substitute your actual account and paths throughout.

### 1. Install the binary and the configuration

From the repository root:

```sh
cargo build --locked --release
sudo install -d /usr/local/bin
sudo install -m 755 target/release/lazyd /usr/local/bin/lazyd

sudo install -d -o alice -m 700 /home/alice/.config/lazy
if ! sudo test -f /home/alice/.config/lazy/services.toml; then
    sudo install -o alice -m 600 config.example.toml /home/alice/.config/lazy/services.toml
fi
```

Edit the TOML as the designated user and verify that the executables, working directories and dependencies are accessible by that account.

### 2. Create the system unit

Save as `/etc/systemd/system/lazyd.service` using an administrator account.

```ini
[Unit]
Description=lazyd on-demand TCP services

[Service]
Type=exec
User=alice
ExecStart=/usr/local/bin/lazyd
WorkingDirectory=/home/alice
Environment="HOME=/home/alice"
Environment="XDG_CONFIG_HOME=/home/alice/.config"
Environment="PATH=/home/alice/.local/bin:/usr/local/bin:/usr/bin:/bin"
Restart=on-failure
RestartSec=5s
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=60s
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

The operating system manages the unit with administrator privileges while the process runs as `alice`. If a public port requires additional privileges or a backend depends on a separate system service, configure the necessary permissions or dependencies for your deployment. For instance, a backend using Docker needs access to a running Docker engine.

### 3. Enable and manage

```sh
sudo systemd-analyze verify /etc/systemd/system/lazyd.service
sudo systemctl daemon-reload
sudo systemctl enable --now lazyd.service
sudo systemctl status lazyd.service
sudo journalctl -u lazyd.service -n 50 --no-pager
```

| Command | Action |
| --- | --- |
| `sudo systemctl start lazyd.service` | Start |
| `sudo systemctl stop lazyd.service` | Stop gracefully |
| `sudo systemctl restart lazyd.service` | Stop and start |
| `sudo systemctl status lazyd.service` | Inspect status |
| `sudo journalctl -u lazyd.service -f` | Follow logs |
| `sudo systemctl disable --now lazyd.service` | Stop and disable automatic startup |

Reload the system manager with `sudo systemctl daemon-reload` after modifying the unit file. For TOML-only changes, send `SIGHUP` to the main daemon PID shown by `sudo systemctl status lazyd.service` and check its journal.

## Shutdown behavior

`KillMode=mixed` directs the initial termination signal to lazyd's main process. It can then stop its own backend process groups and run custom stop commands. systemd can forcibly clean up remaining processes in the unit's control group if required. The unit uses a 60-second stop allowance as an example. Increase it to exceed the longest configured backend `stop_timeout` plus extra time for launcher and health-check cancellation, process reaping and private listener confirmation.

`Restart=on-failure` allows recovery from an unexpected daemon failure. Detached services outside the unit's control group may require separate cleanup after a crash. See [service lifecycle](lifecycle.md) for shutdown guarantees and [operations](operations.md) for recovery.

## Verify the deployment

- Confirm the journal contains `lazyd: ready (... TCP listeners)`. The unit's running status indicates process execution, and the readiness log confirms that all public listeners are bound.
- Connect to a configured public port and check the generation startup log.
- Close the client and wait for its idle interval. Confirm that the backend stops while the unit remains running.
- Restart the unit and verify that the public listener becomes available again.

If the unit fails repeatedly, inspect the journal for a missing configuration, an inaccessible working directory, a missing backend executable or an occupied port. Correct the problem before restarting. If systemd has hit its start limit, use `systemctl --user reset-failed lazyd.service` for the user unit or `sudo systemctl reset-failed lazyd.service` for the system unit.

## References

- [systemd.service](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html)
- [systemd.exec](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html)
- [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html)
- [loginctl](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html)

# Running lazyd with launchd (macOS)

launchd can start lazyd automatically and keep its public TCP listeners available. lazyd itself controls when the configured backends start and stop.

Choose the job type that matches your deployment:

- **LaunchAgent** runs in your logged-in user session. It is suitable for backends that rely on the user's applications or login environment.
- **LaunchDaemon** runs in the system domain from boot, even without a graphical login. Use a designated unprivileged account to run lazyd.

The examples use the job label `local.lazyd` and the account `alice` with home directory `/Users/alice`. Replace all example usernames, home directories and other paths with your own. Choose a single job type when using the same public ports.

## LaunchAgent (at login)

### 1. Install the binary and configuration

From the repository root:

```sh
cargo build --locked --release
install -d "$HOME/.local/bin" "$HOME/.config/lazy" "$HOME/Library/LaunchAgents"
install -d "$HOME/Library/Logs/lazyd"
install -m 755 target/release/lazyd "$HOME/.local/bin/lazyd"

if [ ! -f "$HOME/.config/lazy/services.toml" ]; then
    install -m 600 config.example.toml "$HOME/.config/lazy/services.toml"
fi
```

Edit the TOML with the real services and working directories. The plist below explicitly selects the conventional `~/.config/lazy/services.toml` location.

### 2. Create the property list

Save as `~/Library/LaunchAgents/local.lazyd.plist`.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>local.lazyd</string>
    <key>ProgramArguments</key>
    <array>
        <string>/Users/alice/.local/bin/lazyd</string>
    </array>
    <key>WorkingDirectory</key>
    <string>/Users/alice</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>HOME</key>
        <string>/Users/alice</string>
        <key>XDG_CONFIG_HOME</key>
        <string>/Users/alice/.config</string>
        <key>PATH</key>
        <string>/Users/alice/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>ExitTimeOut</key>
    <integer>60</integer>
    <key>StandardOutPath</key>
    <string>/Users/alice/Library/Logs/lazyd/stdout.log</string>
    <key>StandardErrorPath</key>
    <string>/Users/alice/Library/Logs/lazyd/stderr.log</string>
</dict>
</plist>
```

launchd uses the literal paths in the plist. Replace `/Users/alice` with the actual absolute home directory instead of using `~` or shell variables. Include the paths to any backend tools installed through Homebrew or other runtime managers. The service runs without an interactive shell.

### 3. Load and inspect the job

Run these commands within the user's graphical login session:

```sh
plutil -lint "$HOME/Library/LaunchAgents/local.lazyd.plist"
chmod 644 "$HOME/Library/LaunchAgents/local.lazyd.plist"
launchctl enable "gui/$(id -u)/local.lazyd"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/local.lazyd.plist"
launchctl print "gui/$(id -u)/local.lazyd"
tail -n 50 "$HOME/Library/Logs/lazyd/stderr.log"
```

The job will also load on subsequent graphical logins while its plist is installed and the job is enabled.

### 4. Manage the agent

| Command | Action |
| --- | --- |
| `launchctl print "gui/$(id -u)/local.lazyd"` | Inspect status |
| `tail -f "$HOME/Library/Logs/lazyd/stderr.log"` | Follow daemon and backend stderr |
| `tail -f "$HOME/Library/Logs/lazyd/stdout.log"` | Follow backend stdout |
| `launchctl bootout "gui/$(id -u)/local.lazyd"` | Stop and unload |
| `launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/local.lazyd.plist"` | Load and start again |

For TOML-only changes, send `SIGHUP` to the daemon PID shown by `launchctl print` and check stderr. To restart after editing the plist, use `bootout`, validate the plist with `plutil -lint`, and then `bootstrap` again. The stop phase gives lazyd the opportunity to clean up its active backend generations.

To stop automatic startup on later logins while keeping the plist, unload and disable the job:

```sh
launchctl bootout "gui/$(id -u)/local.lazyd"
launchctl disable "gui/$(id -u)/local.lazyd"
```

Re-enable the job before bootstrapping it again.

## LaunchDaemon (at boot)

The system job uses a binary installed in a system directory and runs as the selected user, even though its plist is owned by root.

### 1. Install the binary

```sh
cargo build --locked --release
sudo install -d /usr/local/bin
sudo install -o root -g wheel -m 755 target/release/lazyd /usr/local/bin/lazyd
```

As the designated user, prepare `/Users/alice/.config/lazy/services.toml` using the [example configuration](../config.example.toml), and create `/Users/alice/Library/Logs/lazyd` for the log files. Make sure the configured paths are available before login and that the user has permission to start its backends.

### 2. Create the system property list

Save as `/Library/LaunchDaemons/local.lazyd.plist`.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>local.lazyd</string>
    <key>UserName</key>
    <string>alice</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/local/bin/lazyd</string>
    </array>
    <key>WorkingDirectory</key>
    <string>/Users/alice</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>HOME</key>
        <string>/Users/alice</string>
        <key>XDG_CONFIG_HOME</key>
        <string>/Users/alice/.config</string>
        <key>PATH</key>
        <string>/Users/alice/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>ExitTimeOut</key>
    <integer>60</integer>
    <key>StandardOutPath</key>
    <string>/Users/alice/Library/Logs/lazyd/stdout.log</string>
    <key>StandardErrorPath</key>
    <string>/Users/alice/Library/Logs/lazyd/stderr.log</string>
</dict>
</plist>
```

This job runs outside a graphical login session. Backends requiring user-session facilities (such as applications launched in the desktop session) may need the LaunchAgent deployment. A Docker backend also needs a running and accessible engine.

### 3. Load and manage

Set the required ownership and permissions before loading:

```sh
sudo chown root:wheel /Library/LaunchDaemons/local.lazyd.plist
sudo chmod 644 /Library/LaunchDaemons/local.lazyd.plist
sudo plutil -lint /Library/LaunchDaemons/local.lazyd.plist
sudo launchctl enable system/local.lazyd
sudo launchctl bootstrap system /Library/LaunchDaemons/local.lazyd.plist
sudo launchctl print system/local.lazyd
tail -n 50 /Users/alice/Library/Logs/lazyd/stderr.log
```

Use sudo to manage the system job:

| Command | Action |
| --- | --- |
| `sudo launchctl print system/local.lazyd` | Inspect status |
| `sudo launchctl bootout system/local.lazyd` | Stop and unload |
| `sudo launchctl bootstrap system /Library/LaunchDaemons/local.lazyd.plist` | Load and start again |
| `tail -f /Users/alice/Library/Logs/lazyd/stderr.log` | Follow daemon and backend stderr |
| `tail -f /Users/alice/Library/Logs/lazyd/stdout.log` | Follow backend stdout |

For TOML-only changes, send `SIGHUP` to the daemon PID shown by `sudo launchctl print` and check stderr. After changing the plist, unload, validate the plist and bootstrap again. To stop automatic startup at boot, unload the job and run `sudo launchctl disable system/local.lazyd`. Enable it again before the next bootstrap.

## Shutdown and recovery

`RunAtLoad` and `KeepAlive` keep lazyd available throughout the lifetime of the loaded job. `ThrottleInterval` limits rapid relaunches. To stop the daemon without launchd restarting it, unload the job.

`ExitTimeOut` provides time between the initial termination signal and forced termination. The example uses 60 seconds. Increase this value if any configured backend has a longer `stop_timeout` or needs more time to clean up helper processes and confirm the private listener has disappeared.

Avoid forced restarts of an active job when a graceful unload is possible. Keep the log directories writable by the selected user and arrange log rotation if the service writes substantial output. See [operations](operations.md) for handling stale backends after daemon crashes.

## Verify the deployment

- Inspect the job with `launchctl print`.
- Check stderr for `lazyd: ready (... TCP listeners)`.
- Connect to a configured public port and check that a generation starts.
- Disconnect and wait for the idle timeout. Verify that the backend stops and the launchd job remains active.
- Unload and reload the job, then confirm the public listeners return.

If the job exits unexpectedly, inspect the last exit status from `launchctl print` and the stderr log. Verify the absolute executable path, plist ownership, configuration location, PATH and backend permissions. On macOS versions that display background-item controls, check whether the job is allowed to run in System Settings.

## References

- [Apple: Creating Launch Daemons and Agents](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/CreatingLaunchdJobs.html)
- `man launchd.plist` for property-list keys
- `man launchctl` for job domains and management commands

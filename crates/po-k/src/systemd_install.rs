//! Render + install a systemd unit for `po-k serve` or for the client.
//!
//! Default target: a user unit in `~/.config/systemd/user/`. Use `--system` to
//! write to `/etc/systemd/system/` instead (root required; we don't try to
//! escalate ourselves).

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Server,
    Client,
}

impl Role {
    fn unit(self) -> &'static str {
        match self {
            Role::Server => "po-k-server.service",
            Role::Client => "po-k-client.service",
        }
    }
    fn args(self) -> &'static [&'static str] {
        match self {
            Role::Server => &["serve"],
            Role::Client => &["connect"],
        }
    }
    fn description(self) -> &'static str {
        match self {
            Role::Server => "po-k server: dashboard and API for Claude Code and Grok Build sessions",
            Role::Client => "po-k client: runs Claude Code and Grok Build sessions on this box",
        }
    }
}

/// `path` is the `PATH` of whoever installs. The client needs it: a service
/// starts with a bare one, where neither `claude`, `grok`, nor the tools they run are.
pub fn unit_text(exe_path: &Path, role: Role, path: Option<&str>) -> String {
    let exe = exe_path.display();
    let env = match (role, path) {
        (Role::Client, Some(p)) if !p.is_empty() => {
            let p = p.replace('\\', "\\\\").replace('"', "\\\"").replace('%', "%%");
            format!("Environment=\"PATH={p}\"\n")
        }
        _ => String::new(),
    };
    let args = role.args().join(" ");
    let description = role.description();
    format!(
        "[Unit]\n\
         Description={description}\n\
         After=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         {env}\
         ExecStart={exe} {args}\n\
         Restart=on-failure\n\
         RestartSec=3\n\
         TimeoutStopSec=20\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
    )
}

pub fn install(role: Role, user: bool) -> Result<()> {
    let exe = std::env::current_exe().context("resolving current_exe")?;
    let path = std::env::var("PATH").ok();
    let text = unit_text(&exe, role, path.as_deref());
    let target = if user {
        user_unit_path(role)?
    } else {
        Path::new("/etc/systemd/system").join(role.unit())
    };
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    std::fs::write(&target, text.as_bytes())
        .with_context(|| format!("writing {}", target.display()))?;
    tracing::info!(path = %target.display(), "wrote systemd unit");

    let (daemon_reload, enable_now) = if user {
        (
            vec!["--user", "daemon-reload"],
            vec!["--user", "enable", "--now", role.unit()],
        )
    } else {
        (
            vec!["daemon-reload"],
            vec!["enable", "--now", role.unit()],
        )
    };
    run_systemctl(&daemon_reload)?;
    run_systemctl(&enable_now)?;

    let status_cmd = format!("systemctl {}status {}", if user { "--user " } else { "" }, role.unit());
    println!("po-k installed as a systemd {} unit.", if user { "user" } else { "system" });
    println!("  Unit: {}", target.display());
    println!("  Check: {status_cmd}");
    Ok(())
}

fn user_unit_path(role: Role) -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .ok_or_else(|| anyhow::anyhow!("HOME unset"))?;
    Ok(PathBuf::from(home).join(".config/systemd/user").join(role.unit()))
}

fn run_systemctl(args: &[&str]) -> Result<()> {
    let status = Command::new("systemctl")
        .args(args)
        .status()
        .with_context(|| format!("running `systemctl {}`", args.join(" ")))?;
    if !status.success() {
        anyhow::bail!("`systemctl {}` exited with {status}", args.join(" "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_contains_required_fields() {
        let text = unit_text(Path::new("/usr/local/bin/po-k"), Role::Server, Some("/a"));
        assert!(text.contains("Description=po-k"));
        assert!(text.contains("ExecStart=/usr/local/bin/po-k serve\n"));
        assert!(text.contains("Restart=on-failure"));
        assert!(text.contains("WantedBy=default.target"));
        assert!(!text.contains("PATH="));
    }

    #[test]
    fn the_client_keeps_the_path_it_was_installed_with() {
        let text = unit_text(Path::new("/x/po-k"), Role::Client, Some("/opt/my tools:/usr/bin:/100%"));
        assert!(text.contains("ExecStart=/x/po-k connect\n"));
        assert!(text.contains("Type=simple\nEnvironment=\"PATH=/opt/my tools:/usr/bin:/100%%\"\nExecStart="), "{text}");
        assert!(!unit_text(Path::new("/x/po-k"), Role::Client, None).contains("PATH="));
    }
}

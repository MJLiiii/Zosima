# Backup

Decision: keep backups on `ms02` itself. No cloud storage.

**Status 2026-12-22: active on `ms02`.** The first backup ran and a restore was checked. The
configuration is in `~/Nixdotfiles/hosts/ms02/backup.nix`.

## What it protects against

| Problem | Protected? |
| --- | --- |
| A file or project deleted or changed by mistake | Yes |
| A database deleted or broken | Yes, back to the last nightly dump |
| Zosima deleting the backup by accident as `mjli` | Yes. Only root can touch the folder. |
| Zosima, or an attacker, deleting it as root | **No** |
| The disk failing, or the machine being lost | **No.** There is one disk, and the backup is on it. |

For the last two, push your projects to GitHub. That covers the most important work.

## Design

| Part | Choice |
| --- | --- |
| Program | `restic`, using the NixOS `services.restic.backups` options |
| Place | `/var/backup/restic`, open to root only |
| When | Every night, between 03:00 and 03:30 in the time of the machine |
| Keep | 7 daily, 4 weekly and 12 monthly backups, plus the oldest one |
| Size | The first backup read 17 GB and stored 2.5 GB, in 52 seconds. Later backups only add what changed. |

**Saved:** `/home/mjli`, `/srv`, and a dump of all PostgreSQL databases.

**Not saved**, because it can be made or downloaded again: `/nix`, Rust `target` folders,
caches, toolchains, `.lake`, `node_modules`, `.venv`, and Docker images. Docker volumes are
not saved either. There were none on 2026-12-22.

## Use

There is no setup. It runs every night.

Run it now:

```bash
sudo systemctl start restic-backups-ms02
```

List the backups:

```bash
sudo restic-ms02 snapshots
```

Restore into a separate folder, then copy back what you need:

```bash
sudo restic-ms02 restore latest --target /srv/restore --include /home/mjli/Projects/Zosima
```

The database dump is in the backup at `/var/backup/postgresql/all.sql`.

Zosima's daily look checks the backup services and sends a Telegram message when one fails. You can
also check them yourself:

```bash
systemctl status restic-backups-ms02 postgresqlBackup
```

## What was tested

In a virtual machine, with the real `backup.nix`:

- Deleted files came back with the right content, owner and permissions.
- A deleted PostgreSQL database came back from the dump.
- Old backups are cleaned up.
- `mjli` cannot read or delete the backup without `sudo`.
- If the database dump fails, files are still backed up.

On `ms02`, from the first real backup: several projects and `~/.ssh` were restored to a temporary folder and were identical to the originals. The database dump is
complete, but there are no databases of your own in it yet.

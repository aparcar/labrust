# labrust

A small [labgrid](https://github.com/labgrid-project/labgrid) client written in
Rust. It talks to a labgrid coordinator (gRPC, labgrid 24 and newer) and covers
the everyday basics of `labgrid-client`:

- listing places and resources, acquiring and releasing places
- power control through [pdudaemon](https://github.com/pdudaemon/pdudaemon)
- serial console access
- staging files on the place's TFTP server

Command names, aliases, options, environment variables and messages follow
`labgrid-client`, so existing habits and scripts carry over.

## Building

```sh
cargo build --release
```

The binary is `target/release/labrust`. No `protoc` is needed: the coordinator
protocol (`proto/labgrid-coordinator.proto`, copied from labgrid) is compiled
in pure Rust at build time. `ssh` is only needed when connections are proxied.

## Usage

```sh
export LG_COORDINATOR=coordinator.example.org:20408
export LG_PLACE=my-board

labrust places            # list places (-a: acquired only, -r: released only)
labrust resources         # list resources, alias: r
labrust acquire           # alias: lock
labrust power cycle       # on | off | cycle | get, alias: pw
labrust console           # alias: con, exit with Ctrl-]
labrust stage fw.itb       # copy to the TFTP server, print the path to load
labrust release           # alias: unlock, -k to kick another user
```

As with labgrid-client, long options may be shortened to any unambiguous
prefix, for example `--coord` for `--coordinator` or `--listen` for
`--listenonly`. Command names must be given in full or as their alias.

### Global options

| Option | Environment | Default |
|---|---|---|
| `-x`, `--coordinator HOST[:PORT]` | `LG_COORDINATOR` | `127.0.0.1:20408` |
| `--tls` | `LG_COORDINATOR_TLS` (`1` or `true`) | off |
| `--cacert FILE` | | system roots |
| `-p`, `--place PLACE` | `LG_PLACE` | |
| `-P`, `--proxy SSH-HOST` | `LG_PROXY` | |
| `-v`, `--verbose` (repeatable) | | |

The place may be given as a name, an alias, a substring of either, or
`+<reservation>` for the place allocated to a reservation. A bare `+` uses the
reservation from `LG_RESERVATION` (or the deprecated `LG_TOKEN`).

Other environment variables, as in labgrid:

- `LG_USERNAME`, `LG_HOSTNAME`: the identity shown as the place's owner
  (default: your login name and the machine's hostname)
- `LG_SSH_CONNECT_TIMEOUT`: ssh connect timeout for proxied connections
  (default: 30 seconds)

### Commands

**`places [-a] [-r] [--sort-last-changed]`**: lists places, optionally only
acquired (`-a`) or only released (`-r`) ones, or oldest change first. With
`-v`, shows each place's details (aliases, tags, matches, owner, acquired
resources, dates).

**`resources [-a] [-e EXPORTER] [--sort-by-matched-place-change] [MATCH]`**:
lists available resources as `exporter/group/class`, optionally only acquired
ones (`-a`), those of one exporter (`-e`), or those matching
`exporter/group/class[/name]` (wildcards allowed). With
`--sort-by-matched-place-change`, each line also shows the places using the
resource and their last change, oldest first. `-v` shows every resource's
details, and `-vv` also shows unavailable resources.

**`acquire [--allow-unmatched]`**: acquires the place. By default this fails if
one of the place's matches has no resource, as in labgrid.

**`release [-k]`**: releases the place. `-k` releases it even when another user
holds it.

**`power on|off|cycle|get [-t DELAY] [-n NAME]`**: switches the place's
`PDUDaemonPort`. `cycle` asks pdudaemon for a reboot with `DELAY` seconds
between off and on (default 5). `get` always fails, because pdudaemon cannot
report an outlet's state. `-n` selects a resource by name when the place has
several power resources.

**`console [NAME] [-l] [-o] [--logfile FILE]`**: connects to the place's
`NetworkSerialPort` (ser2net, telnet/RFC 2217 or raw) and sets the configured
baud rate. Exit with **Ctrl-]**; Ctrl-C is passed to the target.

- `-l`, `--loop`: keep reconnecting when the console goes away
- `-o`, `--listenonly`: only show output, leave the terminal and stdin alone
- `--logfile FILE`: also write the console output to `FILE`

The console waits up to 10 seconds for the serial port to become available
(forever with `--loop`) and ends when the place is released.

**`stage FILE [-n NAME]`**: makes `FILE` available on the place's
`RemoteTFTPProvider` and prints the path the target loads it from, as
labgrid's `TFTPProviderDriver.stage()` does. labgrid-client has no such
command. The file is copied over ssh to the exporter host, into labgrid's
cache (`/var/cache/labgrid/$USER/<sha256>/`, which must be writable), and
linked into the TFTP directory; a file that is already in the cache is not
sent again. `-n` selects a resource by name when the place has several. For
example, to boot an image from U-Boot:

```sh
labrust stage openwrt-initramfs.itb     # prints e.g. openwrt-initramfs.itb
labrust console
# in U-Boot: tftpboot ${loadaddr} openwrt-initramfs.itb; bootm ${loadaddr}
```

### Proxying

Resources whose exporter sets `proxy_required` are reached through their
`proxy` host, and `-P` / `LG_PROXY` sends every connection, including the one
to the coordinator, through the given host. Connections are tunnelled with
`ssh -W`, using the same ssh options as labgrid (no password prompts, strict
host key checking). Your ssh config (host aliases, keys, users) applies.

If an exporter lists pdudaemon as `localhost`, as many do, the client must be
proxied through that exporter host, with labgrid-client as well as labrust:

```sh
labrust -P exporter-host power cycle
```

## Differences from labgrid-client

- Only the commands above exist, and power control supports only
  `PDUDaemonPort`.
- `stage` is labrust's own command (labgrid stages files from drivers). It
  copies with `ssh` and `cat` instead of rsync, skips labgrid's check for a
  local file on an NFS share the exporter also mounts, and honours `-P` for
  the ssh connection to the exporter.
- The console is built in instead of running `microcom`, so it exits with
  Ctrl-] rather than microcom's key sequence.
- No environment config files (`-c` / `LG_ENV`) and no drivers from a place's
  remote config.
- No `-d` / `-s` / `-i` global options. `-vvv` does not print labgrid's debug
  log.
- Error messages are the same (`labrust: Error: ...`, `Server error: Error:
  ...`). Where labgrid-client crashes with a Python traceback and exit code 2
  (an HTTP error from pdudaemon, `power get`), labrust prints only the
  traceback's last line and also exits with 2.
- When a place pattern matches several places, labgrid lists them in random
  order; labrust sorts them.

## Tests

```sh
cargo test
```

The end-to-end tests run the real binary against a fake coordinator, a fake
ser2net and a fake pdudaemon, covering acquire/release, power requests,
console protocols, terminal restore, ssh proxying, TLS and the resource and
place listings. labrust has also been tested against a real labgrid
coordinator, exporter, pdudaemon and an OpenWrt One board, and its `places` and
`resources` output was compared with labgrid-client's.

The detailed listings reproduce Python's `pprint` output. An extra test
compares that formatting with a local `python3` on thousands of random values:

```sh
cargo test -- --ignored matches_python
```

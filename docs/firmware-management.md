# Install and update gateway firmware

Only the **source distribution (sdist)** is released. Its build compiles
the flash images for both 482 variants and the 485 from the pinned public submodule. Installing
from the sdist retains those images without requiring Rust, Git, or a runtime
firmware download. Installing the Python package does **not** flash a gateway.
Stop any other serial client before programming.

Each packaged image has a SHA-256 footer covering the application and any
embedded data. The common read-only ROM inspection helper is stored once in
the early-482 image and loaded into SRAM when needed on any supported target.
This does not change which flash image is selected for the connected board.

The installer identifies the board, skips a matching build and installs the
bundled image on a mismatch. It does not look up previous custom releases.
The first 4 KiB of the LPC2146's 256 KiB of user flash hold an independent
[recovery verifier](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/recovery.md).
It checks the application on every boot and enters ROM ISP if that check fails.

An editable Git checkout has no flash image. To build the release locally,
initialize the submodule with `git submodule update --init firmware`, install
GNU Arm binutils and the firmware's pinned Rust toolchain, and run
`UV_LEGACY_TAR_BACKEND=1 uv build --sdist`. The release workflow uses the
same archive writer for compatibility with older uv installers. The build
stages the image only while creating the archive.
Use the flash installer for development hardware and persistent deployment.
To test a local revision, run the bundled CLI directly from the sdist:
`uvx --from 'dist/tekmar_tn4-0.1.0.tar.gz[serial]' tekmar-tn4 update --serial "$PORT"`.
Stock migration requires physical ROM ISP entry appropriate to the board.
On a 482, hold Test while power-cycling. A shared MCU part ID or a board
selected on the command line is not sufficient to authorize a flash.

```bash
# A custom dev image is running. This may replace an unversioned build.
tekmar-tn4 install --confirm --serial /dev/ttyUSB0
# For conversion from a recognized stock image, enter ROM ISP first.
tekmar-tn4 install --confirm --from-rom --serial /dev/ttyUSB0
# Optionally require a particular board; this cannot force a match.
tekmar-tn4 install --confirm --from-rom --target 482-late --serial /dev/ttyUSB0
# Install the bundled build unless the running custom build matches it.
tekmar-tn4 update --serial /dev/ttyUSB0
# Read-only backup. Requires ROM ISP, leaves it in ISP, and never starts an install.
tekmar-tn4 backup-firmware --serial /dev/ttyUSB0
```

Use `auto_update=True` or `--auto-update` to check on connection. If an
identified custom build does not match the revision stamped in the bundled
binary, the updater replaces it, including newer, forked and unversioned
builds. It never converts a running stock device. **A default custom
connection to ROM ISP selects the matching image** from its custom target
record or a verified stock fingerprint: J1196C selects `482-early` (model
482, profile 1, lots 6662 through 11474); J1196J selects `482-late`
(profile 2, lots 11663 and later). The recognized stock 485 application
selects model 485/profile 1. A short signature only selects a candidate;
a read-only SRAM helper returns the SHA-256 of its entire application
including the first 64 physical flash bytes. Recognized stock does not
require transferring a backup across the UART.

### Shared serial links

Use **one** designated updater. On gateways advertising `UPDATE_SESSION`,
the installer requests the UART with a random 64-bit update ID. The gateway
grants one ID and enters ROM in the same operation. Only the matching caller
may proceed. It retries an explicit busy reply for its ID, never a missing
grant. After verifying the booted target, port count and revision it sends
completion with that ID. The running gateway relays both notices to everyone.

Other clients suspend writes, including heartbeats. They wait for matching
completion or **five continuous minutes without ISP traffic**. Every byte of
an echo or reply restarts that interval, even an incomplete line. There is
no limit on the overall update duration. Valid application frames alone do
not extend the wait if the completion notice was lost.

Reuse the same `GatewayEndpoint` across reconnects. After the wait, identify
the gateway and rebuild subscriptions and cached state on a new connection.
Silence is permission to probe, not to take over a programming session. The
observing endpoint will not program an abandoned ROM or replace the other
client's build with its own. A conflicting automatic install raises
`PeerFirmwareError`. For recovery, first secure exclusive access and start
a new installer.

This is cooperative, not an exclusive lock in ROM. Older gateways, manual
handoffs, a gateway already in ROM and clients that miss the grant still
require exclusive UART access. Before probing, the installer listens for
unsolicited ISP traffic. It keeps ROM echo on and checks each command, data
line, checksum and read acknowledgement. A mismatch aborts the transfer.
Echoes do not replace success codes or flash verification.

### What gets written

- On first installation, the installer verifies that the additional flash
  beyond the 64 KiB stock window is blank. For an existing single-image
  custom build it checks the installed image's own SHA-256 and erased tail.
  This one-time check reserves the space after recovery for the application.
- In ISP, a byte-identical image boots without an erase. A verified recovery
  sector identifies the board even if the application is missing. The
  installer keeps a matching sector and automatically replaces a different
  one. No recovery switch or list of older custom hashes is needed.
- For a recovery replacement the installer checks the staged bytes in SRAM,
  writes and compares the body, and writes the first 256 bytes last. This
  also applies to the first migration from stock. It
  verifies the whole sector, including physical vectors, before erasing
  application sectors. The application header is written last. The installer
  verifies the complete image on the MCU before boot and checks the running
  target, port count and revision afterwards.

After recovery is installed, each reset checks the sealed image with
SHA-256 before entering the application. An incomplete or invalid application
returns to ROM ISP, not to the previous firmware.

Keep power connected. If interrupted, reconnect in ISP and run the same
update. A complete recovery body with the first 256 bytes still erased can
be finished directly when it matches the bundle. A power failure during
sector erase or vector programming can still prevent automatic recovery.
The installer does not repeat an ambiguous erase, copy or boot command.

### Unknown images

Unknown firmware is never erased, programmed or booted, even with
`--from-rom --target ... --rewrite`. An install or update saves a private
256 KiB dump first. The host combines the real vectors from SRAM with
ordinary checksummed ROM reads and verifies the result against the full-flash
SHA-256 computed on the MCU. Files are named by digest under
`${XDG_STATE_HOME:-~/.local/state}/tekmar-tn4/backups` or `--backup-dir`.
A verified existing file is reused; conflicting files are not overwritten.
A plain connection without an update request refuses an unknown board
without downloading it. Protected or unreadable flash is never overridden.
A custom model 485/profile 1 record selects the
[485 bridge image](https://github.com/jameshilliard/tekmar-tn4-firmware/blob/master/docs/485-uart.md),
not a 482 image with the same revision.
`--vendor` never probes or programs ROM. `install --confirm --from-rom --rewrite`
can force a reinstall of a matching application. It never forces a recovery
erase or bypasses board checks. No stock backup is required. To return to stock,
use the vendor's firmware matching your hardware lot and its update procedure.
When using a TCP serial bridge, set `--baudrate` to its actual UART rate.
The custom gateway reacquires without a reboot or wake sequence. Only the
read-only capabilities probe is repeated, never an unacknowledged write.

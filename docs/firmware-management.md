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

The build limit is the LPC2146's 256 KiB of user flash
([UM10139, section 21.5](https://www.nxp.com/docs/en/user-guide/UM10139.pdf#page=301)).
Before an upgrade erases anything, the installer checks each additional
32 KiB sector beyond 64 KiB (sectors 9 through 14) that the image needs.
Each must be erased, or its contents
must belong to the installed custom image, with a matching physical-flash
SHA-256 and an erased tail. An unrelated byte prevents an installation that
needs that sector, including an explicit rewrite. A shorter replacement can
also erase the verified tail of the previous image. Other sectors are left alone.

An editable Git checkout has no flash image. To build the release locally,
initialize the submodule with `git submodule update --init firmware`, install
GNU Arm binutils and the firmware's pinned Rust toolchain, and run
`UV_LEGACY_TAR_BACKEND=1 uv build --sdist`. The release workflow uses the
same archive writer for compatibility with older uv installers. The build
stages the image only while creating the archive.
Use the flash installer for development hardware and persistent deployment.
To test a local revision, run the bundled CLI directly from the sdist:
`uvx --from 'dist/tekmar_tn4-0.1.0.tar.gz[serial]' tekmar-tn4 update --serial "$PORT"`.
An already-current custom build is not rewritten.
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
The sdist includes all three flash binaries at the same pinned firmware revision;
no download or Rust build is needed to install from it. A matching current
image is started without erasing.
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
including upgrades from the original UART-only development image. Images identify their
intended hardware; the shared LPC2146 part ID does not identify the PCB.
`--vendor` never probes or programs ROM. Flashing verifies the ROM part ID, page checksums,
flash compare and the booted build ID. To skip a rewrite in ROM, the installer
verifies the whole packaged image on the MCU, so even vector-only damage is
detected. `install --confirm --from-rom --rewrite` can force a reinstall of
an identified target; this does not bypass target checks. Do not interrupt power.
After an interruption,
use physical ISP entry and the explicit installer; it does not retry an
ambiguous flash operation. No stock backup is required. To return to stock,
use the vendor's firmware matching your hardware lot and its update procedure.
When using a TCP serial bridge, set `--baudrate` to its actual UART rate.
The custom gateway reacquires without a reboot or wake sequence. Only the
read-only capabilities probe is repeated, never an unacknowledged write.

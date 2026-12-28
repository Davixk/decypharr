---
title: Usenet Configuration
description: Direct NNTP streaming configuration.
---

Decypharr supports direct NNTP streaming from Usenet providers - no additional download client required.

## How It Works

Decypharr connects directly to NNTP servers to:

1. Parse NZB files for segment information
2. Stream segments on-demand for playback
3. Download and assemble complete files

## Provider Configuration

### Add Provider

```json
{
  "usenet": {
    "providers": [
      {
        "host": "news.provider.com",
        "port": 563,
        "username": "your_username",
        "password": "your_password",
        "backbone": "Omicron",
        "ssl": true,
        "max_connections": 20,
        "priority": 1
      }
    ]
  }
}
```

### Multiple Providers

Decypharr can use multiple providers with priority and failover:

```json
{
  "usenet": {
    "providers": [
      {
        "host": "primary.news.com",
        "port": 563,
        "username": "user1",
        "password": "pass1",
        "backbone": "UsenetExpress",
        "ssl": true,
        "max_connections": 20,
        "priority": 1
      },
      {
        "host": "backup.news.com",
        "port": 563,
        "username": "user2",
        "password": "pass2",
        "backbone": "Omicron",
        "ssl": true,
        "max_connections": 10,
        "priority": 2
      }
    ]
  }
}
```

Lower `priority` = higher preference.

`backbone` is optional. Set it when two providers share the same article spool so Decypharr can skip same-backbone providers after `423/430 article not found` responses.

## Performance Tuning

### Connection Limits

```json
{
  "usenet": {
    "max_connections": 15,
    "processing_max_connections": 15
  }
}
```

- `max_connections`: Per-file streaming connection limit
- `processing_max_connections`: Per-file parsing and NZB download connection limit
- Provider `max_connections`: Per-provider limit

**Example:**

- Global: `15`
- Provider A: `20`
- Provider B: `10`

→ Up to 15 connections per file, split between providers based on priority

### Read-Ahead Buffer

```json
{
  "usenet": {
    "read_ahead": "16MB"
  }
}
```

Prefetch buffer for smoother playback. Higher = smoother but more memory.

### Connection Idle Timeout

```json
{
  "usenet": {
    "conn_idle_timeout": "5m"
  }
}
```

How long unused NNTP connections stay warm in the pool before being closed
(default: `5m`). Idle connections are kept healthy with periodic keepalive
pings and verified before reuse. Players read in bursts with quiet gaps in
between, so closing connections too early forces a TCP+TLS+AUTH reconnect
on every resume — visible as playback stutter. Lower this only if your
provider aggressively drops idle sessions.

### Processing Limits

```json
{
  "max_active_downloads": 5,
  "usenet": {"processing_timeout": "10m"}
}
```

- `max_active_downloads`: concurrent post-download work (mount waits, symlink
  creation). Local I/O only &mdash; **not** a limit on NZB imports
- `processing_timeout`: Mark as bad if processing exceeds this

NZB processing concurrency is `floor(total provider connections /
usenet.processing_max_connections)`, not either job knob. NZB imports consume no
provider download slot, so they are not subject to provider admission at all.

### Stream Read Timeout

```json
{
  "usenet": {"read_timeout": "30s"}
}
```

`read_timeout` is a no-progress deadline. If a stream delivers no bytes while
waiting for a reader slot, provider connection, or article body, Decypharr
cancels the read and releases its resources instead of leaving a stuck WebDAV
request. Article-not-found failures are persisted so later requests fail fast.

### Availability Checking

```json
{
  "usenet": {
    "availability_sample_percent": 10,
    "import_availability_sample_percent": 1
  }
}
```

Use `availability_sample_percent` for repair checks and
`import_availability_sample_percent` for the availability gate when adding an NZB.

- `100`: Check all segments (slow but accurate)
- `10`: Check 10% (fast but may miss issues)
- `1`: Quick import check (default)

### Split Files

A media file that was cut into numbered pieces without an archive (`movie.mkv.001`,
`movie.mkv.002`, …) is imported as one file, in the order of the numbers. The NZB is
refused when a piece is missing, was posted twice or lacks articles, and when the
pieces have random names: then nothing tells their order.

### Content Verification

Articles can all exist and still hold no video: the content is encrypted, assembled
in the wrong order, or a post of zeros. When adding an NZB, Decypharr therefore reads
the start of every media file, the way a player gets it, and refuses the NZB unless
each one starts like a known media format. The reason names what was found:

- `zeros`: Nothing but zeros
- `archive_signature`: A RAR, 7z or ZIP archive under a media name
- `no_container`: No known format
- `size_mismatch`: The post lacks a part of the file. An MKV, MP4, MOV or AVI declares its
  own size, and more than 0.5% and more than 1 MiB of it is missing. A file joined from
  pieces has to be complete

An Arr that is adding the NZB sees the refusal right away and tries its next candidate.
If the check takes more than 10 seconds, the NZB is accepted and fails in the history
instead. A read that fails is no verdict: the NZB stays queued and is tried again.

To check NZBs that are already imported, enable
[`verify_content`](/guides/repair/) for repair sweeps. It leaves out the size, which
[`verify_size`](/guides/repair/) checks and only reports.

## Stream Buffer

Streams are buffered in RAM and nowhere else. An article is kept from its download
until it was read. When the buffer is full, downloads wait for the player.

Each stream gets one article per connection (`max_connections`) plus `read_ahead`,
but at most 128MB, or `read_ahead` if that is larger. With the defaults and articles
of 750KB, that is about 27MB. `buffer_memory` limits all streams together. Streams
that find no room lose their read-ahead, but keep playing.

A seek back downloads again what was already read. A cache in front of Decypharr
saves that, such as the VFS cache of rclone or the DFS cache.

### Disk Tier

Without such a cache, a disk tier can keep up to 256MB for each open file:

```json
{
  "usenet": {
    "disk_buffer": true,
    "disk_buffer_path": "/cache/usenet/streams",
    "buffer_disk_limit": "4GB"
  }
}
```

It writes almost everything that is streamed to this path. To spare an SSD, use a
tmpfs. The content is throwaway: Decypharr empties the folder at every start.

`buffer_disk_limit` limits all open files together. Make the tmpfs larger than that,
because the filesystem needs some more space than the limit. A quarter more is
plenty. The limit in force is in the log at startup, as `Usenet stream buffers`.

## NZB Archive

```json
{
  "usenet": {
    "keep_nzbs": true
  }
}
```

Decypharr serves an entry from a segment map that it made from the NZB. If that map
turns out to be wrong, repairing it takes the NZB again, and indexers drop old ones.
Every successful import therefore keeps its NZB, compressed with zstd, as
`{main_path}/usenet/nzb-archive/<nzo_id>.nzb.zst`. A repair that is given an NZB keeps
that one instead.

- An entry from before the archive gets its NZB when a repair run that is no dry run is
  given it and finds nothing to repair. An NZB that is already archived is not replaced
- Undoing a repair from its journal restores the segment map, not the NZB archived
  before. The newer one describes the same post, unless the repair allowed another post
- An archived NZB is deleted together with its entry, and never before
- `false` archives nothing new. What is already archived stays, and repairs use it
- The number of archived NZBs and their size are logged at startup
- Changing this setting restarts Decypharr. The environment variable is
  `DECYPHARR_USENET__KEEP_NZBS`

## Backups

`db/` and `usenet/meta/` are the only record of what your usenet entries consist of.
Back them up together with `config.json` and `usenet/nzb-archive/`, from a filesystem
snapshot. `state-verify` checks such a copy without a network and without writing to it:

```sh
docker run --rm --entrypoint state-verify -v /backup/decypharr:/state:ro <image> /state
```

It exits with 1 if a record, a metadata file or an archived NZB cannot be decoded, or if
an entry has no metadata, and with 2 if it could not check. `-json` prints every detail.
It needs free space for a copy of `db/` in `/tmp`, or in the directory given by `-tmp`.

## Repair

```json
{
  "usenet": {
    "skip_repair": false
  }
}
```

## Arr Integration

Arrs send NZB files to Decypharr via the Sabnzbd API endpoint:

See [Sabnzbd Integration](./sabnzbd/) for details.

## Troubleshooting

### Connection Failures

- Verify host/port/SSL settings
- Test manually: `telnet news.provider.com 563`
- Check provider status

### Slow Streaming

1. Increase `max_connections` per provider
2. Increase global `max_connections`
3. Increase `read_ahead` buffer

### Processing Timeouts

- Increase `processing_timeout` for large files
- Reduce `availability_sample_percent` for faster checks
- To raise NZB processing concurrency, raise the providers' `max_connections` or
  **lower** `usenet.processing_max_connections` &mdash; the gate is
  `floor(pool / processing_max_connections)`, so raising that value *reduces* how
  many NZBs process at once. `max_active_downloads` does not affect it.

### Incomplete Downloads

- Enable `skip_repair: false` for PAR2 repair
- Check provider retention (old files may be incomplete)
- Try backup provider if available

## Example Configuration

Full Usenet config with optimal settings:

```json
{
  "max_active_downloads": 5,
  "usenet": {
    "providers": [
      {
        "host": "us.news.provider.com",
        "port": 563,
        "username": "user",
        "password": "pass",
        "ssl": true,
        "max_connections": 30,
        "priority": 1
      }
    ],
    "max_connections": 15,
    "processing_max_connections": 15,
    "read_ahead": "32MB",
    "read_timeout": "30s",
    "processing_timeout": "15m",
    "availability_sample_percent": 5,
    "skip_repair": false
  }
}
```

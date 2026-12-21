# Trimarr — Least-Connections Load Balancer for Dispatcharr

**Trimarr** is a native [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin that balances Live TV, VOD, and Catch-Up streams evenly across all active credentials (`M3UAccountProfile`) on your M3U provider accounts instead of maxing out your primary credential first.

---

## Why Trimarr?

Out of the box, Dispatcharr opens connections linearly: it fills your **Default** credential (`cred1`) up to `max_streams` before touching `cred2` or `cred3`. That wears out a single login, leaves backup logins idle, and can trigger provider rate limits or uneven concurrent-stream pressure.

**Trimarr** intercepts Dispatcharr's profile selection at runtime and picks the active credential with available capacity that currently has the **fewest active connections**.

| Connection # | Default Linear Failover (`max_streams=3`) | **With Trimarr (Least-Connections)** |
| :--- | :--- | :--- |
| **Stream 1** | `cred1` (`1/3`), `cred2` (`0/3`), `cred3` (`0/3`) | `cred1` (`1/3`), `cred2` (`0/3`), `cred3` (`0/3`) |
| **Stream 2** | `cred1` (`2/3`), `cred2` (`0/3`), `cred3` (`0/3`) | `cred1` (`1/3`), **`cred2` (`1/3`)**, `cred3` (`0/3`) |
| **Stream 3** | `cred1` (`3/3`), `cred2` (`0/3`), `cred3` (`0/3`) | `cred1` (`1/3`), `cred2` (`1/3`), **`cred3` (`1/3`)** |
| **Stream 4** | `cred1` (`3/3`), **`cred2` (`1/3`)**, `cred3` (`0/3`) | **`cred1` (`2/3`)**, `cred2` (`1/3`), `cred3` (`1/3`) |

---

## How Trimarr Fits Into the Ecosystem

**Trimarr** works purely inside Dispatcharr and requires **no external services**. When paired with its sibling tools — **[Fencerr](https://github.com/bruor/Fencerr)** (Emby `.strm` bridge) and **[Skimmarr](https://github.com/bruor/Skimmarr)** (on-demand VOD caching proxy) — every upstream connection Dispatcharr actually needs to open is automatically balanced across your provider profiles.

```mermaid
flowchart LR
    Players["XC Players / Emby"] -->|"Optional: .strm bridge"| Fencerr["Fencerr (Optional)"]
    Players -->|"Live TV / VOD / Catch-Up"| Dispatcharr
    Fencerr -->|"XC catalog & /play redirects"| Dispatcharr

    subgraph Dispatcharr["Dispatcharr"]
        Trimarr["Trimarr Plugin (This Repo)"]
        FencerrPlug["Fencerr Plugin (Optional)"]
        SkimmarrPlug["Skimmarr Plugin (Optional)"]
    end

    Dispatcharr <-->|"Optional: VOD cache & prehydration"| Skimmarr["Skimmarr (Optional)"]
    Dispatcharr -->|"Least-connections profile selection"| Providers["Upstream IPTV / XC Providers"]

    style Trimarr stroke:#2563eb,stroke-width:3px
    style Fencerr stroke-dasharray: 5 5
    style FencerrPlug stroke-dasharray: 5 5
    style SkimmarrPlug stroke-dasharray: 5 5
    style Skimmarr stroke-dasharray: 5 5
```

### Deployment Scenarios

| Scenario | Components Used | What You Get |
| :--- | :--- | :--- |
| **Recommended Full Stack** | Dispatcharr + **Trimarr** + [Skimmarr](https://github.com/bruor/Skimmarr) + [Fencerr](https://github.com/bruor/Fencerr) | **Trimarr** spreads Live TV, Catch-Up, and cache-miss VOD streams across all logins; Skimmarr eliminates repeat upstream hits with local/S3 VOD caching and episode prehydration; Fencerr exposes libraries cleanly to Emby. |
| **Partial (With Skimmarr *or* Fencerr)** | Dispatcharr + **Trimarr** + *either* Skimmarr *or* Fencerr | Use **Trimarr** + Skimmarr for native XC players (TiviMate, IPTV Deck, etc.) with cached VOD, or **Trimarr** + Fencerr to feed an Emby library directly from balanced Dispatcharr connections. |
| **Standalone (Dispatcharr Only)** | Dispatcharr + **Trimarr** | Zero extra containers or setup — drop-in least-connections balancing for Live TV, VOD, previews, failover, and Catch-Up across any multi-profile M3U account or shared `ServerGroup`. |

---

## Key Features

- **Least-Connections Profile Selection:** Automatically picks the active profile with available slots that has the fewest active connections in Dispatcharr's Redis pool counters.
- **Shared Pool (`ServerGroup`) Awareness:** Accounts for shared credential limits across grouped profiles so a profile sharing credentials with another active stream isn't mistakenly treated as empty.
- **Complete Dispatcharr Stream Coverage:** Works across Live TV channels (Proxy, FFmpeg/Transcode), direct stream previews (reusing already-running previews before picking idle logins), channel switching/automatic failover (including pre-imported `live_proxy` consumer bindings), VOD movies & series, Catch-Up / Timeshift, and user profile allowlists.
- **Redirect & Unlimited (`max_streams=0`) Note:** Dispatcharr does not increment `profile_connections:{id}` Redis counters for Redirect-mode streams or profiles with `max_streams=0`. Use **`tie_breaker: random`** if you want those connections distributed across profiles instead of defaulting to `cred1`.
- **Safe Session & Timezone Handling:** Preserves existing sticky VOD sessions for mid-playback HTTP `Range` seeks, reselects cleanly if a sticky profile becomes inactive/disallowed, and keeps the default profile's timezone intact for Catch-Up / Timeshift streams.
- **Configurable Tie-Breakers:** Choose deterministic default-first ordering, lowest capacity utilization percentage (`active / max_streams`), or random distribution across tied logins (with failover profile pinning so switch lookups stay aligned with the chosen alternate stream).
- **Zero-Restart Lifecycle & Live Diagnostics:** On Dispatcharr `v0.35.0+`, installs, enables, updates, disables, removals, and settings changes require no restart — they apply immediately on the handling worker and converge within ≤10 seconds across sibling uWSGI/Celery workers via Dispatcharr's revision tracking, with deleted plugins failing closed immediately and automatically unhooking/cleaning up on unload. Built-in UI actions let you verify the active version, hook generation, and live per-profile counts anytime.

---

## Installation

1. Download `Trimarr-<version>.zip` from the [latest GitHub Release](https://github.com/bruor/Trimarr/releases/latest).
2. In Dispatcharr, go to **Settings → Plugins → Import Plugin** and upload `Trimarr-<version>.zip`.
3. Toggle **Trimarr** to **Enabled**.

---

## Configuration & Actions

### Settings

| Setting | Default | Description |
| :--- | :--- | :--- |
| **Enable Trimarr Load Balancer** (`enabled`) | `true` | Master toggle for least-connections selection. Disabling reverts immediately to Dispatcharr's default linear failover without restarting. |
| **Tie-Breaker Strategy** (`tie_breaker`) | `default_first` | How ties are broken when multiple profiles share the lowest active count: `default_first` (default profile, then ID), `utilization` (lowest `active / max_streams` ratio), or `random` (spreads single-stream bursts evenly over time). |
| **Logging Level** (`log_level`) | `standard` | `standard` (overrides, lifecycle & warnings), `verbose` (all evaluations, passthroughs & sticky checks), or `errors` (warnings & failures only). |

### UI Actions

- **Check Hook Status (`status_check`):** Confirms Trimarr is enabled, reports the active plugin `version`, and verifies all runtime hooks belong to the current loaded generation on the executing Dispatcharr Celery worker process (reports `partial` if any target is unhooked or stale).
- **Inspect Profile Load (`inspect_profiles`):** Lists live connection counts (`active / max_streams`, plus `local`/`group` breakdown for shared `ServerGroup` pools) for every active M3U account and shows which profile will be picked next (warns if Redis is unavailable or an account lacks an active default profile).

### Example Log Output

```text
[Trimarr] [live:Channel.get_stream] Account 'Provider Alpha' (id=10): OVERRIDE default 'cred1' (id=101) [cred1*(1/3)] -> selected 'cred2' (id=102) [cred2(0/3)] [tie_breaker=default_first; order: cred2(0/3), cred3(1/3), cred1*(1/3)]
```

---

## Architecture & Development

For technical internals — including hook targets, shallow-copy reordering invariants, Redis key schemas, and `ServerGroup` load math — see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

```bash
python3 -m unittest discover -s tests -v
```

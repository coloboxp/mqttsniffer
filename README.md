# MQTT Geo Sniffer (Meshtastic-first)

Threaded high-throughput MQTT consumer with bounded memory, decoder plugins, geo filtering, and a live terminal UI.

## Official Meshtastic References

- MQTT integrations overview (topics, protobuf envelope, JSON topics): https://meshtastic.org/docs/software/integrations/mqtt/
- MQTT module configuration (default public server behavior and settings): https://meshtastic.org/docs/configuration/module/mqtt/
- Meshtastic port numbers (app message types): https://meshtastic.org/docs/development/firmware/portnum/
- Meshtastic protobuf repository (source of packet schemas): https://github.com/meshtastic/protobufs
- Protobuf directory used by this tool (`ServiceEnvelope`, `MeshPacket`, etc.): https://github.com/meshtastic/protobufs/tree/master/meshtastic
- Direct schema files:
  - `mqtt.proto`: https://github.com/meshtastic/protobufs/blob/master/meshtastic/mqtt.proto
  - `mesh.proto`: https://github.com/meshtastic/protobufs/blob/master/meshtastic/mesh.proto
  - `portnums.proto`: https://github.com/meshtastic/protobufs/blob/master/meshtastic/portnums.proto
- Buf schema registry for Meshtastic protobufs: https://buf.build/meshtastic/protobufs/docs/main:meshtastic

## Install

```bash
python3 -m pip install -r requirements.txt
```

## Launchers (auto local venv)

These scripts create/use `.venv` locally and only reinstall dependencies when `requirements.txt` changes.

```bash
./launch_tui.sh
./launch_headless.sh
```

You can pass any `mqtt_tail.py` flags through both launchers.

## Quick Start

Default run:

```bash
./launch_tui.sh
```

Headless run:

```bash
./launch_headless.sh --no-ui
```

## Screenshots

1. Frequency mode (one column per configured frequency)

![Frequency mode](screenshots/01-frequency-two-columns.png)

2. Decrypt mode (`CLEAR` + `DETAIL`)

![Decrypt mode](screenshots/02-decrypt-clear-detail.png)

3. Geo country selector popup

![Geo selector popup](screenshots/03-geo-selector-popup.png)

5. Watched-device highlight in `CLEAR` with detailed decode context on `DETAIL`

![Watch highlight](screenshots/05-watch-highlight.png)

## UI Model

- Footer is pinned to the terminal bottom.
- Message rows scroll in the top pane only.
- `display-mode=frequency` shows one column per frequency token.
- `display-mode=decrypt` shows `CLEAR` and `DETAIL` columns.
- `DETAIL` includes expanded payload/protobuf context (clear and encrypted Meshtastic packets).
- Watched devices are highlighted (yellow row + `*`) when source or target matches.

## Hotkeys (Global)

| Key | Action |
|---|---|
| `1` / `?` | Toggle help line |
| `2` | Clear geo countries/circles (`all`) |
| `3` | Open geo country selector popup |
| `4` | Apply continent preset `EU` (include mode) |
| `5` | Apply continent preset `AS` (include mode) |
| `6` / `m` | Toggle geo mode `include` / `exclude` |
| `7` / `k` | Cycle Meshtastic key profile |
| `8` | Pause/resume visual scrolling (processing keeps running) |
| `9` | Cycle continent preset `EU -> AS -> AF -> NA -> SA -> OC` |
| `c` / `C` | Open geo country selector popup |
| `p` / `P` | Open profile popup |
| `l` / `L` | Toggle `keep_no_location` |
| `u` / `U` | Toggle `drop_undecipherable` |
| `w` / `W` | Open command mode prefilled with `watch ` |
| `:` | Enter command mode |
| `0` / `q` / `Q` | Quit |

## Popup Keys

### Profile Popup (`p`)

| Key | Action |
|---|---|
| `j` / `J` | Move down |
| `k` / `K` | Move up |
| `g` | Jump to first entry |
| `G` | Jump to last entry |
| `Enter` | Apply selected entry |
| `p` / `P` / `Esc` | Close popup |

### Geo Country Popup (`c` or `3`)

| Key | Action |
|---|---|
| `j` / `J` | Move down country list |
| `k` / `K` | Move up country list |
| `g` | Jump to first country |
| `G` | Jump to last country |
| `Space` | Toggle current country checkbox |
| `a` / `A` | Select all visible countries |
| `n` / `N` | Select none visible countries |
| `i` / `I` | Invert visible countries |
| `[` / `h` / `H` / `\\` | Previous continent scope |
| `]` / `/` / `?` | Next continent scope |
| `1` | Scope `ALL` |
| `2` | Scope `EU` |
| `3` | Scope `AS` |
| `4` | Scope `AF` |
| `5` | Scope `NA` |
| `6` | Scope `SA` |
| `7` | Scope `OC` |
| `m` / `M` | Toggle popup geo mode `include` / `exclude` |
| `Enter` | Apply popup selection to active geo filter |
| `c` / `C` / `Esc` | Close popup without applying |

## Command Mode (`:`)

Enter command mode with `:`. While in command mode:

| Key | Action |
|---|---|
| `Enter` | Execute current command |
| `Esc` | Cancel command mode |
| `Backspace` | Delete one character |
| Printable chars | Append to command buffer |

### Command Operators and Separators

| Operator | Meaning | Example |
|---|---|---|
| `:` | Enter command mode | `:types POSITION_APP` |
| first space | Split command and argument | `mode include` |
| `,` | List separator | `countries IR,TR,IQ` |
| `;` | Group separator | `circles 35.6,51.4,600;48.8,2.3,300` |
| `:` inside mapping | Key-value split | `0:default|simple2` |
| `|` | Alternate key separator in channel-key mapping | `0:default|simple2` |
| `!` in node ID | Meshtastic node ID literal | `watch !abcd1234,!01234567` |

### Command Reference

| Command | Syntax | Effect |
|---|---|---|
| `all` / `reset` | `all` | Clear geo countries/circles |
| `nearby` | `nearby <CENTER> <EDGE[,EDGE2...]>` | Build radius from center-country to edge-country extent |
| `continent` | `continent EU` | Set geo countries to continent list |
| `countries` | `countries IR,TR,IQ` | Set explicit geo country list |
| `circles` | `circles lat,lon,km;lat,lon,km` | Set geo circles |
| `mode` | `mode include` or `mode exclude` | Change geo mode |
| `display` | `display decrypt` or `display frequency` | Change visible column layout |
| `subscribe` / `sub` | `subscribe msh/EU_868/#` or `subscribe auto` | Reconfigure live MQTT subscriptions |
| `keys` | `keys next` or `keys <profile>` | Select key profile (`none`, `default`, `all_loaded`, `customN`) |
| `channels` / `mesh_channels` | `channels 0,1` or `channels all` | Meshtastic protobuf channel include filter |
| `drop_channels` / `mesh_drop_channels` | `drop_channels 1,2` or `drop_channels none` | Meshtastic protobuf channel exclude filter |
| `channel_keys` / `mesh_channel_keys` | `channel_keys 0:default|simple2;1:base64:...` or `channel_keys none` | Set per-channel decryption keys |
| `watch` / `watch_devices` | `watch !abcd1234,!01234567` or `watch none` or `watch` | Set/clear/show watched node IDs |
| `watch_add` / `watch+` | `watch_add !abcd1234` | Add watched node IDs |
| `watch_del` / `watch_remove` / `watch-` | `watch_del !abcd1234` | Remove watched node IDs |
| `watch_clear` / `watch_none` / `unwatch` | `watch_clear` | Clear watched node IDs |
| `types` | `types POSITION_APP,TEXT_MESSAGE_APP` or `types all` | Set/clear type whitelist |
| `drop_types` | `drop_types TELEMETRY_APP` or `drop_types none` | Set/clear type blacklist |
| `topics` | `topics LongFast,PKI` or `topics all` | Set/clear topic substring whitelist |
| `drop_topics` | `drop_topics PKI` or `drop_topics none` | Set/clear topic substring blacklist |
| `detail_types` | `detail_types TEXT_MESSAGE_APP,NODEINFO_APP` or `detail_types all` | Set/clear DETAIL type filter |
| `detail_ms` | `detail_ms 1200` | Set DETAIL per-node/type throttle |
| `dropenc` | `dropenc on` / `dropenc off` | Toggle drop undecryptable packets (watched-device hits are still kept) |
| `save` | `save profile_name` | Save runtime settings JSON |
| `load` | `load profile_name` | Load runtime settings JSON |
| `geo_ui` / `countries_ui` / `geo_popup` | `geo_ui` | Open geo popup from command mode |
| `help` | `help` | Enable help line |

## Save and Reload Settings

Save current runtime setup:

```text
:save ir_eu868_ch0
```

Reload later:

```text
:load ir_eu868_ch0
```

Path rules:

- Bare name like `ir_eu868_ch0` becomes `.json` automatically and is saved in `--settings-dir`.
- Absolute path is used as-is.
- Relative path with a directory component is used as-is.

Saved settings include:

- display mode
- active subscriptions
- geo mode, countries, circles
- drop and whitelist/blacklist filters
- detail filters
- watched device IDs
- Meshtastic channel include/exclude and channel keys
- selected key profile label

## CLI Option Reference

### MQTT and Subscription

| Option | Default | Description |
|---|---|---|
| `--host` | `mqtt.meshtastic.org` | MQTT broker host |
| `--port` | `1883` | MQTT broker port |
| `--username` | `meshdev` | MQTT username |
| `--password` | `large4cats` | MQTT password |
| `--subscribe-topic` | `""` | Comma-separated topics. Empty means auto `msh/<freq>/#` |
| `--qos` | `0` | MQTT QoS (`0`,`1`,`2`) |
| `--keepalive` | `30` | MQTT keepalive seconds |
| `--freq-topics` | `EU_868,EU_433` | Frequency tokens used for frequency-mode columns and auto topic generation |

### Decoder and Keys

| Option | Default | Description |
|---|---|---|
| `--decoders` | `meshtastic,json,text` | Decoder order |
| `--meshtastic-keys` | `""` | Global Meshtastic keys list |
| `--meshtastic-key-file` | `""` | File with one global Meshtastic key per line |
| `--meshtastic-channel-include` | `""` | Comma-separated protobuf channel indexes to keep |
| `--meshtastic-channel-exclude` | `""` | Comma-separated protobuf channel indexes to drop |
| `--meshtastic-channel-key` | repeatable | Per-channel key mapping `<ch>:<k1>|<k2>` |
| `--meshtastic-channel-key-file` | `""` | File with per-channel key mappings |
| `--no-default-keys` | `false` | Disable built-in default Meshtastic keys |

### Geo Filter

| Option | Default | Description |
|---|---|---|
| `--geo-mode` | `exclude` | `exclude` drops matches, `include` keeps matches |
| `--countries` | `""` | Comma-separated country list (name or ISO) |
| `--continent` | `""` | Continent code/name (`EU/AS/AF/NA/SA/OC`) |
| `--nearby-center-country` | `""` | Center country for derived nearby radius (empty disables) |
| `--nearby-edge-country` | `""` | Edge country/countries for derived nearby radius |
| `--center-radius` | repeatable | Circle `lat,lon,radius_km` |
| `--country-radius` | repeatable | Country center radius `COUNTRY:radius_km` |
| `--keep-no-location` | `false` | Keep packets that cannot be geolocated |
| `--geo-precision` | `2` | Coordinate rounding precision before country lookup |

### Packet and Display Filters

| Option | Default | Description |
|---|---|---|
| `--drop-undecipherable` | `false` | Drop encrypted Meshtastic packets that cannot be decrypted (except watched-device hits) |
| `--watch-devices` | `""` | Comma-separated watched Meshtastic node IDs (`!abcd1234,0xABCD1234`) |
| `--type-whitelist` | `""` | Allowed message types |
| `--type-blacklist` | `""` | Dropped message types |
| `--detail-types` | `TEXT_MESSAGE_APP,NODEINFO_APP,TELEMETRY_APP,MAP_REPORT_APP` | Types eligible for DETAIL pane |
| `--detail-min-interval-ms` | `1200` | DETAIL throttle per `(source,type)` |
| `--topic-whitelist` | `""` | Allowed topic substrings |
| `--topic-blacklist` | `""` | Dropped topic substrings |
| `--display-mode` | `frequency` | `frequency` or `decrypt` |

### Throughput and Runtime

| Option | Default | Description |
|---|---|---|
| `--workers` | `max(4, cpu*2)` | Worker thread count |
| `--inbound-queue` | `50000` | Bounded inbound queue size |
| `--output-queue` | `5000` | Bounded per-column queue size |
| `--history` | `120` | Bounded per-column history rows |
| `--ui-batch` | `5000` | Max dequeues per render cycle |
| `--fps` | `8` | UI refresh rate |
| `--no-ui` | `false` | Headless mode |
| `--settings-dir` | `.config/mqttsniffer` | Directory for `save`/`load` settings JSON |
| `--status-interval` | `2.0` | Headless status print interval seconds |
| `--max-runtime-sec` | `0` | Headless auto-stop seconds (`0` disabled) |
| `--max-output-lines` | `0` | Headless auto-stop after N lines (`0` disabled) |

### Node Cache

| Option | Default | Description |
|---|---|---|
| `--node-cache-size` | `50000` | Node context cache max entries |
| `--node-cache-file` | `.cache/node_context.json` | Persistent node context file |
| `--node-cache-flush-interval` | `15.0` | Flush interval seconds |
| `--no-node-cache-persist` | `false` | Disable node cache persistence |

## Practical Recipes

Channel 0 focused decrypt view on EU_868 with strict filters:

```bash
./launch_tui.sh \
  --subscribe-topic "msh/EU_868/#" \
  --freq-topics "EU_868" \
  --display-mode decrypt \
  --drop-undecipherable \
  --meshtastic-channel-include "0" \
  --meshtastic-channel-key "0:default|simple2" \
  --type-whitelist "POSITION_APP,TEXT_MESSAGE_APP,NODEINFO_APP,TELEMETRY_APP" \
  --detail-types "TEXT_MESSAGE_APP,NODEINFO_APP,TELEMETRY_APP"
```

Generic nearby-country geofence from center to edge-country extent:

```bash
./launch_tui.sh --nearby-center-country IR --nearby-edge-country AE,QA
```

Headless 8-second smoke test:

```bash
./launch_headless.sh --no-ui --max-runtime-sec 8 --status-interval 2
```

## Runtime Counters

Footer and headless status include:

- ingest and accepted rates
- queue pressure and drops
- geo drops
- type/topic/channel drops
- watch hits (`src` / `dst` / total)
- node cache lookups/hits/misses/hit-rate
- decoded and accepted type mix

## Bounded Memory Guarantees

Memory use is bounded by fixed-size structures:

- inbound queue
- per-column output queues
- per-column history deque
- node context cache
- Meshtastic node-geo cache

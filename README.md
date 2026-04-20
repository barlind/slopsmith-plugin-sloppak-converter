# Slopsmith Plugin: Sloppak Converter

A plugin for [Slopsmith](https://github.com/byrongamatos/slopsmith) that converts Rocksmith PSARC customs into the open `.sloppak` song format right from the library, with optional [Demucs](https://github.com/facebookresearch/demucs) stem splitting. Conversion runs as a background job queue — kick off a job and keep playing, browsing, or queueing more while it works.

## Features

- **Convert button on every PSARC library card** — one click enqueues a background job
- **Floating progress panel** — active jobs and their stage (extracting → splitting → packing) are shown live in the lower-right, auto-dismissing when done
- **Serial job queue** — one conversion at a time, so Demucs doesn't fight itself for CPU
- **Live progress over WebSocket** — every connected tab sees the same job state in real time
- **Automatic library refresh on completion** — the new `.sloppak` appears in the library grid without a manual rescan
- **Optional Demucs stem splitting** — splits the mixed audio into guitar / bass / drums / vocals / piano / other using `htdemucs_6s`. Falls back to a single-stem sloppak if Demucs isn't installed.
- **Output isolation** — generated sloppaks land in `DLC_DIR/sloppak/` so they stay separate from your source CDLC

## Installation

> **Important:** This plugin must be installed inside a running [Slopsmith](https://github.com/byrongamatos/slopsmith) instance. It depends on the core `lib/sloppak_convert.py` module provided by the host app — it will not work as a standalone project.

```bash
cd /path/to/slopsmith/plugins
git clone https://github.com/topkoa/slopsmith-plugin-sloppak-converter.git sloppak_converter
docker compose restart
```

On first boot the plugin's `requirements.txt` installs `torch`, `torchaudio`, `torchcodec`, and `demucs` (CPU wheels) into Slopsmith's persistent `/config/pip_packages` volume. This is a ~1.5 GB download and can take several minutes the first time — subsequent restarts are instant thanks to the install marker.

Model weights (~50 MB per model) cache to `/config/torch_cache` so they're not re-downloaded on container rebuild.

## Usage

1. Open the library.
2. Click **Convert** on any PSARC card. The button shows `Queued → extracting → splitting → packing → ✓ Converted`.
3. A floating panel in the lower-right tracks every active job. Keep playing other songs; conversion runs out-of-band.
4. When the job completes, the library refreshes automatically and the new `.sloppak` appears. Use the companion [Stems](https://github.com/topkoa/slopsmith-plugin-stems) plugin to mix its stems live during playback.

PSARCs whose tuning is not E Standard will convert fine — use the core Retune feature on the original PSARC first if you want to normalize tuning before converting.

## How it works

### Backend (`routes.py`)

A single-worker asyncio queue:

- `POST /api/plugins/sloppak_converter/enqueue  {filename, split}` — schedules a job
- `GET  /api/plugins/sloppak_converter/jobs` — current state of all jobs
- `DELETE /api/plugins/sloppak_converter/jobs/{id}` — cancel a queued (not running) job
- `WS  /ws/plugins/sloppak_converter/events` — snapshot on connect plus live `job_update` broadcasts

The worker runs the actual conversion in a thread-pool executor and pushes progress updates via `loop.call_soon_threadsafe`, so the asyncio loop stays responsive. The conversion pipeline itself lives in the Slopsmith core repo at `lib/sloppak_convert.py`:

1. **Extract** — unpack the PSARC, parse arrangements, decode audio
2. **Convert** — WEM → OGG via `vgmstream-cli` → `ffmpeg libvorbis`
3. **Write** — manifest.yaml, arrangements/*.json, lyrics.json, cover.jpg, stems/full.ogg
4. **Split** (optional) — shell out to `python -m demucs -n htdemucs_6s` and repackage the 6 split stems, removing `full.ogg`
5. **Pack** — zip the directory (or emit directory form) into `DLC_DIR/sloppak/<name>.sloppak`

### Frontend (`screen.js`)

Injects a Convert button into every library card via a `MutationObserver` that coalesces DOM updates through `requestAnimationFrame` (so button re-renders don't retrigger the observer). The floating panel renders from job state held in a `Map` keyed by filename, re-rendering on every `job_update` and pruning completed jobs after a short TTL.

## Demucs notes

- **CPU-only by default** — the bundled requirements use the pytorch CPU wheel index. A 3–4 minute track takes roughly a minute to split on a modern 8-core CPU.
- **GPU-accelerated alternative** — for faster stem splitting, you can use the standalone [Slopsmith Demucs Server](https://github.com/byrongamatos/slopsmith-demucs-server) which runs on a separate machine with a CUDA GPU. It provides GPU-accelerated source separation via a REST API and also supports lyrics alignment via Whisper.
- **Fallback** — if Demucs fails to import at runtime (e.g. install still in progress), the plugin reports `demucs_available: false` in its snapshot and the Convert button falls back to producing a single-stem sloppak with a visible warning. The user can re-run the job later once Demucs is available.
- **Model choice** — `htdemucs_6s` is the 6-source variant that includes guitar and piano as distinct outputs, which is what guitar-focused Slopsmith users want. Swap it by editing `split_sloppak_stems(..., model="...")`.

## Requirements

- Slopsmith with `.sloppak` format support and the `lib/sloppak_convert.py` module (available on the `feature/sloppak-format` branch and its merged descendants)
- Python 3.10+ with `vgmstream-cli` and `ffmpeg` on `PATH` inside the Slopsmith container (already provided by the standard Slopsmith Docker image)
- ~2 GB free disk in the persistent `/config` volume for torch + demucs + model weights

## Other Plugins

- [Stems](https://github.com/topkoa/slopsmith-plugin-stems) — live multi-stem mixer for the `.sloppak` files this plugin produces

## License

MIT

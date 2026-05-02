(function () {
    'use strict';

    /* ======================================================================
     *  Sloppak Converter Plugin — frontend
     *  Injects a "Convert" button on each PSARC library entry — both grid
     *  cards and tree-view song rows, on the main Library and the
     *  Favorites screens. Clicking it enqueues a background job on the
     *  server that runs the PSARC → sloppak pipeline (+ optional Demucs
     *  stem split), streams progress back over a WebSocket, and reloads
     *  the library when jobs finish so the new sloppak appears
     *  immediately.
     * ====================================================================== */

    const API = '/api/plugins/sloppak_converter';
    const WS_URL = (location.protocol === 'https:' ? 'wss://' : 'ws://') +
                   location.host + '/ws/plugins/sloppak_converter/events';

    // filename -> latest job state ({id, state, progress, stage, message, ...})
    const jobsByFilename = new Map();
    let demucsAvailable = false;
    let ws = null;

    // ── Button rendering ──────────────────────────────────────────────────────

    function buttonLabel(job) {
        if (!job) return 'Convert';
        switch (job.state) {
            case 'queued':    return 'Queued';
            case 'running':   return `${Math.round((job.progress || 0) * 100)}% ${job.stage || ''}`.trim();
            case 'done':      return '✓ Converted';
            case 'error':     return '! Error';
            case 'cancelled': return 'Cancelled';
            default:          return 'Convert';
        }
    }

    // Each variant gets its own base classes — cards want a full-width
    // pill under the metadata, rows want a compact pill that fits on a
    // single horizontal line. State-driven color classes are shared.
    const BUTTON_BASE_CARD = 'sloppak-convert-btn mt-2 w-full px-2 py-1.5 rounded-lg text-xs font-medium transition truncate';
    const BUTTON_BASE_ROW = 'sloppak-convert-btn ml-1 px-2 py-0.5 rounded text-[11px] font-medium transition whitespace-nowrap';

    function buttonStateClasses(job) {
        if (!job) return ' bg-purple-500/10 hover:bg-purple-500/20 border border-purple-400/30 text-purple-300';
        switch (job.state) {
            case 'running':
            case 'queued':
                return ' bg-purple-500/20 border border-purple-400/40 text-purple-200 cursor-wait';
            case 'done':
                return ' bg-green-500/15 border border-green-400/30 text-green-300';
            case 'error':
                return ' bg-red-500/15 border border-red-400/30 text-red-300';
            default:
                return ' bg-purple-500/10 hover:bg-purple-500/20 border border-purple-400/30 text-purple-300';
        }
    }

    function buttonClassesFor(job, variant) {
        const base = variant === 'row' ? BUTTON_BASE_ROW : BUTTON_BASE_CARD;
        return base + buttonStateClasses(job);
    }

    function makeButton(filename, variant) {
        const job = jobsByFilename.get(filename);
        const btn = document.createElement('button');
        btn.className = buttonClassesFor(job, variant);
        btn.dataset.sloppakFilename = filename;
        // Preserve the variant so refreshButton can rebuild the right
        // class set on every state change without re-deriving it from
        // the DOM context.
        btn.dataset.sloppakVariant = variant || 'card';
        btn.textContent = buttonLabel(job);
        btn.title = job && job.message ? job.message : 'Convert this PSARC to a .sloppak';
        btn.disabled = job && (job.state === 'queued' || job.state === 'running');
        btn.onclick = (e) => {
            e.stopPropagation();
            enqueue(filename);
        };
        return btn;
    }

    function refreshButton(btn) {
        const filename = btn.dataset.sloppakFilename;
        if (!filename) return;
        const job = jobsByFilename.get(filename);
        btn.className = buttonClassesFor(job, btn.dataset.sloppakVariant || 'card');
        btn.textContent = buttonLabel(job);
        btn.title = job && job.message ? job.message : 'Convert this PSARC to a .sloppak';
        btn.disabled = job && (job.state === 'queued' || job.state === 'running');
    }

    function refreshAllButtons() {
        document.querySelectorAll('button.sloppak-convert-btn').forEach(refreshButton);
    }

    // ── Injection into library cards + tree rows ─────────────────────────────

    function entryFilename(el) {
        try { return decodeURIComponent(el.dataset.play || ''); }
        catch (_) { return el.dataset.play || ''; }
    }

    function isPsarc(filename) {
        return filename.toLowerCase().endsWith('.psarc');
    }

    function injectIntoCard(card) {
        if (card.querySelector('button.sloppak-convert-btn')) return;
        const fn = entryFilename(card);
        if (!fn || !isPsarc(fn)) return;
        // Find the card body padding div (same one editBtn sits under).
        const body = card.querySelector('.p-4');
        if (!body) return;
        body.appendChild(makeButton(fn, 'card'));
    }

    function injectIntoRow(row) {
        if (row.querySelector('button.sloppak-convert-btn')) return;
        const fn = entryFilename(row);
        if (!fn || !isPsarc(fn)) return;
        // Tree rows are flex containers. The metadata badges (arrange-
        // ments, tuning, lyrics, duration) sit in a trailing
        // `flex items-center gap-1.5 flex-shrink-0 text-xs` div — we
        // append our compact button there so it sits inline at the
        // end without breaking the row layout. Falls back to row
        // append if the badge container ever changes shape.
        const tail = row.querySelector(':scope > .flex.items-center.flex-shrink-0') ||
                     row.querySelector(':scope > div:last-child') ||
                     row;
        tail.appendChild(makeButton(fn, 'row'));
    }

    function injectAll() {
        // Includes both the main Library and the Favorites trees and
        // grids — same `.song-card` / `.song-row[data-play]` markup,
        // same convert semantics. The `[data-play]` filter on rows
        // skips the one-off `.song-row` instances inside the search
        // results screen which don't carry the attribute.
        document.querySelectorAll('.song-card').forEach(injectIntoCard);
        document.querySelectorAll('.song-row[data-play]').forEach(injectIntoRow);
    }

    // Watch for library re-renders. We only re-inject on childList changes;
    // refreshing button text is done via WS events, not on every mutation,
    // otherwise each textContent update would retrigger the observer.
    let injectPending = false;
    function startObserver() {
        // Observe at the document level so we pick up both the
        // Library (`#lib-grid` / `#lib-tree`) and Favorites
        // (`#fav-grid` / `#fav-tree`) re-renders without needing to
        // attach an observer to each one individually. The RAF
        // coalesce keeps the cost negligible — we run injectAll at
        // most once per frame regardless of mutation burst size.
        const obs = new MutationObserver((mutations) => {
            // Ignore mutations that are purely attribute/text changes on our own buttons.
            let structural = false;
            for (const m of mutations) {
                if (m.type === 'childList' && (m.addedNodes.length || m.removedNodes.length)) {
                    structural = true;
                    break;
                }
            }
            if (!structural || injectPending) return;
            injectPending = true;
            requestAnimationFrame(() => {
                injectPending = false;
                injectAll();
            });
        });
        obs.observe(document.body, { childList: true, subtree: true });
        injectAll();
    }

    // ── API calls ─────────────────────────────────────────────────────────────

    async function enqueue(filename) {
        try {
            const r = await fetch(`${API}/enqueue`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ filename, split: demucsAvailable }),
            });
            const data = await r.json();
            if (data.error) {
                console.warn('[sloppak_converter] enqueue failed:', data.error);
            }
        } catch (e) {
            console.warn('[sloppak_converter] enqueue error:', e);
        }
    }

    // ── Progress panel ────────────────────────────────────────────────────────

    let panel = null;

    function ensurePanel() {
        if (panel) return panel;
        panel = document.createElement('div');
        panel.id = 'sloppak-converter-panel';
        panel.style.cssText = `
            position: fixed; right: 16px; bottom: 16px; z-index: 9999;
            min-width: 260px; max-width: 340px;
            background: linear-gradient(145deg, #13132a 0%, #0d0d18 100%);
            border: 1px solid rgba(160, 120, 255, 0.25);
            border-radius: 12px; padding: 10px 12px;
            box-shadow: 0 10px 40px rgba(0,0,0,0.5);
            font-size: 12px; color: #cbd5e1;
            display: none;
        `;
        document.body.appendChild(panel);
        return panel;
    }

    const RECENT_TTL_MS = 6000;

    function renderPanel() {
        const now = Date.now() / 1000;
        const active = [...jobsByFilename.values()].filter(j =>
            j.state === 'queued' || j.state === 'running'
        );
        // Only keep recently-finished jobs visible for a few seconds.
        const recent = [...jobsByFilename.values()].filter(j =>
            (j.state === 'done' || j.state === 'error') &&
            j.finished_at && (now - j.finished_at) * 1000 < RECENT_TTL_MS
        ).slice(-3);

        const p = ensurePanel();
        if (active.length === 0 && recent.length === 0) {
            p.style.display = 'none';
            return;
        }
        p.style.display = 'block';

        const rows = [];
        rows.push(`<div style="font-weight:600;color:#c4b5fd;margin-bottom:6px;">Sloppak converter</div>`);
        for (const j of active) {
            const pct = Math.round((j.progress || 0) * 100);
            const name = j.filename.length > 34 ? j.filename.slice(0, 32) + '…' : j.filename;
            rows.push(`
                <div style="margin-bottom:8px;">
                    <div style="display:flex;justify-content:space-between;gap:6px;">
                        <span style="color:#e2e8f0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(name)}</span>
                        <span style="color:#a78bfa;">${pct}%</span>
                    </div>
                    <div style="height:4px;background:#1e1b33;border-radius:2px;overflow:hidden;margin-top:4px;">
                        <div style="height:100%;width:${pct}%;background:linear-gradient(90deg,#8b5cf6,#a78bfa);transition:width 0.2s;"></div>
                    </div>
                    <div style="color:#6b7280;margin-top:2px;">${escapeHtml(j.stage || '')}${j.message ? ' — ' + escapeHtml(j.message) : ''}</div>
                </div>`);
        }
        for (const j of recent) {
            const color = j.state === 'done' ? '#86efac' : '#fca5a5';
            const icon = j.state === 'done' ? '✓' : '!';
            const name = j.filename.length > 34 ? j.filename.slice(0, 32) + '…' : j.filename;
            rows.push(`
                <div style="margin-bottom:4px;color:${color};">
                    ${icon} ${escapeHtml(name)}${j.state === 'error' ? ' — ' + escapeHtml(j.message || '') : ''}
                </div>`);
        }
        p.innerHTML = rows.join('');
    }

    function escapeHtml(s) {
        return (s || '').replace(/[&<>"']/g, c => ({
            '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
        }[c]));
    }

    // ── WebSocket event handling ──────────────────────────────────────────────

    function connect() {
        try {
            ws = new WebSocket(WS_URL);
        } catch (e) {
            console.warn('[sloppak_converter] ws connect failed:', e);
            return;
        }
        ws.onmessage = (ev) => {
            let data;
            try { data = JSON.parse(ev.data); } catch (_) { return; }
            if (data.type === 'snapshot') {
                demucsAvailable = !!data.demucs_available;
                jobsByFilename.clear();
                for (const j of (data.jobs || [])) jobsByFilename.set(j.filename, j);
                refreshAllButtons();
                renderPanel();
            } else if (data.type === 'job_update' && data.job) {
                const prev = jobsByFilename.get(data.job.filename);
                jobsByFilename.set(data.job.filename, data.job);
                refreshAllButtons();
                renderPanel();
                // On completion, schedule a re-render so the "recent" TTL
                // drops the bubble automatically, and reload the library so
                // the new sloppak shows up.
                const justDone = (data.job.state === 'done' || data.job.state === 'error') &&
                                 (!prev || prev.state !== data.job.state);
                if (justDone) {
                    setTimeout(renderPanel, RECENT_TTL_MS + 100);
                    if (data.job.state === 'done' && typeof window.loadLibrary === 'function') {
                        setTimeout(() => { try { window.loadLibrary(); } catch (_) {} }, 400);
                    }
                }
            }
        };
        ws.onclose = () => {
            // Auto-reconnect with backoff.
            setTimeout(connect, 2000);
        };
        ws.onerror = () => { try { ws.close(); } catch (_) {} };
    }

    // ── Bootstrap ─────────────────────────────────────────────────────────────

    function init() {
        // Fetch current state up front (so buttons reflect it before WS lands).
        fetch(`${API}/jobs`).then(r => r.json()).then(data => {
            demucsAvailable = !!data.demucs_available;
            for (const j of (data.jobs || [])) jobsByFilename.set(j.filename, j);
            refreshAllButtons();
            renderPanel();
        }).catch(() => {});

        connect();
        startObserver();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }
})();

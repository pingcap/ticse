#!/usr/bin/env node

'use strict';

const fs = require('fs');
const path = require('path');

function parseArgs(argv) {
  const args = {};
  for (let i = 2; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith('--')) {
      continue;
    }
    const key = token.slice(2);
    const next = argv[i + 1];
    if (!next || next.startsWith('--')) {
      args[key] = '1';
      continue;
    }
    args[key] = next;
    i += 1;
  }
  return args;
}

function slugify(input) {
  return String(input || 'panel')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '') || 'panel';
}

function normalizeGroupTitle(input) {
  return String(input || '')
    .replace(/\(\s*\d+\s*panels?\s*\)\s*$/i, '')
    .trim()
    .toLowerCase();
}

async function waitForDashboardStable(page, timeoutMs) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const state = await page.evaluate(() => {
      const bodyText = (document.body && document.body.innerText) || '';
      const hasLoading = /Loading|Templating init failed|Datasource Error/i.test(bodyText);
      const panelTitles = Array.from(
        document.querySelectorAll('.panel-title-text, .panel-title, [data-testid="panel-title"]')
      )
        .map((el) => (el.textContent || '').trim())
        .filter(Boolean);
      return {
        hasLoading,
        panelTitleCount: panelTitles.length,
      };
    });

    if (!state.hasLoading && state.panelTitleCount > 0) {
      return;
    }
    await page.waitForTimeout(1000);
  }
}

async function gotoWithRetry(page, url, attempts, timeoutMs) {
  let lastErr = null;
  for (let i = 0; i < attempts; i += 1) {
    try {
      await page.goto(url, { waitUntil: 'domcontentloaded', timeout: timeoutMs });
      return;
    } catch (err) {
      lastErr = err;
      if (i < attempts - 1) {
        await page.waitForTimeout(1500 * (i + 1));
      }
    }
  }
  throw lastErr || new Error('failed to open dashboard url');
}

async function expandRows(page, preferredTitles) {
  const result = await page.evaluate((preferredTitlesRaw) => {
    function normalizeGroupTitleInner(input) {
      return String(input || '')
        .replace(/\(\s*\d+\s*panels?\s*\)\s*$/i, '')
        .trim()
        .toLowerCase();
    }

    const preferredTitles = Array.isArray(preferredTitlesRaw) ? preferredTitlesRaw : [];
    const preferred = new Set(preferredTitles.map(normalizeGroupTitleInner).filter(Boolean));
    const rows = Array.from(document.querySelectorAll('.dashboard-row'));

    function rowTitle(row) {
      const el =
        row.querySelector('.dashboard-row__title') ||
        row.querySelector('[data-testid="dashboard-row-title"]') ||
        row.querySelector('h2,h3,h4,strong,span');
      return el && el.textContent ? el.textContent.trim() : '';
    }

    function isCollapsed(row) {
      const cls = String(row.className || '');
      if (/collapsed/i.test(cls)) {
        return true;
      }
      if (row.getAttribute('aria-expanded') === 'false') {
        return true;
      }
      const toggle = row.querySelector('[aria-expanded="false"]');
      if (toggle) {
        return true;
      }
      return false;
    }

    function clickToggle(row) {
      const target =
        row.querySelector('.dashboard-row__title') ||
        row.querySelector('[data-testid="dashboard-row-title"]') ||
        row.querySelector('.dashboard-row__header') ||
        row.querySelector('button,[role="button"]') ||
        row;
      if (target && typeof target.click === 'function') {
        target.click();
        return true;
      }
      return false;
    }

    let expandedPreferred = 0;
    let expandedFallback = 0;
    const expandedTitles = [];
    const preferredMatches = [];

    for (const row of rows) {
      const rawTitle = rowTitle(row);
      const normTitle = normalizeGroupTitleInner(rawTitle);
      if (!normTitle) {
        continue;
      }

      const preferredHit =
        preferred.size > 0 &&
        Array.from(preferred).some((wanted) => normTitle === wanted || normTitle.includes(wanted) || wanted.includes(normTitle));

      if (preferredHit) {
        preferredMatches.push(rawTitle);
        if (isCollapsed(row) && clickToggle(row)) {
          expandedPreferred += 1;
          expandedTitles.push(rawTitle);
        }
      }
    }

    if (expandedPreferred === 0) {
      for (const row of rows) {
        const rawTitle = rowTitle(row);
        if (!rawTitle) {
          continue;
        }
        if (isCollapsed(row) && clickToggle(row)) {
          expandedFallback += 1;
          expandedTitles.push(rawTitle);
        }
      }
    }

    return {
      totalRows: rows.length,
      preferredRequested: preferredTitles,
      preferredMatches,
      expandedPreferred,
      expandedFallback,
      expandedTitles,
    };
  }, preferredTitles);

  await page.waitForTimeout(2000);
  return result;
}

async function collectDashboardRows(page) {
  return page.evaluate(() => {
    function normalize(input) {
      return String(input || '')
        .replace(/\(\s*\d+\s*panels?\s*\)\s*$/i, '')
        .trim()
        .toLowerCase();
    }
    const rows = Array.from(document.querySelectorAll('.dashboard-row'));
    return rows.map((row, index) => {
      const titleEl =
        row.querySelector('.dashboard-row__title') ||
        row.querySelector('[data-testid="dashboard-row-title"]') ||
        row.querySelector('h2,h3,h4,strong,span');
      const rawTitle = titleEl && titleEl.textContent ? titleEl.textContent.trim() : '';
      const m = rawTitle.match(/\(\s*(\d+)\s*panels?\s*\)\s*$/i);
      const panelCount = m ? Number(m[1]) : 0;
      return {
        index,
        rawTitle,
        normalizedTitle: normalize(rawTitle),
        panelCount,
      };
    });
  });
}

async function captureRowScreenshots(page, rows, wantedTitles, screenshotsDir) {
  const wanted = new Set((wantedTitles || []).map(normalizeGroupTitle).filter(Boolean));
  const selected = [];

  if (wanted.size > 0) {
    for (const wantedTitle of wanted) {
      const candidates = rows.filter((row) => {
        if (!row.normalizedTitle) {
          return false;
        }
        return (
          row.normalizedTitle === wantedTitle ||
          row.normalizedTitle.includes(wantedTitle) ||
          wantedTitle.includes(row.normalizedTitle)
        );
      });
      if (candidates.length > 0) {
        candidates.sort((a, b) => b.panelCount - a.panelCount);
        selected.push(candidates[0]);
      }
    }
  }

  // If no specific rows were resolved, capture rows with visible panels for layout review.
  const finalRows =
    selected.length > 0
      ? selected
      : rows.filter((r) => r.normalizedTitle && r.panelCount > 0);

  async function alignRowToViewport(rowIndex, offsetPx) {
    await page.evaluate(
      ({ idx, offset }) => {
        const row = document.querySelectorAll('.dashboard-row')[idx];
        if (!row) {
          return;
        }
        const scroller =
          document.querySelector('.scrollbar-view') ||
          document.scrollingElement ||
          document.documentElement;
        const rowRect = row.getBoundingClientRect();
        const scrollerRect = scroller.getBoundingClientRect();
        const delta = rowRect.top - scrollerRect.top - offset;
        scroller.scrollTop = Math.max(0, scroller.scrollTop + delta);
      },
      { idx: rowIndex, offset: offsetPx }
    );
  }

  async function scrollDashboardBy(deltaPx) {
    await page.evaluate((delta) => {
      const scroller =
        document.querySelector('.scrollbar-view') ||
        document.scrollingElement ||
        document.documentElement;
      scroller.scrollTop = Math.max(0, scroller.scrollTop + delta);
    }, deltaPx);
  }

  const results = [];
  for (const row of finalRows) {
    await alignRowToViewport(row.index, 90);
    await page.waitForTimeout(900);
    const viewport = page.viewportSize() || { width: 1920, height: 1080 };
    const step = Math.max(400, viewport.height - 120);
    const segmentCount = row.panelCount > 0 ? Math.max(1, Math.ceil(row.panelCount / 6)) : 3;

    for (let i = 0; i < segmentCount; i += 1) {
      if (i > 0) {
        await scrollDashboardBy(step);
      }
      await page.waitForTimeout(900);
      const fileName = `row-${String(row.index + 1).padStart(2, '0')}-seg-${String(i + 1).padStart(2, '0')}-${slugify(row.rawTitle || 'row')}.png`;
      const filePath = path.join(screenshotsDir, fileName);
      // Capture visible dashboard layout with multiple panels in one frame.
      await page.screenshot({ path: filePath, fullPage: false });
      results.push({
        row_index: row.index,
        row_title: row.rawTitle,
        segment: i + 1,
        screenshot: `screenshots/${fileName}`,
      });
    }
  }

  return results;
}

async function captureChangedLayoutLongScreenshot(page, panelTitles, screenshotsDir) {
  const wanted = Array.from(
    new Set((panelTitles || []).map((x) => String(x || '').trim()).filter(Boolean))
  );
  if (wanted.length === 0) {
    return [];
  }

  const info = await page.evaluate((wantedTitles) => {
    const wantedSet = new Set(wantedTitles.map((t) => t.toLowerCase()));
    const titleNodes = Array.from(
      document.querySelectorAll(
        '.panel-title-text, .panel-title, [data-testid="panel-title"]'
      )
    );
    const rects = [];
    for (const node of titleNodes) {
      const text = (node.textContent || '').trim();
      if (!wantedSet.has(text.toLowerCase())) {
        continue;
      }
      const panel =
        node.closest('[data-panelid]') ||
        node.closest('.panel-container') ||
        node.closest('.react-grid-item') ||
        node.closest('.panel-wrapper') ||
        node;
      const r = panel.getBoundingClientRect();
      rects.push({
        title: text,
        top: r.top + window.scrollY,
        bottom: r.bottom + window.scrollY,
      });
    }
    return {
      rects,
      docHeight: Math.max(
        document.body ? document.body.scrollHeight : 0,
        document.documentElement ? document.documentElement.scrollHeight : 0
      ),
    };
  }, wanted);

  if (!info.rects || info.rects.length === 0) {
    return [];
  }

  const minTop = Math.min(...info.rects.map((r) => r.top));
  const maxBottom = Math.max(...info.rects.map((r) => r.bottom));
  const viewport = page.viewportSize() || { width: 1920, height: 1080 };
  const y = Math.max(0, Math.floor(minTop - 48));
  const maxHeight = Math.max(1, Math.floor(info.docHeight - y));
  const desiredHeight = Math.max(200, Math.ceil(maxBottom - minTop + 96));
  const height = Math.min(desiredHeight, maxHeight);

  const fileName = 'changed-layout-long.png';
  const filePath = path.join(screenshotsDir, fileName);
  await page.screenshot({
    path: filePath,
    clip: {
      x: 0,
      y,
      width: viewport.width,
      height,
    },
  });

  return [
    {
      screenshot: `screenshots/${fileName}`,
      matched_panels: info.rects.length,
      start_y: y,
      height,
    },
  ];
}

async function main() {
  const args = parseArgs(process.argv);
  const required = ['base-url', 'uid', 'slug', 'from', 'to', 'vars', 'panels-json', 'out-dir'];
  const missing = required.filter((k) => !args[k]);
  if (missing.length > 0) {
    console.error(`Missing arguments: ${missing.join(', ')}`);
    console.error('Usage: capture-grafana.js --base-url URL --uid UID --slug SLUG --from MS --to MS --vars QUERY --panels-json FILE --out-dir DIR');
    process.exit(2);
  }

  let playwright;
  try {
    playwright = require('playwright');
  } catch (err) {
    console.error('playwright package is required.');
    process.exit(1);
  }

  const outDir = path.resolve(args['out-dir']);
  const screenshotsDir = path.join(outDir, 'screenshots');
  fs.mkdirSync(screenshotsDir, { recursive: true });

  const panelData = JSON.parse(fs.readFileSync(path.resolve(args['panels-json']), 'utf8'));
  const matchedPanels = Array.isArray(panelData.panels) ? panelData.panels : [];
  const matchedRowsFromPanels = Array.isArray(panelData.matched_rows) ? panelData.matched_rows : [];
  const expandGroupsFile = args['expand-groups-file'] ? path.resolve(args['expand-groups-file']) : null;
  let expandGroups = [];
  if (expandGroupsFile && fs.existsSync(expandGroupsFile)) {
    expandGroups = fs
      .readFileSync(expandGroupsFile, 'utf8')
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter(Boolean);
  }
  expandGroups = Array.from(new Set(expandGroups.map(normalizeGroupTitle).filter(Boolean)));

  const browser = await playwright.chromium.launch({ headless: true });
  const context = await browser.newContext({ viewport: { width: 1920, height: 1080 } });
  const page = await context.newPage();

  const baseUrl = args['base-url'].replace(/\/$/, '');
  const dashboardUrl = `${baseUrl}/d/${args.uid}/${args.slug}?from=${args.from}&to=${args.to}&${args.vars}`;

  const manifest = {
    dashboard_url: dashboardUrl,
    row_expansion: null,
    layout_screenshots: [],
    row_screenshots: [],
    matched_rows: matchedRowsFromPanels,
    matched_panels: matchedPanels.map((p) => ({ id: p.id, title: p.title })),
  };

  await gotoWithRetry(page, dashboardUrl, 3, 120000);
  await page.waitForSelector('body', { timeout: 120000 });
  await waitForDashboardStable(page, 20000);
  manifest.row_expansion = await expandRows(page, expandGroups);
  await page.waitForTimeout(2000);

  const rows = await collectDashboardRows(page);
  const wantedRows = expandGroups.length > 0 ? expandGroups : matchedRowsFromPanels;
  manifest.layout_screenshots = await captureChangedLayoutLongScreenshot(
    page,
    matchedPanels.map((p) => p.title),
    screenshotsDir
  );
  if (manifest.layout_screenshots.length === 0) {
    manifest.row_screenshots = await captureRowScreenshots(
      page,
      rows,
      wantedRows,
      screenshotsDir
    );
  }

  fs.writeFileSync(path.join(outDir, 'capture-manifest.json'), JSON.stringify(manifest, null, 2));

  await context.close();
  await browser.close();
}

main().catch((err) => {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
});

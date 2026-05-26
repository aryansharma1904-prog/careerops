#!/usr/bin/env node
// scan-ats-full.mjs — Zero-LLM Greenhouse + Lever + Workday full ATS scanner
// Usage: node "ATS scan/scan-ats-full.mjs" [--since 3] [--dry-run] [--limit 200] [--liveness]

import fs from 'fs';
import path from 'path';
import https from 'https';
import { fileURLToPath } from 'url';
import { classifyLiveness } from '../liveness-core.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.join(__dirname, '..');

// === CLI ARGS ===
const args = process.argv.slice(2);
const getArg = (flag) => {
  const idx = args.indexOf(flag);
  if (idx !== -1 && args[idx + 1]) return args[idx + 1];
  const kv = args.find(a => a.startsWith(flag + '='));
  return kv ? kv.split('=')[1] : null;
};
const sinceDays    = parseInt(getArg('--since') || '3');
const dryRun       = args.includes('--dry-run');
const limitArg     = parseInt(getArg('--limit') || '0');
const LIMIT        = limitArg > 0 ? limitArg : Infinity;
const CONCURRENCY  = 20;
const checkLiveness = args.includes('--liveness');

const cutoff = Date.now() - sinceDays * 86400000;

// === SOURCES ===
const GH_LIST_URL   = 'https://raw.githubusercontent.com/Feashliaa/job-board-aggregator/main/data/greenhouse_companies.json';
const LV_LIST_URL   = 'https://raw.githubusercontent.com/Feashliaa/job-board-aggregator/main/data/lever_companies.json';
const WD_LIST_URL   = 'https://raw.githubusercontent.com/Feashliaa/job-board-aggregator/main/data/workday_companies.json';
const CACHE_DIR     = path.join(__dirname, 'cache');
const PIPELINE_FILE = path.join(ROOT, 'data', 'pipeline.md');
const HISTORY_FILE  = path.join(ROOT, 'data', 'scan-history.tsv');
const OBSIDIAN_SCAN_DIR = process.env.OBSIDIAN_SCAN_DIR || 'D:\\My knowledge\\AI_Workflow\\ATS Scan URL';

// === TITLE KEYWORDS ===
// Matches any job title containing one of these (case-insensitive)
const TITLE_KEYWORDS = [
  // L&D / ID (primary)
  'instructional design', 'learning experience', 'learning designer',
  'curriculum design', 'curriculum developer', 'l&d specialist',
  'learning and development', 'training designer', 'training developer',
  'edtech', 'learning technology', 'lms administrator', 'lms specialist',
  'learning specialist', 'learning coordinator', 'e-learning', 'elearning',
  'learning developer', 'talent development', 'learning analyst',
  // AI / EdTech adjacent
  'ai enablement', 'ai specialist', 'ai learning', 'ai trainer',
  'learning content', 'content developer', 'instructional technologist',
  // HR (secondary)
  'hr coordinator', 'hr specialist', 'hr business partner', 'hrbp',
  'talent acquisition', 'human resources coordinator', 'people operations',
  'hr generalist', 'hr analyst', 'hr administrator',
  // Operations / Coordinator / PM
  'project coordinator', 'program coordinator', 'operations coordinator',
  'project manager', 'program manager', 'change management',
  'administrative assistant', 'executive assistant',
  // Comms / Content
  'communications specialist', 'communications coordinator',
  'knowledge management', 'enablement specialist',
];

// === LOCATION FILTER ===
const CANADA_RE = [
  /\bcanada\b/i,
  /\bontario\b/i, /\bbritish columbia\b/i, /\balberta\b/i,
  /\bquebec\b/i,  /\bmanitoba\b/i, /\bsaskatchewan\b/i,
  /\btoronto\b/i, /\bvancouver\b/i, /\bcalgary\b/i, /\bottawa\b/i,
  /\bedmonton\b/i, /\bmontreal\b/i, /\bwinnipeg\b/i,
  /\bkitchener\b/i, /\bwaterloo\b/i, /\bmississauga\b/i,
  /\bmarkham\b/i, /\bbrampton\b/i, /\bhamilton\b/i, /\blondon, on\b/i,
  /[,\s]on[,\s)]/i, /[,\s]bc[,\s)]/i, /[,\s]ab[,\s)]/i, /[,\s]qc[,\s)]/i,
];
const REMOTE_RE = [/\bremote\b/i, /\bwork from (home|anywhere)\b/i, /\bfully remote\b/i];
const EXCLUDE_RE = [
  /\bus[- ]?only\b/i, /\bunited states only\b/i, /\busa only\b/i,
  /remote[^,]{0,20}united states/i, /remote[^,]{0,20}\bus\b/i,
  // "United States - Remote", "Remote, United States", "Remote Within the U.S."
  /\bunited states\b(?!.*\bcanada\b)/i,
  /\bu\.s\.\b/i, /\bwithin the u\.s\b/i,
  /\busa\b(?!.*\bcanada\b)/i,
  // Non-NA remote — exclude explicit non-Canada/US country mentions
  /remote\s*[-–]\s*(india|uk|europe|emea|apac|australia|latam|latin america|mexico|brazil|china|japan|korea|germany|france|spain|ireland|poland|israel)/i,
  /\bindia\b/i, /\buk\b.*\bonly\b/i, /\bunited kingdom\b/i,
  /\bemea\b/i, /\bapac\b/i, /\baustralia\b/i, /\bnew zealand\b/i,
  /\bphilippines\b/i, /\bmanila\b/i,
];

function isCanadaOrRemote(loc, country, workplaceType) {
  const s = (loc + ' ' + (country || '') + ' ' + (workplaceType || '')).trim();
  if (!s) return true; // no location data — include and let title/date filters decide
  if (EXCLUDE_RE.some(r => r.test(s))) return false;
  if (CANADA_RE.some(r => r.test(s))) return true;
  if (REMOTE_RE.some(r => r.test(s))) return true;
  // Lever workplaceType = 'remote' with no country = probably global remote, include
  if (workplaceType === 'remote' && !country) return true;
  return false;
}

function matchesTitle(title) {
  if (!title) return false;
  const t = title.toLowerCase();
  return TITLE_KEYWORDS.some(kw => t.includes(kw));
}

// === HTTP ===
function httpGet(url, timeoutMs = 8000) {
  return new Promise(resolve => {
    const req = https.get(url, { timeout: timeoutMs }, res => {
      const chunks = [];
      res.on('data', c => chunks.push(c));
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          try { resolve(JSON.parse(Buffer.concat(chunks).toString())); }
          catch { resolve(null); }
        } else resolve(null);
      });
    });
    req.on('error', () => resolve(null));
    req.on('timeout', () => { req.destroy(); resolve(null); });
  });
}

function httpPost(url, body, headers = {}, timeoutMs = 8000) {
  return new Promise(resolve => {
    const parsed = new URL(url);
    const payload = Buffer.from(body);
    const opts = {
      hostname: parsed.hostname, path: parsed.pathname + parsed.search,
      method: 'POST', timeout: timeoutMs,
      headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length, ...headers },
    };
    const req = https.request(opts, res => {
      const chunks = [];
      res.on('data', c => chunks.push(c));
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          try { resolve(JSON.parse(Buffer.concat(chunks).toString())); }
          catch { resolve(null); }
        } else resolve(null);
      });
    });
    req.on('error', () => resolve(null));
    req.on('timeout', () => { req.destroy(); resolve(null); });
    req.write(payload);
    req.end();
  });
}

// === CONCURRENCY POOL ===
async function pool(items, concurrency, fn) {
  let i = 0;
  const worker = async () => {
    while (i < items.length) {
      const item = items[i++];
      await fn(item);
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker));
}

// === CACHE COMPANY LISTS (refresh after 24h) ===
async function loadList(url, cacheFile) {
  fs.mkdirSync(path.dirname(cacheFile), { recursive: true });
  if (fs.existsSync(cacheFile)) {
    const ageH = (Date.now() - fs.statSync(cacheFile).mtimeMs) / 3600000;
    if (ageH < 24) return JSON.parse(fs.readFileSync(cacheFile, 'utf8'));
  }
  process.stdout.write(`  Downloading ${path.basename(url)}... `);
  const data = await httpGet(url, 30000);
  if (data) { fs.writeFileSync(cacheFile, JSON.stringify(data)); console.log(`${data.length} companies`); }
  else { console.log('FAILED (using cache if available)'); }
  return data || (fs.existsSync(cacheFile) ? JSON.parse(fs.readFileSync(cacheFile, 'utf8')) : []);
}

// === GREENHOUSE SCANNER ===
async function scanGreenhouse(slug, found, history) {
  const data = await httpGet(`https://boards-api.greenhouse.io/v1/boards/${slug}/jobs`);
  if (!data?.jobs?.length) return;
  for (const job of data.jobs) {
    const published = job.first_published ? new Date(job.first_published).getTime() : 0;
    if (published < cutoff) continue;
    if (!matchesTitle(job.title)) continue;
    const loc = job.location?.name || '';
    if (!isCanadaOrRemote(loc, '', '')) continue;
    const url = job.absolute_url;
    if (!url || history.has(url)) continue;
    history.add(url);
    found.push({ url, title: job.title, company: slug, location: loc, date: job.first_published?.slice(0, 10), ats: 'greenhouse' });
  }
}

// === WORKDAY SCANNER ===
function parseWorkdayPostedOn(postedOn) {
  if (!postedOn) return 0;
  if (/posted today/i.test(postedOn)) return Date.now();
  if (/posted yesterday/i.test(postedOn)) return Date.now() - 86400000;
  const m = postedOn.match(/posted (\d+)\s*\+?\s*day/i);
  if (m) return Date.now() - parseInt(m[1]) * 86400000;
  return 0; // "30+ Days Ago" or unknown → too old
}

async function scanWorkday(entry, found, history) {
  const parts = entry.split('|');
  if (parts.length < 3) return;
  const [company, instance, careerId] = parts;
  const apiUrl = `https://${company}.${instance}.myworkdayjobs.com/wday/cxs/${company}/${careerId}/jobs`;
  const limit = 20;
  let offset = 0;
  while (true) {
    const data = await httpPost(apiUrl, JSON.stringify({ limit, offset }));
    if (!data?.jobPostings?.length) break;
    for (const job of data.jobPostings) {
      const posted = parseWorkdayPostedOn(job.postedOn);
      if (posted < cutoff) continue;
      if (!matchesTitle(job.title)) continue;
      const loc = job.locationsText || '';
      if (!isCanadaOrRemote(loc, '', '')) continue;
      const url = `https://${company}.${instance}.myworkdayjobs.com${job.externalPath}`;
      if (!url || history.has(url)) continue;
      history.add(url);
      const date = new Date(posted).toISOString().slice(0, 10);
      found.push({ url, title: job.title, company, location: loc, date, ats: 'workday' });
    }
    if (data.jobPostings.length < limit) break;
    offset += limit;
  }
}

// === LEVER SCANNER ===
async function scanLever(slug, found, history) {
  const data = await httpGet(`https://api.lever.co/v0/postings/${slug}?mode=json&limit=50`);
  if (!Array.isArray(data) || !data.length) return;
  for (const job of data) {
    if ((job.createdAt || 0) < cutoff) continue;
    if (!matchesTitle(job.text)) continue;
    const loc = job.categories?.location || '';
    const country = job.country || '';
    const wt = job.workplaceType || '';
    if (!isCanadaOrRemote(loc, country, wt)) continue;
    const url = job.hostedUrl || `https://jobs.lever.co/${slug}/${job.id}`;
    if (!url || history.has(url)) continue;
    history.add(url);
    found.push({ url, title: job.text, company: slug, location: loc || country || wt, date: new Date(job.createdAt).toISOString().slice(0, 10), ats: 'lever' });
  }
}

// === LIVENESS CHECK (Playwright, sequential) ===
async function filterLive(found) {
  const { chromium } = await import('playwright');
  console.log(`\n🔎 Liveness check: ${found.length} URL(s)...`);
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();
  const live = [];
  for (const job of found) {
    try {
      const res = await page.goto(job.url, { waitUntil: 'domcontentloaded', timeout: 15000 });
      const status = res?.status() ?? 0;
      await page.waitForTimeout(1500);
      const finalUrl = page.url();
      const bodyText = await page.evaluate(() => document.body?.innerText ?? '');
      const applyControls = await page.evaluate(() =>
        Array.from(document.querySelectorAll('a,button,input[type="submit"],[role="button"]'))
          .filter(el => {
            if (el.closest('nav,header,footer')) return false;
            const s = window.getComputedStyle(el);
            return s.display !== 'none' && s.visibility !== 'hidden' && el.getClientRects().length;
          })
          .map(el => [el.innerText, el.value, el.getAttribute('aria-label')].filter(Boolean).join(' ').trim())
          .filter(Boolean)
      );
      const { result, reason } = classifyLiveness({ status, finalUrl, bodyText, applyControls });
      const icon = { active: '✅', expired: '❌', uncertain: '⚠️' }[result];
      console.log(`  ${icon} ${result.padEnd(9)} ${job.title} @ ${job.company}`);
      if (result !== 'expired') live.push(job);
    } catch {
      console.log(`  ⚠️ uncertain  ${job.title} @ ${job.company} (nav error)`);
      live.push(job); // keep on error — better to include than silently drop
    }
  }
  await browser.close();
  console.log(`  → ${live.length}/${found.length} passed liveness`);
  return live;
}

// === MAIN ===
async function main() {
  console.log(`\n🔍 scan-ats-full | since ${sinceDays}d | concurrency ${CONCURRENCY}${dryRun ? ' | DRY RUN' : ''}${LIMIT < Infinity ? ` | limit ${LIMIT}/ats` : ''}${checkLiveness ? ' | liveness ✓' : ''}`);

  const [ghSlugs, lvSlugs, wdEntries] = await Promise.all([
    loadList(GH_LIST_URL, path.join(CACHE_DIR, 'greenhouse_companies.json')),
    loadList(LV_LIST_URL, path.join(CACHE_DIR, 'lever_companies.json')),
    loadList(WD_LIST_URL, path.join(CACHE_DIR, 'workday_companies.json')),
  ]);

  // Load dedup history
  const history = new Set();
  if (fs.existsSync(HISTORY_FILE)) {
    fs.readFileSync(HISTORY_FILE, 'utf8').split('\n').forEach(l => { const u = l.split('\t')[0]; if (u) history.add(u); });
  }
  if (fs.existsSync(PIPELINE_FILE)) {
    fs.readFileSync(PIPELINE_FILE, 'utf8').split('\n').forEach(l => { const m = l.match(/https?:\/\/\S+/); if (m) history.add(m[0].replace(/\s.*$/, '')); });
  }

  const found = [];
  let done = 0;
  const total = Math.min(ghSlugs.length, LIMIT) + Math.min(lvSlugs.length, LIMIT) + Math.min(wdEntries.length, LIMIT);
  const tick = () => { done++; if (done % 200 === 0 || done === total) process.stdout.write(`  ${done}/${total} scanned, ${found.length} found\r`); };

  // Greenhouse
  process.stdout.write('\n⚙  Greenhouse...\n');
  await pool(ghSlugs.slice(0, LIMIT), CONCURRENCY, async slug => { await scanGreenhouse(slug, found, history); tick(); });

  // Lever
  process.stdout.write('\n⚙  Lever...\n');
  await pool(lvSlugs.slice(0, LIMIT), CONCURRENCY, async slug => { await scanLever(slug, found, history); tick(); });

  // Workday
  process.stdout.write('\n⚙  Workday...\n');
  await pool(wdEntries.slice(0, LIMIT), CONCURRENCY, async entry => { await scanWorkday(entry, found, history); tick(); });

  console.log(`\n\n✅ ${found.length} new matching jobs`);

  if (found.length === 0) { console.log('   Nothing new.'); return; }

  const verified = checkLiveness ? await filterLive(found) : found;
  if (verified.length === 0) { console.log('   All expired after liveness check.'); return; }

  verified.sort((a, b) => (b.date || '').localeCompare(a.date || ''));
  verified.forEach(j => console.log(`  [${j.ats.toUpperCase().padEnd(10)}] ${j.date} | ${j.title} @ ${j.company} | ${j.location}\n    ${j.url}`));

  if (!dryRun) {
    const today = new Date().toISOString().slice(0, 10);
    fs.mkdirSync(path.dirname(PIPELINE_FILE), { recursive: true });
    fs.mkdirSync(path.dirname(HISTORY_FILE), { recursive: true });
    const pipelineLines = verified.map(j => `- ${j.url} <!-- [ATS] ${j.title} @ ${j.company} | ${j.location} | ${j.date} -->`).join('\n');
    fs.appendFileSync(PIPELINE_FILE, '\n' + pipelineLines + '\n');
    const historyLines = verified.map(j => `${j.url}\t${today}\tats-full\t${j.title}\t${j.company}`).join('\n');
    fs.appendFileSync(HISTORY_FILE, '\n' + historyLines + '\n');
    console.log(`\n📝 Appended ${verified.length} URLs to pipeline.md`);

    // Write dated MD to Obsidian vault
    try {
      fs.mkdirSync(OBSIDIAN_SCAN_DIR, { recursive: true });
      const obsidianFile = path.join(OBSIDIAN_SCAN_DIR, `${today}.md`);
      const obsidianLines = [
        `# ATS Scan — ${today}`,
        `> ${verified.length} jobs | since ${sinceDays}d | ${checkLiveness ? 'liveness ✓' : 'no liveness check'}`,
        '',
        ...verified.map(j => `- [${j.title} @ ${j.company}](${j.url}) — ${j.location} | ${j.ats.toUpperCase()} | ${j.date}`),
      ].join('\n');
      fs.writeFileSync(obsidianFile, obsidianLines);
      console.log(`📓 Saved to Obsidian: ${obsidianFile}`);
    } catch (e) {
      console.warn(`⚠️  Could not write Obsidian file: ${e.message}`);
    }
  }
}

main().catch(err => { console.error(err); process.exit(1); });

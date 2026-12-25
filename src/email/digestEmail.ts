// A notification whose email is a WORK LIST rather than "something happened,
// open the dashboard": the customer-issue summary (NN.Agent.Backend
// public/task/customer_issue_digest.py) is the first. The producer puts the
// content in `data.emailDigest`:
//
//   { intro: string,
//     sections: [{ heading: string, todo: string[], facts: [label, value][] }],
//     footer: string[], more?: number }
//
// and it is rendered here into the `notification-digest` template's
// `digestHtml` / `digestText`. Everything in it is customer- or
// producer-supplied text, so every value is HTML-escaped: the email template
// renderer inserts variables raw.

export const DIGEST_TEMPLATE_SLUG = 'notification-digest';

const MAX_SECTIONS = 50;
const MAX_ITEMS = 20;
const MAX_TEXT = 1200;

export interface DigestSection {
  heading: string;
  todo: string[];
  facts: [string, string][];
}

export interface EmailDigest {
  intro: string;
  sections: DigestSection[];
  footer: string[];
  more: number;
}

function str(value: unknown, max = MAX_TEXT): string {
  if (typeof value !== 'string' && typeof value !== 'number') return '';
  const s = String(value).replace(/\s+/g, ' ').trim();
  return s.length > max ? `${s.slice(0, max - 1)}…` : s;
}

export function escapeHtml(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
    // Template placeholders in customer text must not be expanded by the renderer.
    .replace(/\{\{/g, '&#123;&#123;')
    .replace(/\}\}/g, '&#125;&#125;');
}

function plain(value: string): string {
  return value.replace(/\{\{/g, '{ {').replace(/\}\}/g, '} }');
}

/** The digest from a notification's data, or null when it isn't one / is malformed. */
export function readDigest(data: unknown): EmailDigest | null {
  const raw = (data && typeof data === 'object' ? (data as Record<string, unknown>).emailDigest : null) as
    | Record<string, unknown>
    | null
    | undefined;
  if (!raw || typeof raw !== 'object' || !Array.isArray(raw.sections)) return null;
  const sections: DigestSection[] = [];
  for (const s of (raw.sections as unknown[]).slice(0, MAX_SECTIONS)) {
    if (!s || typeof s !== 'object') continue;
    const sec = s as Record<string, unknown>;
    const heading = str(sec.heading, 300);
    if (!heading) continue;
    const todo = (Array.isArray(sec.todo) ? sec.todo : []).map((t) => str(t)).filter(Boolean).slice(0, MAX_ITEMS);
    const facts = (Array.isArray(sec.facts) ? sec.facts : [])
      .filter((f): f is unknown[] => Array.isArray(f) && f.length >= 2)
      .map((f) => [str(f[0], 80), str(f[1])] as [string, string])
      .filter(([k, v]) => k && v)
      .slice(0, MAX_ITEMS);
    sections.push({ heading, todo, facts });
  }
  if (!sections.length) return null;
  return {
    intro: str(raw.intro),
    sections,
    footer: (Array.isArray(raw.footer) ? raw.footer : []).map((t) => str(t, 3000)).filter(Boolean).slice(0, 5),
    more: Number.isFinite(Number(raw.more)) ? Math.max(0, Math.floor(Number(raw.more))) : 0,
  };
}

export function renderDigestHtml(d: EmailDigest): string {
  const cell = 'padding:5px 10px 5px 0;vertical-align:top;font-size:14px;line-height:1.45;';
  const sections = d.sections.map((s, i) => {
    const todo = s.todo.length
      ? `<p style="margin:12px 0 4px;font-size:13px;font-weight:700;color:#92400e;text-transform:uppercase;letter-spacing:0.06em;">To do</p>
<ol style="margin:0 0 12px;padding-left:22px;font-size:14px;line-height:1.5;color:#1f2937;">${s.todo
          .map((t) => `<li style="margin:0 0 4px;">${escapeHtml(t)}</li>`)
          .join('')}</ol>`
      : '';
    const facts = s.facts.length
      ? `<table role="presentation" style="border-collapse:collapse;width:100%;">${s.facts
          .map(([k, v]) => `<tr><td style="${cell}color:#6b7280;white-space:nowrap;width:1%;">${escapeHtml(k)}</td><td style="${cell}color:#111827;">${escapeHtml(v)}</td></tr>`)
          .join('')}</table>`
      : '';
    return `<div style="margin:0 0 18px;padding:18px 20px;border:1px solid #e5e7eb;border-radius:12px;background:#ffffff;">
<h3 style="margin:0;font-size:16px;line-height:1.35;color:#111827;">${i + 1}. ${escapeHtml(s.heading)}</h3>
${todo}${facts}</div>`;
  });
  const more = d.more ? `<p style="font-size:14px;color:#374151;">…and ${d.more} more on the Customer Care Board.</p>` : '';
  const intro = d.intro ? `<p style="font-size:15px;line-height:1.6;color:#1f2937;margin:0 0 18px;">${escapeHtml(d.intro)}</p>` : '';
  const footer = d.footer.map((f) => `<p style="font-size:13px;line-height:1.5;color:#4b5563;margin:8px 0;">${escapeHtml(f)}</p>`).join('');
  return `${intro}${sections.join('\n')}${more}${footer}`;
}

export function renderDigestText(d: EmailDigest): string {
  const out: string[] = [];
  if (d.intro) out.push(plain(d.intro), '');
  d.sections.forEach((s, i) => {
    out.push(`${i + 1}. ${plain(s.heading)}`);
    if (s.todo.length) {
      out.push('   To do:');
      s.todo.forEach((t) => out.push(`   - ${plain(t)}`));
    }
    s.facts.forEach(([k, v]) => out.push(`   ${plain(k)}: ${plain(v)}`));
    out.push('');
  });
  if (d.more) out.push(`…and ${d.more} more on the Customer Care Board.`, '');
  d.footer.forEach((f) => out.push(plain(f)));
  return out.join('\n').trim();
}

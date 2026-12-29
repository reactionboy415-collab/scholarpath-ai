import crypto from "crypto";

// --- 100% Environment-Driven Config ---
const KRAYA_URL = process.env.KRAYA_API_URL || "";
const KRAYA_TOKEN = process.env.KRAYA_BEARER_TOKEN || "";
const KRAYA_ORG_SLUG = process.env.KRAYA_ORG_SLUG || "";
const KRAYA_PIPELINE_ID = Number(process.env.KRAYA_PIPELINE_ID || 10664);
const KRAYA_STAGE_ID = Number(process.env.KRAYA_STAGE_ID || 165060);

const COOKIE_NAME = "sp_quota";
const COOKIE_SECRET = process.env.COOKIE_SECRET || "scholarpath-dev-secret-change-in-vercel";
const DAILY_LIMIT = Number(process.env.DAILY_LIMIT || 25);
const MAX_PER_MIN = 10;

// --- Load Balancing / Concurrency Queue ---
const MAX_CONCURRENT = 3;
let activeCount = 0;
const waitQueue = [];

const inFlight = new Map();
const resultCache = new Map();
const CACHE_TTL_MS = 10 * 60 * 1000;
const ipMap = new Map();

function getIp(req) {
  const fwd = req.headers["x-forwarded-for"];
  if (fwd) return (Array.isArray(fwd) ? fwd[0] : fwd.split(",")[0]).trim();
  return req.socket?.remoteAddress || "unknown";
}

function checkIpBurst(ip) {
  const now = Date.now();
  let arr = (ipMap.get(ip) || []).filter((t) => now - t < 60_000);
  if (arr.length >= MAX_PER_MIN) return false;
  arr.push(now);
  ipMap.set(ip, arr);
  return true;
}

function readQuota(req) {
  const raw = req.headers.cookie || "";
  const match = raw.match(new RegExp(`${COOKIE_NAME}=([^;]+)`));
  const today = new Date().toISOString().slice(0, 10);
  if (!match) return { count: 0, day: today };
  try {
    const [payload, sig] = match[1].split(".");
    const expected = crypto.createHmac("sha256", COOKIE_SECRET).update(payload).digest("base64url");
    if (sig !== expected) return { count: 0, day: today };
    const data = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    return data.day === today ? data : { count: 0, day: today };
  } catch {
    return { count: 0, day: today };
  }
}

function setQuotaCookie(res, data) {
  const payload = Buffer.from(JSON.stringify(data)).toString("base64url");
  const sig = crypto.createHmac("sha256", COOKIE_SECRET).update(payload).digest("base64url");
  res.setHeader(
    "Set-Cookie",
    `${COOKIE_NAME}=${payload}.${sig}; HttpOnly; SameSite=Lax; Path=/; Max-Age=86400${process.env.VERCEL ? "; Secure" : ""}`
  );
}

function acquireSlot() {
  if (activeCount < MAX_CONCURRENT) {
    activeCount += 1;
    return Promise.resolve();
  }
  return new Promise((resolve) => waitQueue.push(resolve));
}

function releaseSlot() {
  activeCount = Math.max(0, activeCount - 1);
  if (waitQueue.length > 0 && activeCount < MAX_CONCURRENT) {
    activeCount += 1;
    waitQueue.shift()();
  }
}

// --- Stage 1: Deterministic Education Cost & Loan EMI Engine ---
function calculatePlan({ annualTuition, annualLiving, years, familySavings, scholarships, loanRatePct, loanTenureYears, stream }) {
  const totalTuition = annualTuition * years;
  const totalLiving = annualLiving * years;
  const totalCost = totalTuition + totalLiving;
  const totalCovered = familySavings + scholarships;
  const fundingGap = Math.max(0, totalCost - totalCovered);

  const monthlyRate = (loanRatePct / 100) / 12;
  const months = loanTenureYears * 12;
  let monthlyEmi = 0;
  if (fundingGap > 0 && monthlyRate > 0) {
    monthlyEmi = (fundingGap * monthlyRate * Math.pow(1 + monthlyRate, months)) / (Math.pow(1 + monthlyRate, months) - 1);
  } else if (fundingGap > 0) {
    monthlyEmi = fundingGap / months;
  }

  const totalLoanRepayment = monthlyEmi * months;
  const totalInterest = Math.max(0, totalLoanRepayment - fundingGap);

  return {
    stream,
    years,
    totalTuition: Math.round(totalTuition),
    totalLiving: Math.round(totalLiving),
    totalCost: Math.round(totalCost),
    familySavings: Math.round(familySavings),
    scholarships: Math.round(scholarships),
    fundingGap: Math.round(fundingGap),
    loanRatePct,
    loanTenureYears,
    monthlyEmi: Math.round(monthlyEmi),
    totalInterest: Math.round(totalInterest),
    totalLoanRepayment: Math.round(totalLoanRepayment)
  };
}

// --- Stage 2: Strict Prompting for Kraya AI ---
function buildPrompt(p) {
  return [
    `ACT AS A PRACTICAL STUDENT FINANCIAL AID MENTOR.`,
    `Do NOT say "our team will share details", do NOT sell anything, do NOT promise guaranteed scholarships.`,
    `Give a crisp 4-sentence action plan for a student based ONLY on these exact numbers:`,
    `- Program/Stream: ${p.stream} (${p.years} years)`,
    `- Total Estimated Cost: ₹${p.totalCost.toLocaleString("en-IN")} (Tuition ₹${p.totalTuition.toLocaleString("en-IN")} + Living ₹${p.totalLiving.toLocaleString("en-IN")})`,
    `- Covered (Savings + Scholarships): ₹${(p.familySavings + p.scholarships).toLocaleString("en-IN")}`,
    `- Funding Gap (Loan Needed): ₹${p.fundingGap.toLocaleString("en-IN")}`,
    `- Estimated Loan EMI: ₹${p.monthlyEmi.toLocaleString("en-IN")}/month for ${p.loanTenureYears} yrs at ${p.loanRatePct}% (Interest: ₹${p.totalInterest.toLocaleString("en-IN")})`,
    `Suggest 2 practical steps to shrink the gap (merit/need scholarships, part-time work, or lower living costs).`
  ].join("\n");
}

function buildFallbackAdvice(p) {
  if (p.fundingGap === 0) {
    return `Your ${p.stream} plan (${p.years} years, total ₹${p.totalCost.toLocaleString("en-IN")}) is fully covered by savings and scholarships with no loan needed. Keep a small emergency buffer for books, exam fees, and unexpected living costs.`;
  }
  return [
    `For your ${p.stream} degree (${p.years} years), total estimated cost is ₹${p.totalCost.toLocaleString("en-IN")}, leaving a funding gap of ₹${p.fundingGap.toLocaleString("en-IN")} after savings and scholarships.`,
    `Covering this via an education loan at ${p.loanRatePct}% for ${p.loanTenureYears} years puts your estimated EMI around ₹${p.monthlyEmi.toLocaleString("en-IN")}/month (total interest ₹${p.totalInterest.toLocaleString("en-IN")}).`,
    `To shrink that gap, apply early to merit and need-based scholarships, explore campus assistantships, and compare shared housing options before borrowing.`
  ].join(" ");
}

function sanitizeReply(text, plan) {
  if (!text || text.length < 40) return buildFallbackAdvice(plan);
  if (/hamari team|confirm karke|exact details|bataungi|sales|call back/i.test(text)) {
    return buildFallbackAdvice(plan);
  }
  return text.trim();
}

async function callKrayaAI(promptText) {
  if (!KRAYA_URL || !KRAYA_TOKEN) return null;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 10000);
  try {
    const resp = await fetch(KRAYA_URL, {
      method: "POST",
      headers: {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": `Bearer ${KRAYA_TOKEN}`,
        "Origin": new URL(KRAYA_URL).origin.replace("api.", ""),
        "Referer": new URL(KRAYA_URL).origin.replace("api.", "") + "/",
        "User-Agent": "Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/158.0 Mobile Safari/537.36"
      },
      body: JSON.stringify({
        org_slug: KRAYA_ORG_SLUG,
        chat: [{ from: "other", message: promptText, timestamp: Date.now() }],
        lead: {
          name: "ScholarPath Mentor",
          pipeline_id: KRAYA_PIPELINE_ID,
          stage_id: KRAYA_STAGE_ID,
          notes: "Return a practical student financial aid action plan with zero sales filler.",
          attributes: { Course: "" }
        },
        channel: ""
      }),
      signal: controller.signal
    });
    clearTimeout(timer);
    if (!resp.ok) throw new Error(`Kraya HTTP ${resp.status}`);
    const data = await resp.json();
    return data?.reply || data?.reply_view?.body || null;
  } catch (err) {
    clearTimeout(timer);
    console.error("[ScholarPath Kraya Error]", err.message);
    return null;
  }
}

export default async function handler(req, res) {
  if (req.method === "GET") {
    const quota = readQuota(req);
    return res.status(200).json({
      ok: true,
      dailyLimit: DAILY_LIMIT,
      remaining: Math.max(0, DAILY_LIMIT - quota.count),
      queue: { active: activeCount, waiting: waitQueue.length, maxConcurrent: MAX_CONCURRENT }
    });
  }

  if (req.method !== "POST") {
    return res.status(405).json({ ok: false, error: "Method not allowed" });
  }

  const startedAt = Date.now();
  try {
    const ip = getIp(req);
    if (!checkIpBurst(ip)) {
      return res.status(429).json({ ok: false, error: "Too many requests. Please wait a few seconds." });
    }

    const quota = readQuota(req);
    if (quota.count >= DAILY_LIMIT) {
      return res.status(429).json({ ok: false, error: `Daily limit of ${DAILY_LIMIT} plans reached.` });
    }

    const body = typeof req.body === "string" ? JSON.parse(req.body || "{}") : (req.body || {});
    const input = {
      stream: String(body.stream || "B.Tech / CS").slice(0, 40),
      annualTuition: Math.max(0, Number(body.annualTuition || 150000)),
      annualLiving: Math.max(0, Number(body.annualLiving || 80000)),
      years: Math.min(6, Math.max(1, Number(body.years || 4))),
      familySavings: Math.max(0, Number(body.familySavings || 250000)),
      scholarships: Math.max(0, Number(body.scholarships || 150000)),
      loanRatePct: Math.min(18, Math.max(0, Number(body.loanRatePct ?? 9.5))),
      loanTenureYears: Math.min(15, Math.max(1, Number(body.loanTenureYears || 7)))
    };

    const plan = calculatePlan(input);
    const cacheKey = crypto.createHash("sha256").update(JSON.stringify(input)).digest("hex");

    const cached = resultCache.get(cacheKey);
    if (cached && Date.now() - cached.ts < CACHE_TTL_MS) {
      const nextQuota = { count: quota.count + 1, day: quota.day };
      setQuotaCookie(res, nextQuota);
      return res.status(200).json({
        ok: true,
        mode: `${cached.mode} + cached`,
        plan,
        aiAdvice: cached.aiAdvice,
        meta: { ms: Date.now() - startedAt, remaining: Math.max(0, DAILY_LIMIT - nextQuota.count), cached: true }
      });
    }

    let workPromise = inFlight.get(cacheKey);
    if (!workPromise) {
      workPromise = (async () => {
        await acquireSlot();
        try {
          const raw = await callKrayaAI(buildPrompt(plan));
          const aiAdvice = sanitizeReply(raw, plan);
          const mode = raw && aiAdvice === raw.trim() ? "kraya-ai" : "deterministic-fallback";
          resultCache.set(cacheKey, { aiAdvice, mode, ts: Date.now() });
          return { aiAdvice, mode };
        } finally {
          releaseSlot();
          inFlight.delete(cacheKey);
        }
      })();
      inFlight.set(cacheKey, workPromise);
    }

    const { aiAdvice, mode } = await workPromise;
    const nextQuota = { count: quota.count + 1, day: quota.day };
    setQuotaCookie(res, nextQuota);

    return res.status(200).json({
      ok: true,
      mode,
      plan,
      aiAdvice,
      meta: { ms: Date.now() - startedAt, remaining: Math.max(0, DAILY_LIMIT - nextQuota.count), cached: false }
    });
  } catch (err) {
    console.error("[ScholarPath API Error]", err);
    return res.status(500).json({ ok: false, error: "Internal server error." });
  }
}

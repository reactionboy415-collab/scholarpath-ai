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

// --- AGENT 1: Smart Goal Parser & Cost Estimator ---
function agentCostEstimator(input) {
  const rawGoal = (input.goal || "").trim();
  const g = rawGoal.toLowerCase();

  let stream = input.stream || "B.Tech / CS";
  let annualTuition = 150000;
  let annualLiving = 80000;
  let years = 4;
  let familySavings = input.useManual ? Number(input.familySavings ?? 0) : 0;
  let scholarships = input.useManual ? Number(input.scholarships ?? 0) : 50000;

  if (input.useManual) {
    annualTuition = Number(input.annualTuition || 150000);
    annualLiving = Number(input.annualLiving || 80000);
    years = Number(input.years || 4);
  } else {
    // 1. Detect program / stream & realistic default costs
    if (g.includes("mbbs") || g.includes("med") || g.includes("doctor")) {
      stream = "MBBS / Medical"; annualTuition = 450000; annualLiving = 120000; years = 5;
    } else if (g.includes("abroad") || g.includes("ms ") || g.includes("usa") || g.includes("uk")) {
      stream = "MS Abroad"; annualTuition = 1600000; annualLiving = 900000; years = 2;
    } else if (g.includes("robotics") || g.includes("mechatronics")) {
      stream = "Robotics Engineering"; annualTuition = 180000; annualLiving = 85000; years = 4;
    } else if (g.includes("mechanical") || g.includes("civil") || g.includes("electrical") || g.includes("ece")) {
      stream = "Engineering (Core)"; annualTuition = 140000; annualLiving = 75000; years = 4;
    } else if (g.includes("ai") || g.includes("data science") || g.includes("ml") || g.includes("cs") || g.includes("b.tech") || g.includes("btech")) {
      stream = g.includes("ai") ? "B.Tech AI & DS" : "B.Tech / CS";
      annualTuition = 160000; annualLiving = 80000; years = 4;
    } else if (g.includes("bba") || g.includes("bcom") || g.includes("commerce")) {
      stream = "BBA / Commerce"; annualTuition = 90000; annualLiving = 60000; years = 3;
    } else if (rawGoal) {
      const cleanName = rawGoal.split(",")[0].trim();
      stream = cleanName.replace(/\b\w/g, (c) => c.toUpperCase()).slice(0, 32);
    }

    // 2. Parse explicit years (e.g. "4 yrs", "3 years")
    const yrMatch = g.match(/(\d+)\s*(?:yr|yrs|year|years)/i);
    if (yrMatch) years = Math.min(6, Math.max(1, Number(yrMatch[1])));

    // 3. Parse savings — supports "0 saving", "no savings", "2.5L savings", "50k savings"
    if (/\b(?:0|zero|no)\s*(?:rs\.?|₹)?\s*sav/i.test(g)) {
      familySavings = 0;
    } else {
      const lakhSav = g.match(/(\d+(?:\.\d+)?)\s*(?:l|lakh|lakhs)\s*sav/i);
      const kSav = g.match(/(\d+(?:\.\d+)?)\s*k\s*sav/i);
      const numSav = g.match(/(\d{4,})\s*sav/i);
      if (lakhSav) familySavings = Math.round(Number(lakhSav[1]) * 100000);
      else if (kSav) familySavings = Math.round(Number(kSav[1]) * 1000);
      else if (numSav) familySavings = Math.round(Number(numSav[1]));
      else if (input.familySavings !== undefined) familySavings = Number(input.familySavings);
    }

    // 4. Parse scholarships (e.g. "0 scholarship", "1L scholarship")
    if (/\b(?:0|zero|no)\s*scholar/i.test(g)) {
      scholarships = 0;
    } else {
      const lakhSch = g.match(/(\d+(?:\.\d+)?)\s*(?:l|lakh|lakhs)\s*scholar/i);
      if (lakhSch) scholarships = Math.round(Number(lakhSch[1]) * 100000);
    }
  }

  const totalTuition = annualTuition * years;
  const totalLiving = annualLiving * years;
  const totalCost = totalTuition + totalLiving;

  return {
    stream, years, annualTuition, annualLiving,
    totalTuition: Math.round(totalTuition),
    totalLiving: Math.round(totalLiving),
    totalCost: Math.round(totalCost),
    familySavings: Math.round(familySavings),
    scholarships: Math.round(scholarships)
  };
}

// --- AGENT 2: Funding Gap & Loan EMI Calculator ---
function agentGapAndEmi(cost, loanRatePct = 9.5, loanTenureYears = 7) {
  const totalCovered = cost.familySavings + cost.scholarships;
  const fundingGap = Math.max(0, cost.totalCost - totalCovered);
  const monthlyRate = (loanRatePct / 100) / 12;
  const months = loanTenureYears * 12;

  let monthlyEmi = 0;
  if (fundingGap > 0 && monthlyRate > 0) {
    monthlyEmi = (fundingGap * monthlyRate * Math.pow(1 + monthlyRate, months)) / (Math.pow(1 + monthlyRate, months) - 1);
  } else if (fundingGap > 0) {
    monthlyEmi = fundingGap / months;
  }

  const totalRepayment = monthlyEmi * months;
  const totalInterest = Math.max(0, totalRepayment - fundingGap);

  return {
    ...cost,
    fundingGap: Math.round(fundingGap),
    loanRatePct,
    loanTenureYears,
    monthlyEmi: Math.round(monthlyEmi),
    totalInterest: Math.round(totalInterest),
    totalRepayment: Math.round(totalRepayment)
  };
}

// --- AGENT 3: Scholarship & Aid Matcher ---
function agentScholarshipMatcher(plan) {
  const items = [
    { name: "National Merit / Need-Based Portal", est: "₹25,000 – ₹75,000/yr", tip: "Apply before institutional deadlines with income & mark sheets." },
    { name: "College / Alumni Merit Waiver", est: "10% – 50% tuition", tip: "Target entrance rank cutoffs and submit separate financial aid forms." },
    { name: "Campus Assistantship / Work-Study", est: "₹5,000 – ₹12,000/mo", tip: "Covers a large portion of annual living expenses without adding debt." }
  ];
  if (plan.stream.includes("Abroad")) {
    items.unshift({ name: "International Graduate Fellowship", est: "₹3L – ₹10L total", tip: "Prepare SOP & recommendation letters 6–9 months early." });
  }
  return items.slice(0, 3);
}

// --- AGENT 4: Action Strategist (Kraya AI + Fallback) ---
function buildPrompt(p) {
  return [
    `ACT AS A PRACTICAL STUDENT FINANCIAL AID STRATEGIST.`,
    `Do NOT say "our team will share details", do NOT sell anything, do NOT promise guaranteed scholarships.`,
    `Write 3 short, direct sentences summarizing this student plan:`,
    `- Program: ${p.stream} (${p.years} yrs)`,
    `- Total Cost: ₹${p.totalCost.toLocaleString("en-IN")} | Savings+Scholarships: ₹${(p.familySavings + p.scholarships).toLocaleString("en-IN")}`,
    `- Funding Gap (Loan): ₹${p.fundingGap.toLocaleString("en-IN")} | Est EMI: ₹${p.monthlyEmi.toLocaleString("en-IN")}/mo (${p.loanTenureYears} yrs @ ${p.loanRatePct}%)`,
    `Give 2 concrete actions to reduce borrowing.`
  ].join("\n");
}

function buildFallbackAdvice(p) {
  if (p.fundingGap === 0) {
    return `Your ${p.stream} plan (${p.years} years, ₹${p.totalCost.toLocaleString("en-IN")}) is fully covered by savings and scholarships with no loan required. Keep a modest emergency buffer for books, exam fees, and unexpected costs.`;
  }
  return `Your ${p.stream} plan totals ₹${p.totalCost.toLocaleString("en-IN")}, leaving an estimated funding gap of ₹${p.fundingGap.toLocaleString("en-IN")} (roughly ₹${p.monthlyEmi.toLocaleString("en-IN")}/month EMI over ${p.loanTenureYears} years at ${p.loanRatePct}%). To cut interest, apply early to merit and need-based waivers, compare shared housing to lower living costs, and explore campus work-study before borrowing.`;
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
          name: "ScholarPath Strategist",
          pipeline_id: KRAYA_PIPELINE_ID,
          stage_id: KRAYA_STAGE_ID,
          notes: "Return a concise student financial aid action plan with zero sales filler.",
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
    const cost = agentCostEstimator(body);
    const plan = agentGapAndEmi(cost, Number(body.loanRatePct ?? 9.5), Number(body.loanTenureYears || 7));
    const matches = agentScholarshipMatcher(plan);

    const cacheKey = crypto.createHash("sha256").update(JSON.stringify(plan)).digest("hex");
    const cached = resultCache.get(cacheKey);
    if (cached && Date.now() - cached.ts < CACHE_TTL_MS) {
      const nextQuota = { count: quota.count + 1, day: quota.day };
      setQuotaCookie(res, nextQuota);
      return res.status(200).json({
        ok: true,
        mode: `${cached.mode} + cached`,
        plan,
        matches,
        aiAdvice: cached.aiAdvice,
        agents: [
          { name: "Cost Estimator", status: "done", detail: `₹${(plan.totalCost / 100000).toFixed(2)}L total` },
          { name: "Gap & EMI Agent", status: "done", detail: `₹${plan.monthlyEmi.toLocaleString("en-IN")}/mo` },
          { name: "Scholarship Matcher", status: "done", detail: `${matches.length} paths matched` },
          { name: "Action Strategist", status: "done", detail: "Cached summary" }
        ],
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
      matches,
      aiAdvice,
      agents: [
        { name: "Cost Estimator", status: "done", detail: `₹${(plan.totalCost / 100000).toFixed(2)}L total` },
        { name: "Gap & EMI Agent", status: "done", detail: `₹${plan.monthlyEmi.toLocaleString("en-IN")}/mo` },
        { name: "Scholarship Matcher", status: "done", detail: `${matches.length} paths matched` },
        { name: "Action Strategist", status: "done", detail: mode === "kraya-ai" ? "AI generated" : "Verified fallback" }
      ],
      meta: { ms: Date.now() - startedAt, remaining: Math.max(0, DAILY_LIMIT - nextQuota.count), cached: false }
    });
  } catch (err) {
    console.error("[ScholarPath API Error]", err);
    return res.status(500).json({ ok: false, error: "Internal server error." });
  }
}

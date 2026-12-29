// Invoked by TestDashboardBrowser with a disposable API and database.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";

const profile = await mkdtemp(join(tmpdir(), "fade-browser-"));
const next = spawn(
  process.execPath,
  ["node_modules/next/dist/bin/next", "dev", "-H", "127.0.0.1", "-p", "0"],
  { stdio: ["ignore", "pipe", "inherit"] },
);
const browser = spawn(
  process.env.CHROMIUM || "chromium",
  [
    "--headless",
    "--disable-gpu",
    "--no-first-run",
    "--remote-debugging-pipe",
    "--user-data-dir=" + profile,
  ],
  { stdio: ["ignore", "ignore", "inherit", "pipe", "pipe"] },
);
let seq = 0,
  buffer = "";
const calls = new Map();
browser.stdio[4].setEncoding("utf8").on("data", (chunk) => {
  const frames = (buffer + chunk).split("\0");
  buffer = frames.pop();
  for (const frame of frames) {
    const { id, result, error } = JSON.parse(frame);
    if (!calls.has(id)) continue;
    const { resolve, reject } = calls.get(id);
    calls.delete(id);
    if (error) reject(new Error(error.message));
    else resolve(result);
  }
});
function send(method, params = {}, sessionId) {
  return new Promise((resolve, reject) => {
    const id = ++seq;
    calls.set(id, { resolve, reject });
    browser.stdio[3].write(
      JSON.stringify({ id, method, params, sessionId }) + "\0",
    );
  });
}
const casePath = "/cases/" + process.argv[2];
async function session(base, role, destination = casePath) {
  const { browserContextId } = await send("Target.createBrowserContext");
  const { targetId } = await send("Target.createTarget", {
    url: "about:blank",
    browserContextId,
  });
  const { sessionId } = await send("Target.attachToTarget", {
    targetId,
    flatten: true,
  });
  const navigate = (path) =>
    send("Page.navigate", { url: base + path }, sessionId);
  async function evaluate(expression) {
    const reply = await send(
      "Runtime.evaluate",
      { expression, returnByValue: true },
      sessionId,
    );
    if (reply.exceptionDetails)
      throw new Error(reply.exceptionDetails.exception.description);
    return reply.result.value;
  }
  const text = () => evaluate("document.body?.innerText || ''");
  async function wait(expression, ms = 12000) {
    const end = Date.now() + ms;
    while (Date.now() < end) {
      try {
        if (await evaluate(expression)) return;
      } catch (e) {
        if (!/context|navigat/i.test(e.message)) throw e;
      }
      await sleep(150);
    }
    throw Error(
      role + " timed out waiting for " + expression + "\n" + (await text()),
    );
  }
  const visible = (label, ms) =>
    wait(
      "document.body?.innerText.includes(" + JSON.stringify(label) + ")",
      ms,
    );
  async function click(label) {
    const button =
      "[...document.querySelectorAll('button')].find(b=>b.innerText.trim()===" +
      JSON.stringify(label) +
      " && !b.disabled)";
    await wait("!!" + button);
    await evaluate(button + ".click()");
  }
  async function fill(selector, value) {
    await evaluate(`(()=>{const el=document.querySelector('${selector}');
 Object.getOwnPropertyDescriptor(Object.getPrototypeOf(el),'value').set.call(el,${JSON.stringify(value)});
 el.dispatchEvent(new Event(el.tagName==='SELECT'?'change':'input',{bubbles:true}));})()`);
  }
  await navigate("/login?next=" + destination);
  await wait("!!document.querySelector('input[name=username]')", 45000);
  await wait(
    "Object.keys(document.querySelector('input[name=username]')).some(k=>k.startsWith('__reactProps'))",
  );
  await fill("[name=username]", role === "admin" ? role : role + "1");
  await fill("[name=password]", role + "-password-123");
  await evaluate("document.querySelector('button[type=submit]').click()");
  await wait(
    "location.pathname===" +
      JSON.stringify(destination) +
      " && !!document.querySelector('main h1')",
    45000,
  );
  return { visible, text, click, fill, wait, navigate, evaluate };
}

try {
  let base;
  for await (const chunk of next.stdout.iterator({ destroyOnReturn: false })) {
    base = chunk.toString().match(/http:\/\/127\.0\.0\.1:\d+/)?.[0];
    if (base) break;
  }
  assert.ok(base);
  const analyst = await session(base, "analyst");
  await analyst.visible("Claim case");
  const lead = await session(base, "lead");
  const auditor = await session(base, "auditor");
  const admin = await session(base, "admin");
  await auditor.visible("Case details");
  assert.doesNotMatch(await auditor.text(), /Claim case|Add note/);
  const selector = ".case-actions select";
  for (const page of [analyst, auditor])
    assert.equal(
      await page.evaluate("!!document.querySelector('.case-actions select')"),
      false,
    );
  await lead.visible("Assign case");
  const refs = await lead.evaluate(
    "Array.from(document.querySelector('.case-actions select').options,o=>o.value).filter(Boolean)",
  );
  assert.equal(refs.length, 2);
  assert.ok(refs.every((ref) => ref.startsWith("usr_")));
  const second = await lead.evaluate(
    "Array.from(document.querySelector('.case-actions select').options).find(o=>o.text.startsWith('Second analyst')).value",
  );
  const first = refs.find((ref) => ref !== second);
  const assigned = (page, ref) =>
    page.wait(
      "document.querySelector('.detail-list dd')?.textContent===" +
        JSON.stringify(ref),
    );
  await lead.fill(selector, second);
  await lead.click("Assign case");
  await assigned(admin, second);
  await assigned(analyst, second);
  await admin.visible("Reassign case");
  await admin.wait(
    "document.querySelector('.case-actions select').options.length===2",
  );
  await admin.fill(selector, first);
  await admin.click("Reassign case");
  await assigned(lead, first);
  await assigned(auditor, first);
  // The analyst acts next and must hold the current case version.
  await assigned(analyst, first);
  console.log(
    "Lead assignment, admin reassignment and live ownership changes passed",
  );
  await admin.navigate("/queue");
  await admin.visible("Awaiting approval", 45000);
  await admin.evaluate("document.querySelector('a[href*=pending]').click()");
  await admin.wait("location.search.includes('pending')");
  console.log("Four sessions signed in");
  await analyst.click("Return to queue");
  await analyst.click("Claim case");
  async function resolve(page) {
    await page.visible("Record resolution");
    await page.fill(".resolution-form select", "LEGIT");
    await page.fill(
      ".resolution-form label:nth-child(2) select",
      "FALSE_POSITIVE",
    );
    await page.click("Record resolution");
  }
  await resolve(analyst);
  await lead.visible("Approve resolution");
  assert.equal(
    await lead.evaluate("!!document.querySelector('.case-actions select')"),
    false,
  );
  await auditor.visible("Awaiting a second reviewer");
  await analyst.visible("Awaiting a second reviewer");
  for (const page of [analyst, auditor])
    assert.doesNotMatch(
      await page.text(),
      /Approve resolution|Reject and return|Reopen case/,
    );
  await admin.wait("!!document.querySelector('a[href=\"" + casePath + "\"]')");
  console.log("Pending case reached reviewers and queue");
  await lead.wait("document.querySelector('form.note-form button').disabled");
  await lead.fill("form.note-form textarea", "Check supporting evidence");
  await lead.click("Reject and return to review");
  await analyst.visible("Record resolution");
  await admin.wait("!document.querySelector('a[href=\"" + casePath + "\"]')");
  await resolve(lead);
  await lead.visible("Awaiting a second reviewer");
  assert.doesNotMatch(await lead.text(), /Approve resolution/);
  await admin.wait("!!document.querySelector('a[href=\"" + casePath + "\"]')");
  await admin.navigate(casePath);
  await admin.click("Approve resolution");
  await admin.visible("Reopen case");
  await lead.visible("Reopen case");
  await auditor.wait(
    "document.querySelector('.resolution-summary') && !document.body.innerText.includes('Awaiting a second reviewer')",
  );
  assert.doesNotMatch(await auditor.text(), /Reopen case|Add note/);
  console.log(
    "Rejection, resubmission, self-approval restriction and live approval passed",
  );
} finally {
  next.kill();
  if (browser.exitCode === null) {
    browser.kill();
    await once(browser, "exit");
  }
  await rm(profile, { recursive: true, force: true, maxRetries: 3 });
}

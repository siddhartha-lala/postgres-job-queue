import { chromium } from "playwright-core";
import { AxeBuilder } from "@axe-core/playwright";
import assert from "node:assert/strict";
import { mkdir, readFile } from "node:fs/promises";
const browser = await chromium.launch({
  channel: process.env.CHANNEL || "chrome",
});
const folder = "test-results";
await mkdir(folder, { recursive: true });
try {
  const context = await browser.newContext({
    viewport: { width: 1440, height: 960 },
    reducedMotion: "reduce",
  });
  const p = await context.newPage();
  p.setDefaultTimeout(15000);
  p.on("pageerror", console.error);
  p.on("response", (r) => {
    if (!r.ok()) console.error(r.status(), r.url());
  });
  const button = (name) => p.getByRole("button", { name, exact: true });
  const snap = async (name) =>
    p.screenshot({ path: folder + "/" + name + ".png", fullPage: true });
  await p.goto(process.env.RELAY_URL || "http://127.0.0.1:8080");
  await p.waitForSelector(".node");
  await p.waitForTimeout(3800);
  await snap("desktop");
  console.log((await p.locator("body").innerText()).slice(0, 480));
  for (const [width, height] of [
    [390, 844],
    [1024, 790],
    [768, 1024],
    [320, 680],
  ]) {
    await p.setViewportSize({ width, height });
    await p.waitForTimeout(220);
    await snap("width" + width);
    assert.equal(
      await p.evaluate(() => document.documentElement.scrollWidth > innerWidth),
      false,
    );
  }
  await p.setViewportSize({ width: 1440, height: 960 });
  await button("Dark theme").click();
  await snap("dark");
  const dark = await new AxeBuilder({ page: p })
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
    .analyze();
  assert.deepEqual(
    dark.violations.map((v) => v.id),
    [],
  );
  await button("Light theme").click();
  const issues = await new AxeBuilder({ page: p })
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
    .analyze();
  console.log(
    "Accessibility checks",
    issues.violations.map((v) => [v.id, ...v.nodes.map((n) => n.target)]),
  );
  assert.deepEqual(
    issues.violations.map((v) => v.id),
    [],
  );
  if (!process.argv.includes("--quick")) {
    const url = p.url();
    await p.reload();
    await p.waitForSelector(".node");
    assert.equal(url, p.url());
    await button("Simulate fault").click();
    await button("Apply fault").click();
    await p.waitForSelector(".node.paused");
    await snap("paused");
    await p.waitForSelector(".title .completed", { timeout: 25000 });
    await p.getByText("Stale write rejected", { exact: true }).first().waitFor();
    await snap("recovered");
    await p.getByLabel("Filter by job").selectOption("PDF");
    await p.getByLabel("Search events").fill("rejected");
    assert.ok((await p.locator(".entry").count()) >= 1);
    const downloaded = p.waitForEvent("download");
    await button("Download filtered events").click();
    const events = JSON.parse(
      await readFile(await (await downloaded).path(), "utf8"),
    );
    assert.ok(events.every((e) => e.kind === "rejected"));
    assert.ok(events.some((e) => e.detail?.operation === "complete"));
    await button("New run").click();
    await p.getByText("Simulate crash", { exact: true }).click();
    await button("Start run").click();
    await p.waitForSelector(".node.crashed");
    await p.waitForSelector(".title .completed", { timeout: 25000 });
    await button("Run history").click();
    await snap("history");
    assert.equal(await p.locator(".list button").count(), 2);
    await button("Workers").click();
    await snap("workers");
    await button("Inspector").click();
    await button("Expand graph").click();
    await p.keyboard.press("Escape");
    await p.locator(".node").last().click();
    await button("Inspect").click();
    await p.locator("dialog pre").waitFor();
    assert.ok(JSON.parse(await p.locator("dialog pre").innerText()).receipt);
    await p.keyboard.press("Escape");
    console.log("Recovery, simulated crash, history and receipt checks passed");
    for (const [scenario, result] of [
      ["Transient failure", "completed"],
      ["Permanent failure", "failed"],
    ]) {
      await button("New run").click();
      await p.getByText(scenario, { exact: true }).click();
      const previous = p.url();
      await button("Start run").click();
      await p.waitForURL((u) => u.href !== previous);
      await p.waitForSelector(".title ." + result);
      if (result === "failed") await p.waitForSelector(".node.cancelled");
      else await p.getByText("2 of 3", { exact: true }).waitFor();
    }
    console.log(
      "Event filter, JSON export, retry and cancellation checks passed",
    );
  }
} finally {
  await browser.close();
}

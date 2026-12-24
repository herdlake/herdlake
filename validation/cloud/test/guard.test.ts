import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiBudget, assertTestName } from "../src/guard.ts";

test("only herdlake-test- resources may be touched", () => {
  assertTestName("herdlake-test-v4");
  for (const name of ["prod-db", "", "my-herdlake-test-x", "herdlake-test"]) {
    assert.throws(() => assertTestName(name), /refusing/);
  }
});

test("the API budget delays calls above the limit", async () => {
  const budget = new ApiBudget(2, 1000);
  const start = performance.now();
  await budget.take();
  await budget.take();
  assert.ok(performance.now() - start < 200);
  await budget.take();
  assert.ok(performance.now() - start >= 900);
});

import { describe, expect, it, vi } from "vitest";
import { untilFound } from "./retry";

describe("untilFound", () => {
  it("returns the first value found", async () => {
    const attempt = vi.fn<() => Promise<string | undefined>>();
    attempt.mockResolvedValueOnce(undefined).mockResolvedValueOnce("t1");
    await expect(untilFound(attempt, 5, 0, new AbortController().signal)).resolves.toBe("t1");
    expect(attempt).toHaveBeenCalledTimes(2);
  });

  it("gives up with null after the last attempt", async () => {
    const attempt = vi.fn(() => Promise.resolve(undefined));
    await expect(untilFound(attempt, 3, 0, new AbortController().signal)).resolves.toBeNull();
    expect(attempt).toHaveBeenCalledTimes(3);
  });

  it("stops when aborted", async () => {
    const controller = new AbortController();
    const attempt = vi.fn(() => {
      controller.abort();
      return Promise.resolve(undefined);
    });
    await expect(untilFound(attempt, 3, 10, controller.signal)).rejects.toBeDefined();
    expect(attempt).toHaveBeenCalledTimes(1);
  });
});

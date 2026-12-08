import { QueryClient, type InfiniteData } from "@tanstack/react-query";
import { describe, expect, it } from "vitest";
import type { Page } from "../api/types";
import {
  dropFromLists,
  forgetRecord,
  namesRecord,
  withoutRecord,
} from "./delete-record";

interface Row {
  id: string;
}

function pages(...ids: string[][]): InfiniteData<Page<Row>> {
  return {
    pages: ids.map((p) => ({ items: p.map((id) => ({ id })) })),
    pageParams: ids.map(() => undefined),
  };
}

describe("namesRecord", () => {
  it.each([
    [["experiments", "get", "exp_1"], true],
    [["experiments", "items", "exp_1"], true],
    [["experiments", "compare", "exp_1", ["exp_2"]], true],
    [["experiments", "compare", "exp_2", ["exp_3", "exp_1"]], true],
    [["experiments", "compare", "exp_2", ["exp_3"]], false],
    [["datasets", "items", "exp_1", null, null], true],
    [["experiments", "get", "exp_10"], false],
    [["experiments", "list", "exp_1"], false],
  ])("%j → %s", (key, names) => {
    expect(namesRecord(key, "exp_1")).toBe(names);
  });
});

describe("withoutRecord", () => {
  it("removes the record from every page", () => {
    expect(withoutRecord(pages(["a", "b"], ["c", "b"]), "b")).toEqual(
      pages(["a"], ["c"]),
    );
  });

  it("keeps an empty cache empty", () => {
    expect(withoutRecord(undefined, "b")).toBeUndefined();
  });
});

describe("cache cleanup", () => {
  it("drops the record from every list and forgets the queries that name it", async () => {
    const client = new QueryClient();
    const key = ["experiments"] as const;
    client.setQueryData([...key, "list", null], pages(["exp_1", "exp_2"]));
    client.setQueryData([...key, "list", "ds_1"], pages(["exp_1"]));
    client.setQueryData([...key, "get", "exp_1"], { id: "exp_1" });
    client.setQueryData([...key, "compare", "exp_2", ["exp_1"]], {});
    client.setQueryData([...key, "get", "exp_2"], { id: "exp_2" });
    client.setQueryData(["datasets", "get", "exp_1"], { id: "exp_1" });

    dropFromLists(client, key, "exp_1");
    expect(client.getQueryData([...key, "list", null])).toEqual(
      pages(["exp_2"]),
    );
    expect(client.getQueryData([...key, "list", "ds_1"])).toEqual(pages([]));

    await forgetRecord(client, key, "exp_1");
    expect(client.getQueryData([...key, "get", "exp_1"])).toBeUndefined();
    expect(
      client.getQueryData([...key, "compare", "exp_2", ["exp_1"]]),
    ).toBeUndefined();
    expect(client.getQueryData([...key, "get", "exp_2"])).toEqual({
      id: "exp_2",
    });
    // Another kind's queries stay, and so do the (now refreshed) lists.
    expect(client.getQueryData(["datasets", "get", "exp_1"])).toEqual({
      id: "exp_1",
    });
    expect(client.getQueryData([...key, "list", null])).toEqual(
      pages(["exp_2"]),
    );
  });
});

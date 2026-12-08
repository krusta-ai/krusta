import { describe, expect, it } from "vitest";
import { CsvError, parseCsv } from "./csv";

describe("parseCsv", () => {
  it("reads plain and quoted fields", () => {
    expect(parseCsv('input,expected\nhello,"hi, there"\r\n"say ""yes""",yes\n')).toEqual([
      ["input", "expected"],
      ["hello", "hi, there"],
      ['say "yes"', "yes"],
    ]);
  });

  it("keeps line breaks inside quotes and empty fields", () => {
    expect(parseCsv('a,b,c\n"one\ntwo",,3')).toEqual([
      ["a", "b", "c"],
      ["one\ntwo", "", "3"],
    ]);
  });

  it("drops a byte order mark and blank lines", () => {
    expect(parseCsv("\uFEFFa\n\nb\n")).toEqual([["a"], ["b"]]);
  });

  it("refuses broken quoting", () => {
    expect(() => parseCsv('a\n"open')).toThrow(CsvError);
    expect(() => parseCsv('"a"b')).toThrow(/after a closing quote/);
  });
});

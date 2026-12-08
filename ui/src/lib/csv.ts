// A small CSV reader (RFC 4180): fields separated by commas, rows by CRLF or LF, fields
// in double quotes may hold commas, line breaks and doubled quotes (`""`).

/** A CSV file that does not parse: an unclosed quote, or text right after a closing quote. */
export class CsvError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "CsvError";
  }
}

/**
 * The rows of `text`, each a list of fields. A leading byte order mark and a final line
 * break are ignored, and so are blank lines. Throws `CsvError` on malformed quoting.
 */
export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let quoted = false;
  let afterQuote = false;
  let line = 1;
  const input = text.startsWith("\uFEFF") ? text.slice(1) : text;

  const endRow = () => {
    row.push(field);
    if (!(row.length === 1 && row[0] === "")) rows.push(row);
    row = [];
    field = "";
    afterQuote = false;
  };

  for (let i = 0; i < input.length; i++) {
    const c = input.charAt(i);
    if (quoted) {
      if (c === '"') {
        if (input[i + 1] === '"') {
          field += '"';
          i++;
        } else {
          quoted = false;
          afterQuote = true;
        }
      } else {
        if (c === "\n") line++;
        field += c;
      }
      continue;
    }
    if (c === ",") {
      row.push(field);
      field = "";
      afterQuote = false;
    } else if (c === "\n" || c === "\r") {
      if (c === "\r" && input[i + 1] === "\n") i++;
      endRow();
      line++;
    } else if (afterQuote) {
      throw new CsvError(`Line ${line}: text after a closing quote.`);
    } else if (c === '"' && field === "") {
      quoted = true;
    } else {
      field += c;
    }
  }
  if (quoted) throw new CsvError(`Line ${line}: a quoted field is not closed.`);
  if (field !== "" || row.length > 0) endRow();
  return rows;
}

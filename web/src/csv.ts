import { Batch } from './types';

export function readCSV(text: string, batchColumn: string): Batch {
  const rows: string[][] = [];
  let row: string[] = [];
  let value = '';
  let quoted = false;
  const source = text.replace(/^\uFEFF/, '').replace(/\r\n?/g, '\n');
  for (let index = 0; index < source.length; index++) {
    const character = source[index];
    if (character === '"') {
      if (quoted && source[index + 1] === '"') {
        value += '"';
        index++;
      } else {
        quoted = !quoted;
      }
    } else if (!quoted && (character === ',' || character === '\n')) {
      row.push(value);
      value = '';
      if (character === '\n') {
        if (row.some(field => field.trim())) rows.push(row);
        row = [];
      }
    } else {
      value += character;
    }
  }
  if (quoted) throw new Error('CSV contains an unclosed quoted value.');
  row.push(value);
  if (row.some(field => field.trim())) rows.push(row);
  const header = rows.shift()?.map(name => name.trim()) ?? [];
  const keyName = batchColumn.trim();
  const key = header.indexOf(keyName);
  if (key < 0 || header.length < 2 || rows.length === 0) {
    throw new Error(`CSV needs a “${keyName}” key, numeric columns and at least one row.`);
  }
  if (new Set(header).size !== header.length || header.some(name => !name)) {
    throw new Error('CSV column names must be unique and non-empty.');
  }
  const batch: Batch = {
    IDs: [],
    Columns: header.filter((_, index) => index !== key).map(Name => ({Name, Values: []}))
  };
  for (const [index, cells] of rows.entries()) {
    if (cells.length !== header.length || !cells[key]?.trim()) {
      throw new Error(`CSV row ${index + 2} is missing values or a batch ID.`);
    }
    batch.IDs.push(cells[key].trim());
    let column = 0;
    for (const [cell, raw] of cells.entries()) {
      if (cell === key) continue;
      const numeric = Number(raw);
      if (!raw.trim() || !Number.isFinite(numeric)) {
        throw new Error(`CSV row ${index + 2}, column “${header[cell]}” must be numeric.`);
      }
      batch.Columns[column++].Values.push(numeric);
    }
  }
  if (new Set(batch.IDs).size !== batch.IDs.length) throw new Error('CSV contains duplicate batch IDs.');
  return batch;
}

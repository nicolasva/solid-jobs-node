'use strict';

const { InvalidArgumentError } = require('./errors');

// The scheduler of one language moves the jobs of all of them. JSON.parse keeps neither the integers beyond 2^53 nor
// the difference between 1.0 and 1: a job that is only moved keeps the text of its fields.

const SPACE = new Set([' ', '\t', '\n', '\r']);

function skipSpace(text, index) {
  let position = index;
  while (SPACE.has(text[position])) position += 1;
  return position;
}

function skipString(text, index) {
  let position = index + 1;
  while (text[position] !== '"') position += text[position] === '\\' ? 2 : 1;
  return position + 1;
}

// Returns the index after the value that starts at `index`.
function skipValue(text, index) {
  let position = index;
  let depth = 0;
  while (position < text.length) {
    const character = text[position];
    if (character === '"') {
      position = skipString(text, position);
      if (depth === 0) return position;
    } else if (character === '{' || character === '[') {
      depth += 1;
      position += 1;
    } else if (character === '}' || character === ']') {
      if (depth === 0) return position;
      depth -= 1;
      position += 1;
      if (depth === 0) return position;
    } else if (depth === 0 && (character === ',' || SPACE.has(character))) {
      return position;
    } else position += 1;
  }
  return position;
}

// Maps the fields of a JSON object to the text of their values. `text` must have been parsed before.
function fieldTexts(text) {
  const fields = new Map();
  let position = skipSpace(text, skipSpace(text, 0) + 1);
  while (text[position] !== '}') {
    const start = position;
    position = skipString(text, position);
    const name = JSON.parse(text.slice(start, position));
    position = skipSpace(text, skipSpace(text, position) + 1); // the colon
    const value = position;
    position = skipValue(text, position);
    fields.set(name, text.slice(value, position));
    position = skipSpace(text, position);
    if (text[position] === ',') position = skipSpace(text, position + 1);
  }
  return fields;
}

// Half of a surrogate pair (a text that was cut in the middle of an emoji), as JSON.stringify writes it.
const HALF_PAIR = /(?<!\\)(?:\\\\)*\\ud[89a-f][0-9a-f]{2}/;

// JSON.stringify for a job. Redis would store such a half, but its scripts could not read the job again: it would be
// lost when a worker takes it.
function jobText(value) {
  const text = JSON.stringify(value);
  if (text && text.includes('\\ud') && HALF_PAIR.test(text)) {
    throw new InvalidArgumentError('a text of the job is not valid Unicode: it has half of a surrogate pair');
  }
  return text;
}

// JSON.stringify(object), with the original text of the fields that are still those of `original`, parsed from `text`.
function stringifyLike(text, original, object) {
  const texts = fieldTexts(text);
  const fields = Object.entries(object).filter(([, value]) => value !== undefined).map(([name, value]) => {
    const encoded = jobText(value);
    const same = texts.has(name) && Object.hasOwn(original, name) && JSON.stringify(original[name]) === encoded;
    return `${JSON.stringify(name)}:${same ? texts.get(name) : encoded}`;
  });
  return `{${fields.join(',')}}`;
}

const SOURCES = new WeakMap();

// Tells `encode` the JSON text that an object comes from, and what JSON.parse has made of it.
function remember(object, source) {
  SOURCES.set(object, source);
  return object;
}

// The JSON of `object`, a job that is new or that comes (as `origin`) from a stored one.
function encode(object, origin = object) {
  const source = SOURCES.get(origin);
  return source ? stringifyLike(source.text, source.original, object) : jobText(object);
}

module.exports = { encode, fieldTexts, jobText, remember, stringifyLike };

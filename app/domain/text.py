"""Робота з українським текстом: початкові форми слів, ключ кешу, підсвічування.

Одна й та сама функція lemma() готує і тексти курсів для індексу, і запити користувачів.
Тому «аналізу даних» знаходить «аналіз даних», а «курс Python для аналізу даних»
і «аналіз даних, python курс» мають один ключ кешу.
"""
import re
import unicodedata
from functools import lru_cache
from hashlib import sha1
from html import escape

import pymorphy3

_FIXED = {w: "дані" for w in ("дані", "даних", "даним", "даними")}   # словник плутає їх із «даний» та «дан»
_morph = pymorphy3.MorphAnalyzer(lang="uk")
_WORD = re.compile(r"[\w#+'-]+", re.UNICODE)
_APOSTROPHES = str.maketrans({"’": "'", "ʼ": "'", "`": "'", "‘": "'"})
STOP_WORDS = frozenset("і й та або в у на з із до для про від за по як що це the a an and or for of in to with".split())


@lru_cache(maxsize=100_000)
def lemma(word: str) -> str:
    """Початкова форма. Іменник має перевагу над іншими частинами мови."""
    if word in _FIXED:
        return _FIXED[word]
    variants = _morph.parse(word)
    return next((v for v in variants if "NOUN" in v.tag), variants[0]).normal_form


def words(query: str) -> list[str]:
    text = unicodedata.normalize("NFC", query).lower().translate(_APOSTROPHES)
    return [w for w in _WORD.findall(text) if w not in STOP_WORDS]


def normalize(query: str) -> str:
    """Нижній регістр -> без стоп-слів -> початкова форма -> без повторів -> за алфавітом."""
    return " ".join(sorted({lemma(w) for w in words(query)}))


def cache_key(prefix: str, query: str, **params) -> str:
    tail = "|".join(f"{k}={v}" for k, v in sorted(params.items()) if v not in (None, ""))
    return f"{prefix}:{sha1(f'{normalize(query)}|{tail}'.encode()).hexdigest()}"


def lemmas(text: str) -> str:
    """Текст для індексу: слова в початковій формі, порядок і повтори зберігаються."""
    return " ".join([lemma(w) for w in words(text)])


def highlight(text: str, wanted: set[str]) -> str:
    """Обгортає знайдені слова тегом <mark>; решту тексту екранує."""
    out, last = [], 0
    for m in _WORD.finditer(text):
        if lemma(m.group().lower().translate(_APOSTROPHES)) in wanted:
            out += [escape(text[last:m.start()]), "<mark>", escape(m.group()), "</mark>"]
            last = m.end()
    return "".join(out) + escape(text[last:])


def snippets(text: str, wanted: set[str], limit: int = 2) -> list[str]:
    """Речення, у яких збіглося найбільше слів запиту."""
    scored = []
    for i, sentence in enumerate(re.split(r"(?<=[.!?])\s+", text)):
        found = {lemma(w) for w in words(sentence)} & wanted
        if found:
            scored.append((-len(found), i, sentence))
    return [highlight(s, wanted) for _, _, s in sorted(scored)[:limit]]

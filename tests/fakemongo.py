"""Small in-memory stand-in for the MongoDB operations db.py uses. Test use only."""
import copy
import sys
import types
from types import SimpleNamespace

try:
    from pymongo.errors import DuplicateKeyError
except ModuleNotFoundError:  # stub so the tests run without pymongo installed
    class DuplicateKeyError(Exception):
        pass

    root, errors = types.ModuleType("pymongo"), types.ModuleType("pymongo.errors")
    errors.DuplicateKeyError = DuplicateKeyError
    root.errors, root.AsyncMongoClient = errors, None
    root.ReturnDocument = SimpleNamespace(BEFORE=False, AFTER=True)
    sys.modules.update({"pymongo": root, "pymongo.errors": errors})


def _equals(value, wanted):
    return value == wanted or (isinstance(value, list) and wanted in value)


def matches(doc, query):
    for key, cond in query.items():
        if key == "$or":
            if not any(matches(doc, q) for q in cond):
                return False
            continue
        value = doc.get(key)
        if isinstance(cond, dict) and any(k.startswith("$") for k in cond):
            for op, arg in cond.items():
                ok = {
                    "$lt": lambda: value is not None and value < arg,
                    "$lte": lambda: value is not None and value <= arg,
                    "$gte": lambda: value is not None and value >= arg,
                    "$in": lambda: value in arg,
                    "$ne": lambda: not _equals(value, arg),
                }[op]()
                if not ok:
                    return False
        elif not _equals(value, cond):
            return False
    return True


def apply(doc, update, inserting):
    for op, fields in update.items():
        for key, arg in fields.items():
            if op == "$set" or (op == "$setOnInsert" and inserting):
                doc[key] = copy.deepcopy(arg)
            elif op == "$inc":
                doc[key] = doc.get(key, 0) + arg
            elif op == "$max":
                doc[key] = max(doc.get(key, arg), arg)
            elif op == "$addToSet" and arg not in doc.setdefault(key, []):
                doc[key].append(arg)
            elif op == "$pull":
                doc[key] = [x for x in doc.get(key, []) if x != arg]


class Cursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, key, direction=1):
        self.docs.sort(key=lambda d: d.get(key), reverse=direction < 0)
        return self

    def limit(self, n):
        self.docs = self.docs[:n]
        return self

    async def to_list(self):
        return copy.deepcopy(self.docs)


class Collection:
    def __init__(self):
        self.docs, self.unique = [], [("_id",)]

    async def create_index(self, keys, unique=False, **_):
        if unique:
            self.unique.append((keys,) if isinstance(keys, str) else tuple(k for k, _ in keys))

    def _insert(self, doc):
        for keys in self.unique:
            if all(k in doc for k in keys) and any(
                    all(d.get(k) == doc[k] for k in keys) for d in self.docs):
                raise DuplicateKeyError("duplicate")
        self.docs.append(doc)

    async def insert_one(self, doc):
        self._insert(copy.deepcopy(doc))

    def find(self, query):
        return Cursor([d for d in self.docs if matches(d, query)])

    async def find_one(self, query):
        return copy.deepcopy(next((d for d in self.docs if matches(d, query)), None))

    async def count_documents(self, query):
        return sum(matches(d, query) for d in self.docs)

    async def find_one_and_update(self, query, update, sort=None, upsert=False,
                                  return_document=False):
        found = [d for d in self.docs if matches(d, query)]
        for key, direction in reversed(sort or []):
            found.sort(key=lambda d: (d.get(key) is not None, d.get(key)), reverse=direction < 0)
        if found:
            before = copy.deepcopy(found[0])
            apply(found[0], update, False)
            return copy.deepcopy(found[0]) if return_document else before
        if not upsert:
            return None
        doc = {k: v for k, v in query.items() if not k.startswith("$")}
        apply(doc, update, True)
        self._insert(doc)
        return copy.deepcopy(doc) if return_document else None

    async def update_one(self, query, update, upsert=False):
        found = await self.find_one_and_update(query, update, upsert=upsert)
        return SimpleNamespace(matched_count=int(found is not None))

    async def update_many(self, query, update):
        found = [d for d in self.docs if matches(d, query)]
        for doc in found:
            apply(doc, update, False)
        return SimpleNamespace(modified_count=len(found))


class FakeDB(dict):
    def __missing__(self, name):
        self[name] = Collection()
        return self[name]

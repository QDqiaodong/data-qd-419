"""Two-to-four bucket migration for immutable scientific event records."""
from contextlib import closing, contextmanager
import sqlite3
from threading import Lock


class Conflict(ValueError):
    pass


def integer(value, maximum):
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError('invalid numeric key')
    return value


def event(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128:
        raise ValueError('expected diagnostic text')
    value.encode('utf-8')
    return value


class Database:
    def __init__(self, path):
        self.path = path
        with self.transaction() as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS records (
                    layout INTEGER, bucket INTEGER, id INTEGER, text TEXT NOT NULL,
                    PRIMARY KEY(layout,bucket,id)
                );
                CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), phase TEXT NOT NULL);
                INSERT OR IGNORE INTO state VALUES (1,'old');
                CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY, text TEXT NOT NULL);
            ''')

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            db.execute('PRAGMA synchronous=FULL')
            yield db


class Node(Database):
    @staticmethod
    def key(layout, bucket, key):
        if type(layout) is not int or layout not in (2, 4):
            raise ValueError('invalid layout')
        integer(key, 65535)
        if integer(bucket, layout - 1) != key % layout:
            raise ValueError('wrong bucket for key')
        return layout, bucket, key

    def put(self, layout, bucket, key, text):
        slot = self.key(layout, bucket, key)
        event(text)
        with self.transaction() as db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('INSERT OR IGNORE INTO records VALUES (?,?,?,?)', (*slot, text))
            stored = db.execute('SELECT text FROM records WHERE layout=? AND bucket=? AND id=?', slot).fetchone()
            if stored != (text,):
                raise Conflict('conflicting immutable event')
        return {'text': text}

    def get(self, layout, bucket, key):
        slot = self.key(layout, bucket, key)
        with self.transaction() as db:
            row = db.execute('SELECT text FROM records WHERE layout=? AND bucket=? AND id=?', slot).fetchone()
        if row is None:
            raise KeyError(key)
        return {'text': row[0]}


class Router(Database):
    def __init__(self, path, route):
        super().__init__(path)
        self.route = route
        self.lock = Lock()
        self.backfill = Lock()

    @staticmethod
    def phase(db):
        return db.execute('SELECT phase FROM state').fetchone()[0]

    def status(self):
        with self.transaction() as db:
            return {'phase': self.phase(db)}

    def place(self, layout, key, text=None):
        bucket = key % layout
        node = bucket if layout == 2 else bucket // 2
        return self.route(node, layout, bucket, key, text)

    def put(self, key, text):
        integer(key, 65535)
        event(text)
        with self.lock:
            with self.transaction() as db:
                phase = self.phase(db)
                prior = db.execute('SELECT text FROM records WHERE layout=0 AND bucket=0 AND id=?', (key,)).fetchone()
                if prior is not None:
                    if prior != (text,):
                        raise Conflict('conflicting immutable event')
                    return {'text': text}
                db.execute('INSERT OR IGNORE INTO pending VALUES (?,?)', (key, text))
                if db.execute('SELECT text FROM pending WHERE id=?', (key,)).fetchone() != (text,):
                    raise Conflict('different payload on pending retry')
            layouts = {'old': (2,), 'copy': (2, 4), 'new': (4,)}
            for layout in layouts[phase]:
                if self.place(layout, key, text) != {'text': text}:
                    raise Conflict('bucket did not acknowledge the event')
            with self.transaction() as db:
                db.execute('INSERT INTO records VALUES (0,0,?,?)', (key, text))
                db.execute('DELETE FROM pending WHERE id=?', (key,))
        return {'text': text}

    def get(self, key):
        integer(key, 65535)
        with self.transaction() as db:
            db.execute('BEGIN')
            phase = self.phase(db)
            row = db.execute('SELECT text FROM records WHERE layout=0 AND bucket=0 AND id=?', (key,)).fetchone()
        if row is None:
            raise KeyError(key)
        layout = 4 if phase == 'new' else 2
        result = self.place(layout, key)
        if result != {'text': row[0]}:
            raise Conflict('unexpected record from active layout')
        return {**result, 'layout': layout, 'bucket': key % layout}

    def begin(self):
        with self.lock, self.transaction() as db:
            phase = self.phase(db)
            if phase == 'old':
                db.execute("UPDATE state SET phase='copy'")
                return {'phase': 'copy'}
            return {'phase': phase}

    def migrate(self):
        with self.backfill:
            if self.status()['phase'] != 'copy':
                raise Conflict('migration has not been started')
            with self.transaction() as db:
                keys = db.execute('SELECT id,text FROM records WHERE layout=0 ORDER BY id').fetchall()
            for key, text in keys:
                self.place(4, key, text)
                if self.place(4, key) != {'text': text}:
                    raise Conflict('candidate failed readback')
            # Every write admitted since begin() has durably placed both copies.
            with self.lock, self.transaction() as db:
                db.execute("UPDATE state SET phase='new'")
            return {'phase': 'new', 'verified': len(keys)}

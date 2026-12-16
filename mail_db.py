import hashlib, os
from contextlib import closing, contextmanager
import psycopg2
from psycopg2.extras import RealDictCursor

def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


@contextmanager
def database():
    with closing(psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=8)) as db:
        with db, db.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SET LOCAL TIME ZONE 'UTC'")
            cur.execute("SET LOCAL lock_timeout='5s'")
            yield cur

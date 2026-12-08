"""Freeze redis-py's RESP3 replies for the parity scripts.

uv run --with redis python parity/gen_redis_py.py   # server: REDIS_TEST_HOST / REDIS_TEST_PORT

Writes tests/parity/redis-py.sexp: one (name steps) per script, each step
(conn kind args expected). conn is :a (commands) or :b (pub/sub); kind is
:call (send, read the reply), :send (no reply) or :push (read one push frame).
The server is FLUSHDB'd first: point it at a scratch server.
"""

import math
import os
import pathlib

import redis
from redis.exceptions import ResponseError

HOST = os.environ.get("REDIS_TEST_HOST", "127.0.0.1")
PORT = int(os.environ.get("REDIS_TEST_PORT", "6379"))
OUT = pathlib.Path(__file__).resolve().parent.parent / "tests" / "parity" / "redis-py.sexp"

LUA = "return {KEYS[1], ARGV[1], tonumber(ARGV[2]) * 2}"

SCRIPTS = {
    "strings": [
        ("call", "SET", "rp:s", "hello"),
        ("call", "GET", "rp:s"),
        ("call", "GET", "rp:missing"),
        ("call", "SET", "rp:s", "x", "NX"),
        ("call", "SET", "rp:s", "world", "GET"),
        ("call", "APPEND", "rp:s", "!"),
        ("call", "STRLEN", "rp:s"),
        ("call", "GETRANGE", "rp:s", "0", "2"),
        ("call", "MSET", "rp:a", "1", "rp:b", "ünï"),
        ("call", "MGET", "rp:a", "rp:b", "rp:missing"),
        ("call", "INCR", "rp:a"),
        ("call", "INCRBY", "rp:a", "10"),
        ("call", "DECRBY", "rp:a", "3"),
        ("call", "INCRBYFLOAT", "rp:f", "1.5"),
        ("call", "INCR", "rp:s"),
        ("call", "GETDEL", "rp:b"),
    ],
    "keys": [
        ("call", "SET", "rp:k", "v"),
        ("call", "EXISTS", "rp:k", "rp:nope", "rp:k"),
        ("call", "EXPIRE", "rp:k", "100"),
        ("call", "TTL", "rp:k"),
        ("call", "PERSIST", "rp:k"),
        ("call", "TTL", "rp:k"),
        ("call", "TYPE", "rp:k"),
        ("call", "RENAME", "rp:k", "rp:k2"),
        ("call", "TYPE", "rp:k"),
        ("call", "DEL", "rp:k2", "rp:nope"),
        ("call", "ECHO", "héllo"),
        ("call", "PING"),
    ],
    "hashes": [
        ("call", "HSET", "rp:h", "f1", "v1", "f2", "2"),
        ("call", "HGET", "rp:h", "f1"),
        ("call", "HGETALL", "rp:h"),
        ("call", "HGETALL", "rp:nohash"),
        ("call", "HMGET", "rp:h", "f1", "zz"),
        ("call", "HINCRBY", "rp:h", "f2", "5"),
        ("call", "HINCRBYFLOAT", "rp:h", "f3", "0.25"),
        ("call", "HEXISTS", "rp:h", "f1"),
        ("call", "HSETNX", "rp:h", "f1", "other"),
        ("call", "HDEL", "rp:h", "f1", "zz"),
        ("call", "HLEN", "rp:h"),
        ("call", "HKEYS", "rp:h"),
        ("call", "LPUSH", "rp:h", "x"),
    ],
    "lists": [
        ("call", "RPUSH", "rp:l", "a", "b", "c", "d"),
        ("call", "LPUSH", "rp:l", "z"),
        ("call", "LRANGE", "rp:l", "0", "-1"),
        ("call", "LINDEX", "rp:l", "1"),
        ("call", "LLEN", "rp:l"),
        ("call", "LPOP", "rp:l"),
        ("call", "RPOP", "rp:l", "2"),
        ("call", "LSET", "rp:l", "0", "A"),
        ("call", "LMOVE", "rp:l", "rp:l2", "LEFT", "RIGHT"),
        ("call", "LRANGE", "rp:l2", "0", "-1"),
        ("call", "BLPOP", "rp:l", "rp:l2", "1"),
        ("call", "LPOP", "rp:empty"),
    ],
    "sets": [
        ("call", "SADD", "rp:set", "a", "b", "c"),
        ("call", "SADD", "rp:set2", "b", "c", "d"),
        ("call", "SMEMBERS", "rp:set"),
        ("call", "SISMEMBER", "rp:set", "a"),
        ("call", "SMISMEMBER", "rp:set", "a", "x"),
        ("call", "SCARD", "rp:set"),
        ("call", "SINTER", "rp:set", "rp:set2"),
        ("call", "SUNION", "rp:set", "rp:set2"),
        ("call", "SDIFF", "rp:set", "rp:set2"),
        ("call", "SREM", "rp:set", "a", "zz"),
    ],
    "zsets": [
        ("call", "ZADD", "rp:z", "1", "a", "2.5", "b", "3", "c"),
        ("call", "ZSCORE", "rp:z", "b"),
        ("call", "ZSCORE", "rp:z", "nope"),
        ("call", "ZINCRBY", "rp:z", "2", "a"),
        ("call", "ZRANGE", "rp:z", "0", "-1"),
        ("call", "ZRANGE", "rp:z", "0", "-1", "WITHSCORES"),
        ("call", "ZRANGE", "rp:z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "2"),
        ("call", "ZRANGE", "rp:z", "0", "0", "REV", "WITHSCORES"),
        ("call", "ZRANK", "rp:z", "c"),
        ("call", "ZCOUNT", "rp:z", "2", "3"),
        ("call", "ZCARD", "rp:z"),
        ("call", "ZPOPMIN", "rp:z"),
        ("call", "ZPOPMAX", "rp:z", "2"),
        ("call", "ZADD", "rp:z2", "inf", "top"),
        ("call", "ZSCORE", "rp:z2", "top"),
    ],
    "streams": [
        ("call", "XADD", "rp:x", "1-1", "f", "v1"),
        ("call", "XADD", "rp:x", "1-2", "f", "v2", "g", "w"),
        ("call", "XADD", "rp:x", "1-1", "f", "dup"),
        ("call", "XLEN", "rp:x"),
        ("call", "XRANGE", "rp:x", "-", "+"),
        ("call", "XREVRANGE", "rp:x", "+", "-", "COUNT", "1"),
        ("call", "XREAD", "COUNT", "5", "STREAMS", "rp:x", "0"),
        ("call", "XREAD", "STREAMS", "rp:x", "$"),
        ("call", "XGROUP", "CREATE", "rp:x", "g1", "0"),
        ("call", "XGROUP", "CREATE", "rp:x", "g1", "0"),
        ("call", "XREADGROUP", "GROUP", "g1", "c1", "COUNT", "1", "STREAMS", "rp:x", ">"),
        ("call", "XPENDING", "rp:x", "g1"),
        ("call", "XACK", "rp:x", "g1", "1-1"),
        ("call", "XDEL", "rp:x", "1-2"),
        ("call", "XTRIM", "rp:x", "MAXLEN", "0"),
    ],
    "transactions": [
        ("call", "MULTI"),
        ("call", "SET", "rp:t", "1"),
        ("call", "INCR", "rp:t"),
        ("call", "LPUSH", "rp:t", "x"),
        ("call", "EXEC"),
        ("call", "WATCH", "rp:t"),
        ("call", "UNWATCH"),
        ("call", "MULTI"),
        ("call", "NOSUCHCOMMAND"),
        ("call", "EXEC"),
    ],
    "scripts": [
        ("call", "EVAL", LUA, "1", "rp:key", "arg", "21"),
        ("call", "SCRIPT", "LOAD", LUA),
        ("call", "EVAL", "return redis.call('GET', KEYS[1])", "1", "rp:nope"),
        ("call", "EVAL", "return 3.7", "0"),
        ("call", "EVAL", "return {1, 'two', {3}}", "0"),
        ("call", "EVALSHA", "0000000000000000000000000000000000000000", "0"),
        ("call", "EVAL", "return redis.error_reply('MYERR custom')", "0"),
    ],
    "pubsub": [
        ("send", "SUBSCRIBE", "rp:ch1", "rp:ch2"),
        ("push",),
        ("push",),
        ("send", "PSUBSCRIBE", "rp:p.*"),
        ("push",),
        ("call", "PUBLISH", "rp:ch1", "hello"),
        ("push",),
        ("call", "PUBLISH", "rp:p.x", "über"),
        ("push",),
        ("send", "UNSUBSCRIBE", "rp:ch1"),
        ("push",),
        ("send", "PUNSUBSCRIBE"),
        ("push",),
    ],
}


def sexp(value):
    """A redis-py reply as a tagged s-expression."""
    if isinstance(value, ResponseError):
        return "(:error %s)" % lisp_string(str(value))
    if value is None:
        return ":null"
    if isinstance(value, bool):
        return "(:bool %s)" % ("t" if value else "nil")
    if isinstance(value, int):
        return "(:int %d)" % value
    if isinstance(value, float):
        if math.isinf(value):
            return '(:double "%s")' % ("inf" if value > 0 else "-inf")
        return '(:double "%s")' % repr(value)
    if isinstance(value, str):
        return '(:str "%s")' % value.replace("\\", "\\\\").replace('"', '\\"')
    if isinstance(value, dict):
        return "(:map %s)" % " ".join("(%s %s)" % (sexp(k), sexp(v)) for k, v in value.items())
    if isinstance(value, list):
        return "(:array %s)" % " ".join(sexp(v) for v in value)
    raise TypeError(repr(value))


def lisp_string(text):
    return '"%s"' % text.replace("\\", "\\\\").replace('"', '\\"')


def run(name, steps, out):
    a = redis.Redis(host=HOST, port=PORT, protocol=3, decode_responses=True)
    b = redis.Redis(host=HOST, port=PORT, protocol=3, decode_responses=True)
    a.flushdb()
    ca = a.connection_pool.get_connection()
    cb = b.connection_pool.get_connection()
    out.write("(%s\n" % lisp_string(name))
    for step in steps:
        kind, args = step[0], step[1:]
        conn = cb if (name == "pubsub" and kind in ("send", "push")) else ca
        tag = ":b" if conn is cb else ":a"
        if kind == "send":
            conn.send_command(*args)
            expected = ":none"
        elif kind == "push":
            expected = "(:push %s)" % sexp(conn.read_response(push_request=True))
        else:
            conn.send_command(*args)
            try:
                expected = sexp(conn.read_response())
            except ResponseError as e:
                expected = sexp(e)
        out.write(" (%s :%s (%s)\n  %s)\n"
                  % (tag, kind, " ".join(lisp_string(x) for x in args), expected))
    out.write(")\n")
    a.connection_pool.release(ca)
    b.connection_pool.release(cb)
    a.close()
    b.close()


def main():
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", encoding="utf-8") as out:
        out.write(";;; Generated by parity/gen_redis_py.py (redis-py %s, RESP3). Do not edit.\n"
                  % redis.__version__)
        out.write("(\n")
        for name, steps in SCRIPTS.items():
            run(name, steps, out)
        out.write(")\n")
    print("wrote", OUT)


if __name__ == "__main__":
    main()

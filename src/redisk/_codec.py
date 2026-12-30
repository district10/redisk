"""MessagePack encoding and typed Redis keys shared by Cache and Disk."""

from typing import Any, NamedTuple, Optional

import msgpack


def full_name(func):
    """Return full name of `func` by adding the module and function name."""
    return func.__module__ + '.' + func.__qualname__


# Msgpack extension type codes.
_EXT_TUPLE = 1  # tuple, preserved as tuple on decode
_EXT_TYPE = 2  # type object, stored as 'module.qualname' (memoize typed=True)


class _TypeName(str):
    """A displayed type name that re-encodes with the original extension tag."""


def _msgpack_default(obj):
    if isinstance(obj, tuple):
        return msgpack.ExtType(_EXT_TUPLE, _dumps(list(obj)))
    if isinstance(obj, type):
        obj = _TypeName(full_name(obj))
    if isinstance(obj, _TypeName):
        return msgpack.ExtType(_EXT_TYPE, obj.encode('utf-8'))
    raise TypeError(
        'cannot msgpack-encode object of type %r; keys, values, and tags'
        ' must be msgpack-native (None, bool, int, float, str, bytes,'
        ' list, dict, tuple); encode other objects to bytes yourself'
        % type(obj).__name__
    )


def _msgpack_ext_hook(code, data):
    if code == _EXT_TUPLE:
        return tuple(_loads(data))
    if code == _EXT_TYPE:
        # Never import a type named in the cache. Preserve its wire tag so
        # an iterated memo key can be used for lookup and invalidation.
        return _TypeName(data.decode('utf-8'))
    return msgpack.ExtType(code, data)


def _dumps(obj):
    """Serialize `obj` to msgpack bytes (never pickle)."""
    try:
        return msgpack.packb(
            obj,
            default=_msgpack_default,
            strict_types=True,
            use_bin_type=True,
        )
    except (OverflowError, ValueError) as exc:
        # E.g. integers outside the 64-bit range.
        raise TypeError('cannot msgpack-encode object: %s' % exc) from exc


def _loads(data):
    """Deserialize msgpack bytes back to an object."""
    # The encoder accepts all hashable MessagePack types as map keys,
    # including numbers and tuples (decoded by the extension hook).
    return msgpack.unpackb(
        data, ext_hook=_msgpack_ext_hook, raw=False, strict_map_key=False
    )


def _encode_key(db_key, raw):
    """Encode a database key (from Disk.put) as bytes with a type tag."""
    if not raw:
        return b'm' + db_key
    if isinstance(db_key, bytes):
        return b'b' + db_key
    if isinstance(db_key, str):
        return b's' + db_key.encode('utf-8')
    if isinstance(db_key, int):
        return b'i' + str(db_key).encode('ascii')
    assert isinstance(db_key, float)
    return b'f' + repr(db_key).encode('ascii')


def _decode_key(encoded):
    """Decode bytes from `_encode_key` back to a (database key, raw) pair."""
    tag, payload = encoded[:1], encoded[1:]
    if tag == b'b':
        return payload, True
    if tag == b's':
        return payload.decode('utf-8'), True
    if tag == b'i':
        return int(payload), True
    if tag == b'f':
        return float(payload), True
    assert tag == b'm'
    return payload, False


class Record(NamedTuple):
    """The seven fields are stored as an array in this order, including in 0.2."""

    store_time: float
    expire_time: Optional[float]
    tag: Any
    size: int
    mode: int
    filename: Optional[str]
    value: Any

    def pack(self):
        return _dumps(list(self))

    @classmethod
    def unpack(cls, data):
        return cls(*_loads(data))

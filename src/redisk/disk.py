"""Inline and file-backed value storage, derived from python-diskcache."""

import codecs
import contextlib as cl
import functools as ft
import io
import json
import os
import os.path as op
import zlib

from ._codec import _dumps, _loads

MODE_NONE = 0
MODE_RAW = 1
MODE_BINARY = 2
MODE_TEXT = 3
MODE_MSGPACK = 4


class Constant(tuple):
    """Pretty display of immutable constant."""

    def __new__(cls, name):
        return tuple.__new__(cls, (name,))

    def __repr__(self):
        return '%s' % self[0]


ENOVAL = Constant('ENOVAL')
UNKNOWN = Constant('UNKNOWN')


class Disk:
    """Cache key and value serialization for Redis values and files."""

    def __init__(self, directory, min_file_size=0):
        """Initialize disk instance.

        :param str directory: directory path
        :param int min_file_size: minimum size for file use

        """
        self._directory = op.realpath(directory)
        self.min_file_size = min_file_size

    def put(self, key):
        """Convert `key` to database key and raw pair.

        :param key: key to convert
        :return: (database key, raw boolean) pair

        """
        # pylint: disable=unidiomatic-typecheck
        type_key = type(key)

        if type_key is bytes:
            return key, True
        elif (
            (type_key is str)
            or (
                type_key is int
                and -9223372036854775808 <= key <= 9223372036854775807
            )
            or (type_key is float)
        ):
            return key, True
        else:
            return _dumps(key), False

    def get(self, key, raw):
        """Convert database key and raw pair back to the original key.

        :param key: database key to convert
        :param bool raw: flag indicating raw storage
        :return: corresponding Python key

        """
        if raw:
            return key
        else:
            return _loads(key)

    def store(self, value, read, key=UNKNOWN):
        """Convert `value` to fields size, mode, filename, and value.

        Values smaller than `min_file_size` are returned inline (to be stored
        inside the Redis record); larger values are written to files.

        :param value: value to convert
        :param bool read: True when value is file-like object
        :param key: key for item (default UNKNOWN)
        :return: (size, mode, filename, value) tuple

        """
        # pylint: disable=unidiomatic-typecheck
        type_value = type(value)
        min_file_size = self.min_file_size

        if (
            (type_value is str and len(value) < min_file_size)
            or (
                type_value is int
                and -9223372036854775808 <= value <= 9223372036854775807
            )
            or (type_value is float)
        ):
            return 0, MODE_RAW, None, value
        elif type_value is bytes:
            if len(value) < min_file_size:
                return 0, MODE_RAW, None, value
            else:
                filename, full_path = self._new_file(key, value)
                self._write(full_path, io.BytesIO(value), 'xb')
                return len(value), MODE_BINARY, filename, None
        elif type_value is str:
            filename, full_path = self._new_file(key, value)
            self._write(full_path, io.StringIO(value), 'x', 'UTF-8')
            size = op.getsize(full_path)
            return size, MODE_TEXT, filename, None
        elif read:
            reader = ft.partial(value.read, 2**22)
            filename, full_path = self._new_file(key, value)
            iterator = iter(reader, b'')
            size = self._write(full_path, iterator, 'xb')
            return size, MODE_BINARY, filename, None
        else:
            result = _dumps(value)

            if len(result) < min_file_size:
                return 0, MODE_MSGPACK, None, result
            else:
                filename, full_path = self._new_file(key, value)
                self._write(full_path, io.BytesIO(result), 'xb')
                return len(result), MODE_MSGPACK, filename, None

    def _write(self, full_path, iterator, mode, encoding=None):
        full_dir, _ = op.split(full_path)

        for count in range(1, 11):
            with cl.suppress(OSError):
                os.makedirs(full_dir)

            try:
                # Another cache may have deleted the directory before
                # the file could be opened.
                writer = open(full_path, mode, encoding=encoding)
            except OSError:
                if count == 10:
                    # Give up after 10 tries to open the file.
                    raise
                continue

            with writer:
                size = 0
                for chunk in iterator:
                    size += len(chunk)
                    writer.write(chunk)
                return size

    def fetch(self, mode, filename, value, read):
        """Convert fields `mode`, `filename`, and `value` back to a value.

        :param int mode: value mode raw, binary, text, or msgpack
        :param str filename: filename of corresponding value
        :param value: inline value from the Redis record
        :param bool read: when True, return an open file handle
        :return: corresponding Python value
        :raises: IOError if the value cannot be read

        """
        # pylint: disable=consider-using-with
        if mode == MODE_RAW:
            return value
        elif mode == MODE_BINARY:
            if read:
                return open(self._path(filename), 'rb')
            else:
                with open(self._path(filename), 'rb') as reader:
                    return reader.read()
        elif mode == MODE_TEXT:
            full_path = self._path(filename)
            with open(full_path, 'r', encoding='UTF-8') as reader:
                return reader.read()
        elif mode == MODE_MSGPACK:
            if value is None:
                with open(self._path(filename), 'rb') as reader:
                    return _loads(reader.read())
            else:
                return _loads(value)

    def filename(self, key=UNKNOWN, value=UNKNOWN):
        """Return filename and full-path tuple for file storage.

        Filename will be a randomly generated 28 character hexadecimal string
        with ".val" suffixed. Two levels of sub-directories will be used to
        reduce the size of directories. On older filesystems, lookups in
        directories with many files may be slow.

        The default implementation ignores the `key` and `value` parameters.

        :param key: key for item (default UNKNOWN)
        :param value: value for item (default UNKNOWN)

        """
        # pylint: disable=unused-argument
        hex_name = codecs.encode(os.urandom(16), 'hex').decode('utf-8')
        sub_dir = op.join(hex_name[:2], hex_name[2:4])
        name = hex_name[4:] + '.val'
        filename = op.join(sub_dir, name)
        return filename, op.join(self._directory, filename)

    def _path(self, filename):
        """Resolve a canonical relative name without following nested links."""
        if (
            not isinstance(filename, str)
            or not filename
            or '\0' in filename
            or op.isabs(filename)
            or op.splitdrive(filename)[0]
        ):
            raise OSError('invalid cache filename: %r' % (filename,))
        path = op.join(self._directory, filename)
        # The root itself was resolved at construction. Any further change
        # would traverse a link or a "." / ".." path component.
        if op.realpath(path) != path:
            raise OSError('unsafe cache filename: %r' % filename)
        return path

    def _new_file(self, key, value):
        filename, full_path = self.filename(key, value)
        path = self._path(filename)
        if path != op.abspath(full_path):
            raise OSError('inconsistent cache filename: %r' % filename)
        return filename, path

    def remove(self, file_path):
        """Remove a file given by `file_path`.

        This method is cross-thread and cross-process safe. If an OSError
        occurs, it is suppressed.

        :param str file_path: relative path to file

        """
        try:
            full_path = self._path(file_path)
        except OSError:
            return

        # Suppress OSError that may occur if two caches attempt to delete the
        # same file or directory at the same time.

        with cl.suppress(OSError):
            os.remove(full_path)

        # Remove empty sub-directories, but never the root directory itself
        # (unlike os.removedirs, which would remove it too).

        root = op.abspath(self._directory)
        dirpath = op.abspath(op.dirname(full_path))

        while dirpath.startswith(root + os.sep):
            try:
                os.rmdir(dirpath)
            except OSError:
                break
            dirpath = op.dirname(dirpath)


class JSONDisk(Disk):
    """Cache key and value using JSON serialization with zlib compression."""

    def __init__(self, directory, compress_level=1, **kwargs):
        """Initialize JSON disk instance.

        Keys and values are compressed using the zlib library. The
        `compress_level` is an integer from 0 to 9 controlling the level of
        compression; 1 is fastest and produces the least compression, 9 is
        slowest and produces the most compression, and 0 is no compression.

        :param str directory: directory path
        :param int compress_level: zlib compression level (default 1)
        :param kwargs: super class arguments

        """
        self.compress_level = compress_level
        super().__init__(directory, **kwargs)

    def put(self, key):
        json_bytes = json.dumps(key).encode('utf-8')
        data = zlib.compress(json_bytes, self.compress_level)
        return super().put(data)

    def get(self, key, raw):
        data = super().get(key, raw)
        return json.loads(zlib.decompress(data).decode('utf-8'))

    def store(self, value, read, key=UNKNOWN):
        if not read:
            json_bytes = json.dumps(value).encode('utf-8')
            value = zlib.compress(json_bytes, self.compress_level)
        return super().store(value, read, key=key)

    def fetch(self, mode, filename, value, read):
        data = super().fetch(mode, filename, value, read)
        if not read:
            data = json.loads(zlib.decompress(data).decode('utf-8'))
        return data

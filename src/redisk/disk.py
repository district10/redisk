"""Inline and file-backed value storage, derived from python-diskcache."""

import contextlib as cl
import errno
import functools as ft
import json
import os
import os.path as op
import stat
import warnings
import zlib

from ._codec import _dumps, _loads, full_name

MODE_NONE = 0
MODE_RAW = 1
MODE_BINARY = 2
MODE_TEXT = 3
MODE_MSGPACK = 4


def _open_without_links(path, flags):
    """Ask the kernel to reject symlinks anywhere in the path."""
    return os.open(path, flags | os.O_NOFOLLOW_ANY)


class Constant(tuple):
    """Pretty display of immutable constant."""

    def __new__(cls, name):
        return tuple.__new__(cls, (name,))

    def __repr__(self):
        return '%s' % self[0]


ENOVAL = Constant('ENOVAL')
UNKNOWN = Constant('UNKNOWN')


class UnknownFileWarning(UserWarning):
    """Warning used by Cache.check for unknown files."""


class EmptyDirWarning(UserWarning):
    """Warning used by Cache.check for empty directories."""


class Disk:
    """Cache key and value serialization for Redis values and files."""

    def __init__(self, directory, min_file_size=0):
        """Initialize disk instance.

        :param str directory: directory path
        :param int min_file_size: minimum size for file use

        """
        self._directory = op.realpath(directory)
        # Cache creates the root first. A standalone Disk may create it
        # lazily on the first write.
        try:
            self._root = os.stat(self._directory)
        except FileNotFoundError:
            self._root = None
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
            or (type_key is int and -9223372036854775808 <= key <= 9223372036854775807)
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

        Compare encoded bytes with `min_file_size`. Binary streams always
        use files. Signed 64-bit integers and floats always stay inline.

        :param value: value to convert
        :param bool read: True when value is file-like object
        :param key: key for item (default UNKNOWN)
        :return: (size, mode, filename, value) tuple

        """
        value_type = type(value)
        if value_type is float or (value_type is int and -(2**63) <= value < 2**63):
            return 0, MODE_RAW, None, value

        if value_type is bytes or value_type is str:
            data = value if value_type is bytes else value.encode('utf-8')
            if len(data) < self.min_file_size:
                return 0, MODE_RAW, None, value
            mode = MODE_BINARY if value_type is bytes else MODE_TEXT
            chunks = (data,)
        elif read:
            mode = MODE_BINARY
            chunks = iter(ft.partial(value.read, 2**22), b'')
        else:
            data = _dumps(value)
            if len(data) < self.min_file_size:
                return 0, MODE_MSGPACK, None, data
            mode = MODE_MSGPACK
            chunks = (data,)

        filename, full_path = self._new_file(key, value)
        size = self._write(filename, full_path, chunks)
        return size, mode, filename, None

    def _write(self, filename, full_path, chunks):
        """Write one buffer or a stream and remove incomplete files on error."""
        directory = op.dirname(full_path)
        for attempt in range(10):
            try:
                os.makedirs(directory, exist_ok=True)
                writer = open(full_path, 'xb')
                break
            except OSError as exc:
                # A concurrent removal can prune a directory between mkdir
                # and open. macOS may return EINVAL for that race. EEXIST
                # from mkdir is also transient if the directory disappeared
                # before makedirs could inspect it. Never retry a file clash.
                transient = exc.errno in (errno.ENOENT, errno.EINVAL) or (
                    exc.errno == errno.EEXIST
                    and exc.filename == directory
                    and not op.isfile(directory)
                )
                if not transient or attempt == 9:
                    raise

        # Only clean up after exclusive creation succeeded. A filename
        # collision must leave the other writer's file intact.
        try:
            with writer:
                size = 0
                for chunk in chunks:
                    size += writer.write(chunk)
                return size
        except BaseException:
            self.remove(filename)
            raise

    def fetch(self, mode, filename, value, read):
        """Convert fields `mode`, `filename`, and `value` back to a value.

        :param int mode: value mode raw, binary, text, or msgpack
        :param str filename: filename of corresponding value
        :param value: inline value from the Redis record
        :param bool read: return an open handle for file-backed binary values
        :return: corresponding Python value
        :raises: IOError if the value cannot be read

        """
        # pylint: disable=consider-using-with
        if mode == MODE_RAW:
            return value
        elif mode == MODE_BINARY:
            if read:
                return self._open(filename, 'rb')
            else:
                with self._open(filename, 'rb') as reader:
                    return reader.read()
        elif mode == MODE_TEXT:
            with self._open(filename, 'r', encoding='utf-8', newline='') as reader:
                return reader.read()
        elif mode == MODE_MSGPACK:
            if value is None:
                with self._open(filename, 'rb') as reader:
                    return _loads(reader.read())
            else:
                return _loads(value)

        raise OSError('unknown storage mode: %r' % (mode,))

    def _check_size(self, record):
        """Check storage fields without loading large values into memory."""
        if type(self).fetch in (Disk.fetch, JSONDisk.fetch):
            if record.mode == MODE_RAW:
                valid = record.filename is None
            elif record.mode in (MODE_BINARY, MODE_TEXT):
                valid = record.filename is not None and record.value is None
            elif record.mode == MODE_MSGPACK:
                valid = (
                    isinstance(record.value, bytes)
                    if record.filename is None
                    else record.value is None
                )
            else:
                valid = False
            if not valid:
                raise ValueError('invalid fields for storage mode %r' % (record.mode,))

        if record.filename is None:
            return 0
        info = os.stat(self._path(record.filename))
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('offloaded value must be a regular file')
        return info.st_size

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
        hex_name = os.urandom(16).hex()
        sub_dir = op.join(hex_name[:2], hex_name[2:4])
        name = hex_name[4:] + '.val'
        filename = op.join(sub_dir, name)
        return filename, op.join(self._directory, filename)

    def _join(self, filename):
        """Accept only canonical relative filenames beneath the cache root."""
        if (
            not isinstance(filename, str)
            or not filename
            or '\0' in filename
            or op.isabs(filename)
            or op.splitdrive(filename)[0]
            or any(part in ('', '.', '..') for part in filename.split(os.sep))
        ):
            raise OSError('invalid cache filename: %r' % (filename,))
        return op.join(self._directory, filename)

    def _path(self, filename):
        """Check for symlinks when a path is needed outside open()."""
        path = self._join(filename)
        if op.realpath(path) != path:
            raise OSError('unsafe cache filename: %r' % filename)
        return path

    def _open(self, filename, mode, **options):
        # Where available, combine link checks and opening in one syscall.
        if hasattr(os, 'O_NOFOLLOW_ANY'):
            return open(
                self._join(filename), mode, opener=_open_without_links, **options
            )
        return open(self._path(filename), mode, **options)

    def _new_file(self, key, value):
        filename, full_path = self.filename(key, value)
        path = self._path(filename)
        if path != op.abspath(full_path):
            raise OSError('inconsistent cache filename: %r' % filename)
        return filename, path

    def _check_directory(self):
        """Stop repair if the original cache root is gone or redirected."""
        current = os.stat(self._directory)
        if (
            not stat.S_ISDIR(current.st_mode)
            or op.realpath(self._directory) != self._directory
            or (self._root is not None and not op.samestat(self._root, current))
        ):
            raise OSError('cache directory changed: %s' % self._directory)

    def _check_files(self, filenames, fix):
        """Find orphans, pruning directories bottom-up without removing the root."""

        def onerror(error):
            raise error

        # The Redis scan can take time. Recheck before walking the tree.
        self._check_directory()
        for directory, dirs, files in os.walk(
            self._directory, topdown=False, onerror=onerror
        ):
            for name in files:
                path = op.join(directory, name)
                if op.relpath(path, self._directory) in filenames:
                    continue
                warnings.warn('unknown file: %s' % path, UnknownFileWarning)
                if fix:
                    self._check_directory()
                    with cl.suppress(FileNotFoundError):
                        os.remove(path)

            if directory == self._directory:
                continue
            if not (dirs or files):
                warnings.warn('empty directory: %s' % directory, EmptyDirWarning)
            if fix and not os.listdir(directory):
                self._check_directory()
                os.rmdir(directory)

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

    @staticmethod
    def _json_key_default(obj):
        if isinstance(obj, type):
            return full_name(obj)
        raise TypeError('cannot JSON-encode key of type %r' % type(obj).__name__)

    def put(self, key):
        json_bytes = json.dumps(key, default=self._json_key_default).encode('utf-8')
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

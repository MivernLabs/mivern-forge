"""Find secrets with a known prefix in the files of a release.

The scan reads the bytes of every file. It decodes the text of Parquet and Arrow files and
reads the members of a ZIP that are stored without compression.
No result, position or path that it returns contains a secret.
"""

from __future__ import annotations

import io
import json
import re
import zipfile
import zlib
from bisect import bisect_right
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from itertools import accumulate
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

if TYPE_CHECKING:
    import pyarrow as pa
    from _typeshed import WriteableBuffer

# Raise this when a rule, a kind of unscanned file or a position changes its meaning.
# It is part of the identity of a finding, so a new version ends every override.
RULES_VERSION = 1


@dataclass(frozen=True)
class SecretMatch:
    """One place that looks like a secret, or one group of many places in a file."""

    rule: str
    label: str
    # As `shown_paths` gives it, without a secret that is part of the name.
    path: str
    # Such as "byte 118", "row 3, column text", "dictionary entry 3, column text", "name",
    # "name of column text" or 'member "data.pkl", byte 118'. Bytes, rows and entries count
    # from 0. A second match at the same place ends in "(2)". A group names its size and
    # its first places. No two matches of a rule in a file have the same position.
    position: str


@dataclass(frozen=True)
class NotScanned:
    """Files of one kind whose content the scan could not read as text."""

    kind: str
    paths: tuple[str, ...]


@dataclass(frozen=True)
class ScanResult:
    matches: tuple[SecretMatch, ...]
    not_scanned: tuple[NotScanned, ...]


@dataclass(frozen=True)
class _Rule:
    name: str
    label: str
    # Each pattern starts with a literal byte, because `re` then searches at over 1 GB/s.
    # Its groups hold the random part of the secret. The group `word` marks a form that
    # is short enough to turn up inside other text, so _TOKEN_START applies to it.
    # Behind a form of fixed length, the letters q and r may follow. Pickle writes them
    # behind each string, and training_args.bin is a pickle that can hold a Hub token.
    # Every repetition has an upper bound, so that no match is longer than _LONGEST_MATCH.
    patterns: tuple[re.Pattern[bytes], ...]
    # A match covers only the start of a secret that goes on to this line.
    last_line: re.Pattern[bytes] | None = None


# A line break in text, in JSON or between the quoted lines of source code.
_LINE_BREAK = rb"(?:\s|\\+[nrt]|[\"'+,#>]){1,40}"

_RULES = (
    _Rule(
        "hugging-face-token",
        "looks like a Hugging Face token (hf_...)",
        (
            re.compile(
                rb"hf_(?:oauth_([A-Za-z0-9._-]{40,2000})"
                rb"|(?P<word>[A-Za-z0-9]{34})(?![A-Za-ps-z0-9]))"
            ),
        ),
    ),
    _Rule(
        "private-key",
        "looks like a private key (-----BEGIN ... PRIVATE KEY-----)",
        # The header alone is common in code and documentation. In a key, a line of Base64
        # follows, sometimes behind headers such as Proc-Type. JSON can escape its slashes.
        (
            re.compile(
                rb"-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY(?: BLOCK)?-----"
                + _LINE_BREAK
                # A header ends at the end of its line. Another end would let the search try
                # every way to split a line with many colons.
                + rb"(?:[A-Z][A-Za-z-]{1,30}: [^\r\n\\]{0,200}(?=[\r\n\\])"
                + _LINE_BREAK
                + rb"){0,4}((?:[A-Za-z0-9+/]|\\/){32})"
            ),
        ),
        last_line=re.compile(rb"-----END [A-Z0-9 ]{0,40}PRIVATE KEY(?: BLOCK)?-----"),
    ),
    _Rule(
        "aws-access-key-id",
        "looks like an AWS access key ID (AKIA... or ASIA...)",
        # AWS ends the keys in its documentation with EXAMPLE.
        (re.compile(rb"A(?:KI|SI)A(?P<word>[A-Z2-7]{16})(?![A-Z0-9])(?<!EXAMPLE)"),),
    ),
    _Rule(
        "github-token",
        "looks like a GitHub token (ghp_..., ghs_... or github_pat_...)",
        (
            re.compile(
                rb"g(?:h[oprsu]_(?:([A-Za-z0-9]{60,255})|(?P<word>[A-Za-z0-9]{36,59}))"
                # An installation token holds the ID of the app and a JWT since 2026.
                rb"|hs_[A-Za-z0-9.]{1,40}_eyJ[A-Za-z0-9_-]{10,500}\.([A-Za-z0-9_-]{20,2000})"
                rb"(?:\.[A-Za-z0-9_-]{0,1000})?"
                rb"|ithub_pat_([A-Za-z0-9_]{82})(?![A-Za-ps-z0-9]))"
            ),
        ),
    ),
    _Rule(
        "gitlab-token",
        "looks like a GitLab access token (glpat-...)",
        (re.compile(rb"glpat-([A-Za-z0-9_-]{20}[A-Za-z0-9_.-]{0,300})"),),
    ),
    _Rule(
        "openai-or-anthropic-key",
        "looks like an OpenAI or Anthropic key (sk-...)",
        (
            re.compile(
                rb"sk-(?:ant-[a-z]{2,10}[0-9]{2}-([A-Za-z0-9_-]{80,500})"
                rb"|(?:proj|svcacct|admin)-(?P<word>[A-Za-z0-9_-]{40,500})"
                # OpenAI puts this marker in the middle of its older keys.
                rb"|([A-Za-z0-9]{20}T3BlbkFJ[A-Za-z0-9]{20})(?![A-Za-ps-z0-9]))"
            ),
        ),
    ),
    _Rule(
        "google-api-key",
        "looks like a Google API key (AIza... or AQ....)",
        (
            re.compile(
                rb"A(?:Iza(?P<word>[A-Za-z0-9_-]{35})|Q\.Ab([A-Za-z0-9_-]{48}))"
                rb"(?![A-Za-ps-z0-9_-])"
            ),
        ),
    ),
    _Rule(
        "slack-token",
        "looks like a Slack token (xoxb-..., xoxp-... or xapp-...)",
        (
            re.compile(
                rb"x(?:oxe(?:\.xox[a-z]|\.xapp)?-[0-9]-([A-Za-z0-9-]{40,500})"
                rb"|ox[a-z]-(?:[0-9]{8,16}-){1,4}([A-Za-z0-9]{16,128})"
                rb"|app-[0-9]-[A-Z0-9]{8,16}-[0-9]{8,16}-([A-Za-z0-9]{32,128}))"
            ),
        ),
    ),
    _Rule(
        "stripe-live-key",
        "looks like a Stripe live key (sk_live_... or rk_live_...)",
        (
            re.compile(rb"sk_(?:org_)?live_([A-Za-z0-9]{20,300})"),
            re.compile(rb"rk_live_([A-Za-z0-9]{20,300})"),
        ),
    ),
)

# A short form counts only if no letter or digit is directly in front. In JSON text and in
# a URL, the letters in front can belong to an escape such as \n, \u000a or %3D. The long
# forms need no such check, and in binary files a length byte in front can be a letter.
_TOKEN_START = re.compile(
    rb"(?<![A-Za-z0-9])|(?<=\\[bfnrt])|(?<=\\u[0-9A-Fa-f]{4})|(?<=%[0-9A-Fa-f]{2})"
)
# Placeholders such as hf_xxxx repeat a few characters. Of 16 random characters from an
# alphabet of 32, fewer than 6 are distinct about once in 45 million.
_FEWEST_DISTINCT = 6

_CHUNK_BYTES = 4 << 20
_LONGEST_MATCH = 4096
# The longest escape that _TOKEN_START looks at.
_LEFT_CONTEXT = 6

# A file with more matches of one rule gets a single match for the whole group.
_MOST_SINGLE_MATCHES = 10
_PLACES_IN_GROUP = 3


def scan_files(files: Mapping[str, Path | bytes]) -> ScanResult:
    """Scan files, given by their path in the release, and report what looks like a secret.

    The result depends only on the paths and the bytes. A file that cannot be read is
    reported as not scanned.
    """
    shown = shown_paths(files)
    matches: list[SecretMatch] = []
    not_scanned: defaultdict[str, list[str]] = defaultdict(list)
    for path in sorted(files):
        found = _Found()
        _scan_name(path, "name", found)
        source = files[path]
        try:
            with io.BytesIO(source) if isinstance(source, bytes) else source.open("rb") as stream:
                _scan_content(stream, "", found)
        except OSError:
            # The message of the error would name the path, which can contain a secret.
            found.not_scanned.add("file that cannot be read")
        matches.extend(found.matches(shown[path]))
        for kind in found.not_scanned:
            not_scanned[kind].append(shown[path])
    return ScanResult(
        tuple(matches),
        tuple(NotScanned(kind, tuple(paths)) for kind, paths in sorted(not_scanned.items())),
    )


def shown_paths(paths: Iterable[str]) -> dict[str, str]:
    """Map each path to the one that a scan of these files reports.

    They differ only if the path itself contains a secret. The result has no duplicates.
    """
    ordered = sorted(paths)
    shown = {path: _without_secrets(path) for path in ordered}
    taken = {path for path in ordered if shown[path] == path}
    for path in ordered:
        if shown[path] != path:
            shown[path] = _numbered(shown[path], taken)
    return shown


def _numbered(name: str, taken: set[str]) -> str:
    """Add a number to a name that is taken, and take the result."""
    free, number = name, 1
    while free in taken:
        number += 1
        free = f"{name} ({number})"
    taken.add(free)
    return free


def _without_secrets(name: str) -> str:
    data = _name_bytes(name)
    for rule in _RULES:
        for start, end in reversed(list(_spans(rule, data))):
            if rule.last_line:
                last_line = rule.last_line.search(data, end)
                if not last_line:
                    return "[secret]"
                end = last_line.end()
            data = data[:start] + b"[secret]" + data[end:]
    return data.decode("utf-8", "surrogateescape")


def _name_bytes(name: str) -> bytes:
    return name.encode("utf-8", "surrogateescape")


# Matching


def _spans(
    rule: _Rule, data: bytes, start: int = 0, stop: int | None = None
) -> Iterator[tuple[int, int]]:
    """Yield the start and end of each match that starts in data[start:stop]."""
    stop = len(data) if stop is None else stop
    for pattern in rule.patterns:
        position = start
        while (match := pattern.search(data, position)) and match.start() < stop:
            random_part = match[match.lastindex or 0]
            starts_here = match.lastgroup != "word" or _TOKEN_START.match(data, match.start())
            if starts_here and len(set(random_part)) >= _FEWEST_DISTINCT:
                yield match.span()
                position = match.end()
            else:
                position = match.start() + 1


@dataclass
class _Found:
    """Counts the matches of each rule in one file and keeps the first positions."""

    counts: Counter[str] = field(default_factory=Counter)
    first: defaultdict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    not_scanned: set[str] = field(default_factory=set)

    def add(self, rule: _Rule, start: int, position: Callable[[int], str]) -> None:
        self.counts[rule.name] += 1
        if self.counts[rule.name] <= _MOST_SINGLE_MATCHES:
            self.first[rule.name].append(position(start))

    def matches(self, path: str) -> Iterator[SecretMatch]:
        for rule in _RULES:
            taken: set[str] = set()
            positions = [_numbered(position, taken) for position in self.first[rule.name]]
            count = self.counts[rule.name]
            if count > _MOST_SINGLE_MATCHES:
                places = "; ".join(positions[:_PLACES_IN_GROUP])
                positions = [f"{count} places, first: {places}"]
            for position in positions:
                yield SecretMatch(rule.name, rule.label, path, position)


def _scan_text(text: bytes, position: Callable[[int], str], found: _Found) -> None:
    for rule in _RULES:
        for start, _ in sorted(_spans(rule, text)):
            found.add(rule, start, position)


def _scan_name(name: str, place: str, found: _Found) -> None:
    _scan_text(_name_bytes(name), lambda _: place, found)


def _scan_stream(stream: BinaryIO, place: str, found: _Found) -> None:
    """Scan the raw bytes in chunks. Each match is found once, wherever a chunk ends."""
    stream.seek(0)
    data = b""
    offset = 0  # of data[0] in the stream
    searched_to: Counter[str] = Counter()  # in the stream, for each rule
    while True:
        chunk = stream.read(_CHUNK_BYTES)
        data += chunk
        # A match that starts near the end may go on in the next chunk.
        stop = len(data) - _LONGEST_MATCH if chunk else len(data)
        for rule in _RULES:
            start = max(searched_to[rule.name] - offset, 0)
            for begin, end in sorted(_spans(rule, data, start, stop)):
                found.add(rule, offset + begin, lambda byte: f"{place}byte {byte}")
                start = end
            searched_to[rule.name] = offset + max(start, stop)
        if not chunk:
            return
        keep_from = max(stop - _LEFT_CONTEXT, 0)
        data = data[keep_from:]
        offset += keep_from


# Formats that hide text from a scan of the raw bytes

_COMPRESSED = (
    (b"\x1f\x8b\x08", "gzip"),
    (b"\x28\xb5\x2f\xfd", "zstd"),
    (b"\xfd7zXZ\x00", "xz"),
    (b"\x04\x22\x4d\x18", "lz4"),
    (b"\x02\x21\x4c\x18", "lz4"),
    (b"7z\xbc\xaf\x27\x1c", "7z"),
    (b"Rar!\x1a\x07", "rar"),
    (b"%PDF-", "PDF"),
    (b"PARE", "encrypted Parquet"),
)
_BZIP2 = re.compile(rb"BZh[1-9]1AY&SY")
# The four levels of compression, for a window of 32 KiB and no preset dictionary.
_ZLIB_HEADERS = (b"\x78\x01", b"\x78\x5e", b"\x78\x9c", b"\x78\xda")
_ZIP_HEADERS = (b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")
_HEAD_BYTES = 256


def _scan_content(stream: BinaryIO, place: str, found: _Found) -> None:
    """Scan a file or a member of a ZIP. `place` stands in front of each position."""
    stream.seek(0)
    head = stream.read(_HEAD_BYTES)
    if kind := _compression(head):
        found.not_scanned.add(kind)
    elif head.startswith(_ZIP_HEADERS):
        if _scan_zip(stream, place, found):
            return
    elif table := _table_format(head):
        if _scan_table(stream, table, place, found):
            return
    # Without a complete decoding, the raw bytes can still show a secret.
    _scan_stream(stream, place, found)


def _compression(head: bytes) -> str | None:
    for magic, kind in _COMPRESSED:
        if head.startswith(magic):
            return kind
    if _BZIP2.match(head):
        return "bzip2"
    if head.startswith(_ZLIB_HEADERS) and _is_zlib(head):
        return "zlib"
    return None


def _is_zlib(head: bytes) -> bool:
    # Ordinary text can start with "x^", but it does not decompress.
    stream = zlib.decompressobj()
    try:
        stream.decompress(head)
    except zlib.error:
        return False
    return stream.eof or len(head) == _HEAD_BYTES


def _scan_zip(stream: BinaryIO, place: str, found: _Found) -> bool:
    try:
        with zipfile.ZipFile(stream) as archive:
            members, comment = archive.infolist(), archive.comment
    except (zipfile.BadZipFile, NotImplementedError, ValueError):
        found.not_scanned.add("zip that cannot be read")
        return False
    if comment:
        _scan_stream(io.BytesIO(comment), f"{place}comment, ", found)
    for member in members:
        shown = f"member {_shown_name(member.filename)}"
        _scan_name(member.filename, f"{place}name of {shown}", found)
        if member.comment:
            _scan_stream(io.BytesIO(member.comment), f"{place}comment of {shown}, ", found)
        if not member.file_size:
            continue
        if member.flag_bits & 1:
            found.not_scanned.add("zip with encrypted members")
        elif member.compress_type != zipfile.ZIP_STORED:
            found.not_scanned.add("zip with compressed members")
        else:
            body = io.BufferedReader(_StoredMember(stream, member))
            _scan_content(body, f"{place}{shown}, ", found)
    return True


class _StoredMember(io.RawIOBase):
    """The bytes of a stored ZIP member.

    `ZipFile.open` also checks the CRC, and PyTorch can write files without a valid one.
    """

    def __init__(self, archive: BinaryIO, member: zipfile.ZipInfo) -> None:
        archive.seek(member.header_offset + 26)
        lengths = archive.read(4)  # of the name and the extra field behind the header
        self._archive = archive
        self._start = member.header_offset + 30
        self._start += sum(int.from_bytes(lengths[at : at + 2], "little") for at in (0, 2))
        self._size = member.file_size
        self._position = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._size}[whence]
        self._position = max(base + offset, 0)
        return self._position

    def readinto(self, buffer: WriteableBuffer) -> int:
        self._archive.seek(self._start + self._position)
        target = memoryview(buffer)
        data = self._archive.read(min(len(target), max(self._size - self._position, 0)))
        target[: len(data)] = data
        self._position += len(data)
        return len(data)


# Parquet and Arrow

_PARQUET = "Parquet"
_ARROW_FILE = "Arrow"
_ARROW_STREAM = "Arrow stream"
_BATCH_BYTES = 16 << 20
_MOST_BATCH_ROWS = 4096
_READ_BUFFER_BYTES = 1 << 20


def _table_format(head: bytes) -> str | None:
    if head.startswith(b"PAR1"):
        return _PARQUET
    if head.startswith(b"ARROW1\x00\x00"):
        return _ARROW_FILE
    # A stream has no name of its own. It starts with this marker and the length of its
    # schema, which is a multiple of 8. `datasets` saves its tables in this format.
    length = int.from_bytes(head[4:8], "little", signed=True)
    if head.startswith(b"\xff\xff\xff\xff") and length > 0 and length % 8 == 0:
        return _ARROW_STREAM
    return None


def _scan_table(stream: BinaryIO, table: str, place: str, found: _Found) -> bool:
    """Scan the names, metadata and values of a table. Return whether it was all decoded."""
    try:
        import pyarrow as pa
    except ModuleNotFoundError as error:
        if error.name != "pyarrow":
            raise
        found.not_scanned.add(f"{table} without pyarrow, install mivern-forge[pandas]")
        return False
    scan = _TableScan(place, found)
    stream.seek(0)
    try:
        opened = _open_parquet(stream) if table == _PARQUET else _open_arrow(stream, table)
        schema, batches = opened
        scan.scan_metadata(schema.metadata, "key-value metadata")
        for column in schema:
            scan.scan_field(column, "")
        first_row = 0
        for batch in batches:
            scan.scan_batch(batch, first_row)
            first_row += batch.num_rows
    except (pa.ArrowException, OSError, ValueError):
        # The message of the error can quote a value of the file.
        found.not_scanned.add(f"{table} that cannot be read")
        return False
    return scan.complete


def _open_parquet(stream: BinaryIO) -> tuple[pa.Schema, Iterator[pa.RecordBatch]]:
    import pyarrow.parquet as pq

    # Given the path of a file, pyarrow needs less memory than with a Python stream. Without
    # a buffer, it loads a whole column of a row group.
    source = getattr(stream, "name", stream)
    parquet = pq.ParquetFile(source, buffer_size=_READ_BUFFER_BYTES)
    metadata = parquet.metadata
    # The Arrow schema leaves out metadata that another writer added to the file.
    schema = parquet.schema_arrow.with_metadata(metadata.metadata)
    columns = [metadata.schema.column(index) for index in range(metadata.num_columns)]
    with_text = [
        index
        for index, column in enumerate(columns)
        if column.physical_type in ("BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY")
    ]
    if not with_text:
        return schema, iter(())
    row_bytes = 1
    for number in range(metadata.num_row_groups):
        group = metadata.row_group(number)
        size = sum(group.column(index).total_uncompressed_size for index in with_text)
        row_bytes = max(row_bytes, size // max(group.num_rows, 1))
    return schema, parquet.iter_batches(
        batch_size=_batch_rows(row_bytes), columns=[columns[index].path for index in with_text]
    )


def _open_arrow(stream: BinaryIO, table: str) -> tuple[pa.Schema, Iterator[pa.RecordBatch]]:
    import pyarrow as pa

    if table == _ARROW_STREAM:
        batches = reader = pa.ipc.open_stream(stream)
    else:
        reader = pa.ipc.open_file(stream)
        batches = (reader.get_batch(number) for number in range(reader.num_record_batches))
    return reader.schema, (part for batch in batches for part in _parts(batch))


def _parts(batch: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    rows = _batch_rows(batch.nbytes // max(batch.num_rows, 1))
    return (batch.slice(start, rows) for start in range(0, batch.num_rows, rows))


def _batch_rows(row_bytes: int) -> int:
    return min(max(_BATCH_BYTES // max(row_bytes, 1), 1), _MOST_BATCH_ROWS)


@dataclass
class _TableScan:
    place: str
    found: _Found
    complete: bool = True
    # The dictionary of each column that was scanned last. Batches repeat it.
    dictionaries: dict[str, pa.Array] = field(default_factory=dict)

    def scan_metadata(self, metadata: Mapping[bytes, bytes] | None, place: str) -> None:
        for key, value in (metadata or {}).items():
            _scan_text(key + b"\x00" + value, lambda _: f"{self.place}{place}", self.found)

    def scan_field(self, column: pa.Field, parent: str) -> None:
        shown = f"column {parent}{_shown_name(column.name)}"
        _scan_name(column.name, f"{self.place}name of {shown}", self.found)
        self.scan_metadata(column.metadata, f"metadata of {shown}")
        for index in range(column.type.num_fields):
            self.scan_field(column.type.field(index), f"{parent}{_shown_name(column.name)}.")

    def scan_batch(self, batch: pa.RecordBatch, first_row: int) -> None:
        for name, column in zip(batch.schema.names, batch.columns, strict=True):
            self.scan_array(column, _shown_name(name), lambda index: f"row {first_row + index}")

    def scan_array(self, array: pa.Array, column: str, place_of: Callable[[int], str]) -> None:
        """Scan the text in an array, also inside lists and structs.

        `place_of` names the row, or the entry of a dictionary, for an index in this array.
        """
        import pyarrow as pa

        kind = array.type
        if isinstance(array, pa.ExtensionArray):
            self.scan_array(array.storage, column, place_of)
        elif isinstance(array, pa.DictionaryArray):
            # A dictionary can hold entries that no row uses, for example after a filter.
            entries, last = array.dictionary, self.dictionaries.get(column)
            if last is None or not last.equals(entries):
                self.dictionaries[column] = entries
                self.scan_array(entries, column, lambda index: f"dictionary entry {index}")
        elif isinstance(array, pa.StructArray):
            for index in range(kind.num_fields):
                name = f"{column}.{_shown_name(kind.field(index).name)}"
                self.scan_array(array.field(index), name, place_of)
        elif isinstance(array, pa.ListArray | pa.LargeListArray):
            if not len(array):
                return
            offsets = array.offsets
            begin, end = offsets[0].as_py(), offsets[-1].as_py()

            def place_of_item(index: int) -> str:
                return place_of(bisect_right(offsets, begin + index, key=lambda at: at.as_py()) - 1)

            children = [(array.values, column)]
            if isinstance(array, pa.MapArray):
                children = [(array.keys, f"{column}.key"), (array.items, f"{column}.value")]
            for child, name in children:
                self.scan_array(child.slice(begin, end - begin), name, place_of_item)
        elif isinstance(array, pa.FixedSizeListArray):
            size = kind.list_size
            items = array.values.slice(array.offset * size, len(array) * size)
            self.scan_array(items, column, lambda index: place_of(index // size))
        elif _holds_text(kind):
            self.scan_values(array, column, place_of)
        elif not (
            pa.types.is_primitive(kind) or pa.types.is_null(kind) or pa.types.is_decimal(kind)
        ):
            # The full name of a nested type would show the names of its fields.
            self.found.not_scanned.add(f"type {str(kind).partition('<')[0]} in a table")
            self.complete = False

    def scan_values(self, array: pa.Array, column: str, place_of: Callable[[int], str]) -> None:
        import pyarrow as pa
        import pyarrow.compute as pc

        values = array.cast(pa.large_binary()).fill_null(b"")
        # One search over the joined values is much faster than one search for each value.
        # No rule matches across the zero byte between them.
        row = pa.ListArray.from_arrays(pa.array([0, len(values)], pa.int32()), values)
        separator = pa.scalar(b"\x00", pa.large_binary())
        # pyarrow creates its compute functions at import, so mypy does not see them.
        text = pc.binary_join(row, separator)[0].as_py()  # type: ignore[attr-defined]

        def position(start: int) -> str:
            ends = accumulate(len(value) + 1 for value in values.to_pylist())
            index = next(index for index, end in enumerate(ends) if start < end)
            return f"{self.place}{place_of(index)}, column {column}"

        _scan_text(text, position, self.found)


def _shown_name(name: str) -> str:
    """Hide secrets, and quote a name that would read like a path to a nested field."""
    shown = _without_secrets(name)
    return json.dumps(shown, ensure_ascii=False) if "." in shown or '"' in shown else shown


def _holds_text(kind: pa.DataType) -> bool:
    import pyarrow as pa

    return any(
        check(kind)
        for check in (
            pa.types.is_string,
            pa.types.is_large_string,
            pa.types.is_string_view,
            pa.types.is_binary,
            pa.types.is_large_binary,
            pa.types.is_binary_view,
            pa.types.is_fixed_size_binary,
        )
    )

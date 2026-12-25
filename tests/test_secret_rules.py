"""Find planted secrets in files. Every secret here is random and built at run time."""

from __future__ import annotations

import base64
import bz2
import gzip
import io
import json
import lzma
import pickle
import random
import string
import sys
import zipfile
import zlib
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import pytest

from mivern_forge import secret_rules
from mivern_forge.secret_rules import NotScanned, ScanResult, SecretMatch, scan_files, shown_paths

LETTERS = string.ascii_letters + string.digits
WORD = LETTERS + "_-"
RANDOM = random.Random(20261224)


def _text(length: int, alphabet: str = LETTERS) -> str:
    # The ends are letters, because a hyphen or an underscore there is not a clear end.
    middle = "".join(RANDOM.choices(alphabet, k=length - 2))
    return "".join((RANDOM.choice(string.ascii_uppercase), middle, "Q"))


def _digits(length: int) -> str:
    return "".join(RANDOM.choices("123456789", k=length))


def _jwt() -> str:
    parts = ("eyJ" + _text(60, WORD), "eyJ" + _text(300, WORD), _text(86, WORD))
    return ".".join(parts)


def _pem(kind: str, *headers: str, width: int = 64) -> str:
    body = base64.b64encode(RANDOM.randbytes(300)).decode()
    lines = [body[start : start + width] for start in range(0, len(body), width)]
    edge = "-" * 5
    begin, end = (f"{edge}{word} {kind}PRIVATE KEY{edge}" for word in ("BEGIN", "END"))
    return "\n".join((begin, *headers, *lines, end))


# Several forms for a rule are separate cases. Each value is one secret.
SECRETS = {
    "hugging-face-token": {
        "user": "hf_" + _text(34),
        "oauth": "hf_" + "oauth_" + _jwt(),
    },
    "private-key": {
        "pkcs8": _pem(""),
        "openssh": _pem("OPENSSH "),
        "short lines": _pem("", width=32),
        "encrypted rsa": _pem("RSA ", "Proc-Type: 4,ENCRYPTED", "DEK-Info: AES-128-CBC,0A1B", ""),
    },
    "aws-access-key-id": {
        "long-term": "AKIA" + _text(16, string.ascii_uppercase + "234567"),
        "temporary": "ASIA" + _text(16, string.ascii_uppercase + "234567"),
    },
    "github-token": {
        "classic": "ghp_" + _text(36),
        "oauth": "gho_" + _text(36),
        "refresh": "ghr_" + _text(76),
        "installation": "ghs_" + _text(36),
        "stateless installation": "ghs_" + _digits(7) + "_" + _jwt(),
        "fine-grained": "github_" + "pat_" + _text(22) + "_" + _text(59),
    },
    "gitlab-token": {
        "classic": "glpat-" + _text(20, WORD),
        "routable": "glpat-" + _text(44, WORD) + ".01." + _text(9),
    },
    "openai-or-anthropic-key": {
        "project": "sk-" + "proj-" + _text(74, WORD) + "T3Blbk" + "FJ" + _text(74, WORD),
        "legacy": "sk-" + _text(20) + "T3Blbk" + "FJ" + _text(20),
        "anthropic": "sk-" + "ant-api03-" + _text(95, WORD),
    },
    "google-api-key": {
        "standard": "AIza" + _text(35, WORD),
        "auth": "AQ." + "Ab" + _text(48, WORD),
    },
    "slack-token": {
        "bot": "xoxb-" + _digits(12) + "-" + _digits(13) + "-" + _text(24),
        "user": "xoxp-" + "-".join(_digits(12) for _ in range(3)) + "-" + _text(32),
        "rotating": "xoxe." + "xoxp-1-" + _text(163),
        "refresh": "xoxe-1-" + _text(146),
        "app": "xapp-1-A" + _digits(10) + "-" + _digits(13) + "-" + _text(64),
    },
    "stripe-live-key": {
        "secret": "sk_" + "live_" + _text(99),
        "restricted": "rk_" + "live_" + _text(24),
        "organization": "sk_org_" + "live_" + _text(60),
    },
}
CASES = [
    pytest.param(rule, secret, id=f"{rule}: {form}")
    for rule, forms in SECRETS.items()
    for form, secret in forms.items()
]
TOKEN = SECRETS["hugging-face-token"]["user"]
OTHER = SECRETS["github-token"]["classic"]


def _places(result: ScanResult) -> list[tuple[str, str]]:
    return [(match.rule, match.position) for match in result.matches]


def _scan(content: bytes, name: str = "file") -> ScanResult:
    return scan_files({name: content})


def _parquet(table: pa.Table, **options: object) -> bytes:
    target = io.BytesIO()
    pq.write_table(table, target, **options)
    return target.getvalue()


def _arrow_stream(table: pa.Table) -> bytes:
    target = io.BytesIO()
    with pa.ipc.new_stream(target, table.schema) as writer:
        writer.write_table(table)
    return target.getvalue()


def _assert_hidden(result: ScanResult, secret: str) -> None:
    shown = repr(result)
    # The label of a private key names the header, which is not secret.
    random_part = secret.split("-----")[2] if secret.startswith("-----") else secret
    for start in range(len(random_part) - 11):
        assert random_part[start : start + 12] not in shown


def test_every_rule_has_a_case() -> None:
    assert list(SECRETS) == [rule.name for rule in secret_rules._RULES]


@pytest.mark.parametrize(("rule", "secret"), CASES)
def test_finds_a_secret_in_text_and_json_and_binary_files(rule: str, secret: str) -> None:
    text = f"token = '{secret}'\n".encode()
    row = json.dumps({"text": f"first line\n{secret}\nlast line"}).encode() + b"\n"
    noise = random.Random(1).randbytes(100_000)
    weights = noise[:70_000] + b"\x00" + secret.encode() + b"\x00" + noise[70_000:]
    result = scan_files({"a.txt": text, "b.jsonl": row * 2, "c.bin": weights})
    starts = [
        ("a.txt", 9),
        ("b.jsonl", row.index(b"\\n") + 2),
        ("b.jsonl", len(row) + row.index(b"\\n") + 2),
        ("c.bin", 70_001),
    ]
    assert [(match.path, match.position) for match in result.matches] == [
        (path, f"byte {start}") for path, start in starts
    ]
    assert {match.rule for match in result.matches} == {rule}
    assert result.not_scanned == ()
    _assert_hidden(result, secret)


@pytest.mark.parametrize(("rule", "secret"), CASES)
def test_chunk_borders_do_not_change_the_result(
    monkeypatch: pytest.MonkeyPatch, rule: str, secret: str
) -> None:
    # With chunks of 61 bytes, a border falls inside and next to each secret. The filler
    # is longer than the part of the file that the scanner keeps for the next chunk.
    filler = b"plain words\n" * 400
    content = filler + secret.encode() + b"\n" + filler + b" " + secret.encode()
    whole = _scan(content)
    first = len(filler)
    second = first + len(secret) + 1 + len(filler) + 1
    assert _places(whole) == [(rule, f"byte {first}"), (rule, f"byte {second}")]
    monkeypatch.setattr(secret_rules, "_CHUNK_BYTES", 61)
    assert _scan(content) == whole


def test_chunk_borders_keep_what_is_in_front_of_a_token(monkeypatch: pytest.MonkeyPatch) -> None:
    # With chunks of one byte, the scanner also drops the bytes right in front of the
    # token. The text behind the token keeps it out of the last part of the file.
    monkeypatch.setattr(secret_rules, "_CHUNK_BYTES", 1)
    filler = b"plain words\n" * 400
    assert _scan(b"x" + TOKEN.encode() + b"\n" + filler) == ScanResult((), ())
    result = _scan(b"x\\u000a" + TOKEN.encode() + b"\n" + filler)
    assert _places(result) == [("hugging-face-token", "byte 7")]


@pytest.mark.parametrize(("rule", "secret"), CASES)
def test_finds_a_secret_in_compressed_parquet(rule: str, secret: str) -> None:
    rows = [f"row {number}" for number in range(3000)]
    rows[2500] = f"my key is {secret} ok"
    content = _parquet(pa.table({"text": rows}), compression="zstd")
    result = _scan(content, "data.parquet")
    assert _places(result) == [(rule, "row 2500, column text")]
    assert result.not_scanned == ()
    _assert_hidden(result, secret)


@pytest.mark.parametrize(
    ("rule", "secret"),
    [case for case in CASES if "private-key" not in str(case.id)],
)
def test_a_secret_in_a_file_name_is_found_and_not_shown(rule: str, secret: str) -> None:
    path = f"logs/run_{secret}/config.json"
    result = scan_files({path: b"{}", "README.md": b"text"})
    assert [(match.rule, match.position) for match in result.matches] == [(rule, "name")]
    assert result.matches[0].path == shown_paths([path])[path] == "logs/run_[secret]/config.json"
    _assert_hidden(result, secret)


@pytest.mark.parametrize("form", SECRETS["private-key"])
@pytest.mark.parametrize("complete", [True, False])
def test_no_line_of_a_private_key_in_a_name_is_shown(form: str, complete: bool) -> None:
    key = SECRETS["private-key"][form]
    if not complete:
        key = key.partition("-----END")[0]
    result = scan_files({f"a {key} b": _parquet(pa.table({f"c {key} d": ["text"]}))})
    shown = "a [secret] b" if complete else "[secret]"
    column = "c [secret] d" if complete else "[secret]"
    assert {match.path for match in result.matches} == {shown}
    assert [match.position for match in result.matches] == ["name", f"name of column {column}"]
    _assert_hidden(result, key + "-----")


@pytest.mark.parametrize("line_break", ["\r\n", "\\n", "\\\\n", "\\n' +\n    '", "\n# "])
def test_finds_a_private_key_however_its_lines_are_joined(line_break: str) -> None:
    # PHP escapes the slashes of a key in JSON.
    key = SECRETS["private-key"]["encrypted rsa"].replace("/", "\\/")
    text = key.replace("\n", line_break).encode()
    assert _places(_scan(b"key: " + text)) == [("private-key", "byte 5")]


def test_finds_a_private_key_on_one_line() -> None:
    # An environment variable often holds a key with spaces in place of the line breaks.
    text = SECRETS["private-key"]["pkcs8"].replace("\n", " ").encode()
    assert _places(_scan(b"KEY=" + text)) == [("private-key", "byte 4")]


def test_shown_paths_stay_distinct() -> None:
    plain = ["b.txt", "[secret].txt"]
    named = sorted((f"{TOKEN}.txt", f"{OTHER}.txt"))
    shown = shown_paths([*named, *plain])
    assert {path: shown[path] for path in plain} == {path: path for path in plain}
    assert [shown[path] for path in named] == ["[secret].txt (2)", "[secret].txt (3)"]


@pytest.mark.parametrize(
    "text",
    [
        "hf_" + "x" * 34,
        "hf_" + _text(33),
        "hf_" + _text(35),
        "shf_" + _text(34),
        "AKIA" + "IOSFODNN7" + "EXAMPLE",
        "AKIA" + "X" * 16,
        "ghp_" + "0" * 36,
        "glpat-" + "x" * 20,
        "sk-" + "ant-api03-" + "x" * 95,
        "desk-" + "proj-" + _text(74),
        "sk-" + _text(48),
        "sk_" + "test_" + _text(24),
        "pk_" + "live_" + _text(24),
        "xoxb-your-token-goes-here-please",
        "-----BEGIN " + "PRIVATE KEY-----\n...\n-----END " + "PRIVATE KEY-----",
        "-----BEGIN " + "PUBLIC KEY-----\n" + _text(64),
        "if '-----BEGIN " + "RSA PRIVATE KEY-----' in text: raise ValueError(text)",
        "-----BEGIN " + "PRIVATE KEY----- is the header, see docs/" + _text(60),
    ],
)
def test_placeholders_and_similar_text_do_not_match(text: str) -> None:
    assert _scan(f"value: {text}\n".encode()) == ScanResult((), ())


def test_random_bytes_do_not_match() -> None:
    assert _scan(b"\x01" + random.Random(2).randbytes(20_000_000)) == ScanResult((), ())


@pytest.mark.parametrize("before", ["\\n", "\\t", "\\u000a", "%3D", "=", "_", "/", "é"])
def test_a_token_starts_behind_an_escape_or_a_separator(before: str) -> None:
    text = f"x{before}".encode()
    assert _places(_scan(text + TOKEN.encode())) == [("hugging-face-token", f"byte {len(text)}")]


@pytest.mark.parametrize("protocol", [2, 4])
@pytest.mark.parametrize(("rule", "secret"), CASES)
def test_finds_a_secret_in_a_pickle(rule: str, secret: str, protocol: int) -> None:
    # Pickle writes the length of a string in front of it, and in protocol 2 the letter q
    # or r and a counter behind it. The length and the counter can be letters too.
    for others in (0, 70, 300):
        arguments = {f"argument {number}": number for number in range(others)}
        content = pickle.dumps({**arguments, "hub_token": secret, "last": None}, protocol)
        assert [match.rule for match in _scan(content).matches] == [rule]


def test_many_matches_of_a_rule_give_one_match_for_the_file() -> None:
    tokens = ["hf_" + _text(34) for _ in range(500)]
    rows = [f"{number} {tokens[number % 500]}" for number in range(50_000)]
    result = _scan(_parquet(pa.table({"text": rows})))
    group = "50000 places, first: row 0, column text; row 1, column text; row 2, column text"
    assert _places(result) == [("hugging-face-token", group)]


def test_groups_only_the_rule_with_many_matches() -> None:
    content = b"".join(f"{TOKEN}\n".encode() for _ in range(10)) + OTHER.encode()
    step = len(TOKEN) + 1
    single = [("hugging-face-token", f"byte {number * step}") for number in range(10)]
    other = ("github-token", f"byte {10 * step}")
    assert _places(_scan(content)) == [*single, other]
    group = f"11 places, first: byte 0; byte {step}; byte {2 * step}"
    more = content + b"\n" + TOKEN.encode()
    assert _places(_scan(more)) == [("hugging-face-token", group), other]


def test_finds_nested_and_dictionary_values_with_their_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(secret_rules, "_MOST_BATCH_ROWS", 700)
    count = 3000

    def column(value: object, empty: object, at: int) -> list[object]:
        return [value if row == at else empty for row in range(count)]

    message = [{"role": "user", "content": "hello"}, {"role": "assistant", "content": TOKEN}]
    table = pa.table(
        {
            "messages": column(message, [], 2100),
            "deep": column([["a"], None, ["b", TOKEN]], None, 2200),
            "map": pa.array(
                column([("a", "b"), ("key", TOKEN)], [("a", "b")], 2300),
                pa.map_(pa.string(), pa.string()),
            ),
            "pair": pa.array(column(["a", TOKEN], ["a", "b"], 2400), pa.list_(pa.string(), 2)),
            "label": pa.array(column(TOKEN, "common", 2500)).dictionary_encode(),
            "image": column({"bytes": TOKEN.encode(), "path": None}, None, 2600),
            "fixed": pa.array(column(TOKEN.encode(), None, 2700), pa.binary(len(TOKEN))),
            "a.b": column(TOKEN, "x", 2800),
            "a": column(TOKEN, "x", 2900),
            "number": list(range(count)),
        }
    )
    expected = {
        "row 2100, column messages.content",
        "row 2200, column deep",
        "row 2300, column map.value",
        "row 2400, column pair",
        "dictionary entry 1, column label",
        "row 2600, column image.bytes",
        "row 2700, column fixed",
        'row 2800, column "a.b"',
        "row 2900, column a",
    }
    compressed = io.BytesIO()
    feather.write_feather(table, compressed, compression="lz4", chunksize=1100)
    for content in (
        _parquet(table, row_group_size=1300, compression="zstd"),
        _parquet(table, use_dictionary=False, compression="none"),
        _arrow_stream(table),
        compressed.getvalue(),
    ):
        result = _scan(content)
        assert {match.position for match in result.matches} == expected
        assert len(result.matches) == len(expected)
        assert result.not_scanned == ()


def test_values_next_to_each_other_stay_separate() -> None:
    # Arrow stores strings without a separator.
    table = pa.table({"part": ["user", TOKEN, "name"]})
    assert _places(_scan(_arrow_stream(table))) == [("hugging-face-token", "row 1, column part")]


def test_values_of_two_rows_do_not_form_a_match() -> None:
    table = pa.table({"part": [OTHER[:20], OTHER[20:]]})
    content = _parquet(
        table,
        compression="none",
        use_dictionary=False,
        column_encoding="DELTA_LENGTH_BYTE_ARRAY",
    )
    assert OTHER.encode() in content
    assert _scan(content) == ScanResult((), ())


def test_finds_dictionary_entries_that_no_row_uses() -> None:
    frame = pd.DataFrame({"label": pd.Categorical(["a", TOKEN, "b"] * 1000)})
    kept = frame[frame["label"] != TOKEN].reset_index(drop=True)
    parquet, arrow = io.BytesIO(), io.BytesIO()
    kept.to_parquet(parquet, compression="zstd", row_group_size=900)
    kept.to_feather(arrow, compression="zstd", chunksize=900)
    entry = sorted(["a", TOKEN, "b"]).index(TOKEN)
    expected = [("hugging-face-token", f"dictionary entry {entry}, column label")]
    assert _places(_scan(parquet.getvalue())) == expected
    assert _places(_scan(arrow.getvalue())) == expected


def test_positions_in_a_file_differ() -> None:
    twice = f"{TOKEN} {TOKEN}"
    table = pa.table({"a.b": [twice], "a": [{"b": twice, "b (2)": TOKEN}], "a.b (2)": [TOKEN]})
    expected = [
        'row 0, column "a.b"',
        'row 0, column "a.b" (2)',
        "row 0, column a.b",
        "row 0, column a.b (2)",
        "row 0, column a.b (2) (2)",
        'row 0, column "a.b (2)"',
    ]
    for content in (_parquet(table), _arrow_stream(table)):
        assert [position for _, position in _places(_scan(content))] == expected


def test_finds_secrets_in_schema_and_field_metadata() -> None:
    item = pa.field("item", pa.string(), metadata={"note": TOKEN})
    fields = [pa.field("text", pa.string(), metadata={"key": OTHER}), ("list", pa.list_(item))]
    schema = pa.schema(fields, metadata={"first": TOKEN, "second": TOKEN})
    table = pa.table({"text": ["a"], "list": [["b"]]}, schema=schema)
    expected = {
        ("hugging-face-token", "key-value metadata"),
        ("hugging-face-token", "key-value metadata (2)"),
        ("hugging-face-token", "metadata of column list.item"),
        ("github-token", "metadata of column text"),
    }
    assert set(_places(_scan(_arrow_stream(table)))) == expected
    assert expected - {("hugging-face-token", "metadata of column list.item")} <= set(
        _places(_scan(_parquet(table)))
    )


def test_finds_secrets_in_column_names_and_metadata() -> None:
    table = pa.table({"text": ["a"], f"col {TOKEN}": [OTHER]})
    table = table.replace_schema_metadata({"note": f"made with {SECRETS['slack-token']['bot']}"})
    result = _scan(_parquet(table))
    assert _places(result) == [
        ("hugging-face-token", "name of column col [secret]"),
        ("github-token", "row 0, column col [secret]"),
        ("slack-token", "key-value metadata"),
    ]
    _assert_hidden(result, TOKEN)
    _assert_hidden(result, OTHER)


def _zip(members: dict[str, bytes], compression: int = zipfile.ZIP_STORED) -> bytes:
    target = io.BytesIO()
    with zipfile.ZipFile(target, "w", compression) as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return target.getvalue()


def _encrypted_zip() -> bytes:
    # The standard library cannot write one, but a flag in both headers marks a member.
    content = bytearray(_zip({"data": b"text"}))
    content[6] |= 1
    content[content.index(b"PK\x01\x02") + 8] |= 1
    return bytes(content)


def test_scans_the_comments_of_a_zip() -> None:
    secrets = [str(next(iter(forms.values()))) for forms in list(SECRETS.values())[2:4]]
    target = io.BytesIO()
    with zipfile.ZipFile(target, "w") as archive:
        archive.comment = secrets[0].encode()
        member = zipfile.ZipInfo("data")
        member.comment = secrets[1].encode()
        archive.writestr(member, b"text")
    found = scan_files({"a.zip": target.getvalue()}).matches
    assert {match.position for match in found} == {
        "comment, byte 0",
        "comment of member data, byte 0",
    }


def test_scans_each_stored_member_of_a_zip() -> None:
    members = {
        "token": TOKEN.encode(),
        "gz": gzip.compress(b"text"),
        "table": _parquet(pa.table({"text": ["a", OTHER]}), compression="zstd"),
        "inner": _zip({"last": b"= " + OTHER.encode()}),
        f"x_{TOKEN}": b"text",
        "empty": b"",
        "large": bytes(5_000_000) + TOKEN.encode(),
    }
    result = _scan(_zip(members))
    assert _places(result) == [
        ("hugging-face-token", "member token, byte 0"),
        ("hugging-face-token", "name of member x_[secret]"),
        ("hugging-face-token", "member large, byte 5000000"),
        ("github-token", "member table, row 1, column text"),
        ("github-token", "member inner, member last, byte 2"),
    ]
    assert [entry.kind for entry in result.not_scanned] == ["gzip"]
    _assert_hidden(result, TOKEN)


def test_scans_a_stored_member_with_a_wrong_checksum() -> None:
    # PyTorch can skip the calculation of the checksum.
    content = _zip({"data": TOKEN.encode()})
    checksum = zlib.crc32(TOKEN.encode()).to_bytes(4, "little")
    assert _places(_scan(content.replace(checksum, bytes(4)))) == [
        ("hugging-face-token", "member data, byte 0")
    ]


@pytest.mark.parametrize("level", range(10))
def test_recognizes_every_level_of_zlib(level: int) -> None:
    for text in (b"", b"text", random.Random(level).randbytes(5000)):
        result = _scan(zlib.compress(text, level))
        assert [entry.kind for entry in result.not_scanned] == ["zlib"]


def test_text_that_starts_like_zlib_is_ordinary_text() -> None:
    source = random.Random(3)
    for length in range(1500):
        text = "x^" + "".join(source.choices(string.printable, k=length % 300))
        assert _scan(text.encode()) == ScanResult((), ())


@pytest.mark.parametrize(
    ("kind", "array"),
    [
        ("list_view", pa.array([[TOKEN]], pa.list_view(pa.string()))),
        ("run_end_encoded", pa.RunEndEncodedArray.from_arrays([1], [TOKEN])),
    ],
)
def test_reports_arrow_types_that_it_cannot_decode(kind: str, array: pa.Array) -> None:
    result = _scan(_arrow_stream(pa.table({"column": array})), "a")
    assert result.not_scanned == (NotScanned(f"type {kind} in a table", ("a",)),)
    # The raw bytes still show a value that the file stores without compression.
    assert [match.rule for match in result.matches] == ["hugging-face-token"]


@pytest.mark.parametrize(
    ("kind", "content"),
    [
        ("gzip", gzip.compress(b"text")),
        ("bzip2", bz2.compress(b"text")),
        ("xz", lzma.compress(b"text")),
        ("zlib", zlib.compress(b"text" * 100)),
        ("zstd", pa.compress(b"text", "zstd", asbytes=True)),
        ("lz4", pa.compress(b"text", "lz4", asbytes=True)),
        ("7z", b"7z\xbc\xaf\x27\x1c\x00\x04"),
        ("PDF", b"%PDF-1.7\n"),
        ("encrypted Parquet", b"PARE" + bytes(20) + b"PARE"),
        ("zip with compressed members", _zip({"data": b"text"}, zipfile.ZIP_DEFLATED)),
        ("zip with encrypted members", _encrypted_zip()),
        ("zip that cannot be read", _zip({"data": b"text"})[:-30]),
        ("Parquet that cannot be read", _parquet(pa.table({"a": ["b"]}))[:-20]),
    ],
    # Some contents hold the current time, and parallel test processes need equal names.
    ids=lambda value: value if isinstance(value, str) else "content",
)
def test_reports_files_that_hide_their_text(kind: str, content: bytes) -> None:
    result = scan_files({"b": content, "a": content, "c.txt": b"text"})
    assert result == ScanResult((), (NotScanned(kind, ("a", "b")),))


def test_scans_what_an_ordinary_model_repository_holds() -> None:
    header = json.dumps({"weight": {"dtype": "F32", "shape": [2], "data_offsets": [0, 8]}})
    files = {
        "model.safetensors": len(header).to_bytes(8, "little") + header.encode() + bytes(8),
        "training_args.bin": _zip({"data.pkl": pickle.dumps("text", 2)}),
        "model.gguf": b"GGUF\x03\x00\x00\x00" + bytes(100),
        "tokenizer.json": b'{"model": {"vocab": {"hf_": 1, "sk-": 2, "AKIA": 3}}}',
        "nan.bin": b"\xff" * 64,
        "empty": b"",
        "x.txt": b"x^2 is a square",
    }
    assert scan_files(files) == ScanResult((), ())
    planted = {**files, "training_args.bin": _zip({"data.pkl": pickle.dumps(TOKEN, 2)})}
    result = scan_files(planted)
    assert [match.path for match in result.matches] == ["training_args.bin"]
    assert result.not_scanned == ()


def test_a_damaged_table_does_not_show_its_content() -> None:
    content = bytearray(_parquet(pa.table({f"c {TOKEN}": [OTHER] * 50}), compression="zstd"))
    content[20:60] = bytes(40)
    result = _scan(bytes(content), f"{TOKEN}.parquet")
    assert result.not_scanned == (NotScanned("Parquet that cannot be read", ("[secret].parquet",)),)
    _assert_hidden(result, TOKEN)
    _assert_hidden(result, OTHER)


def test_without_pyarrow_a_table_is_not_scanned(monkeypatch: pytest.MonkeyPatch) -> None:
    content = _parquet(pa.table({"text": [TOKEN]}), compression="zstd")
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    result = scan_files({"a.parquet": content, "b.txt": TOKEN.encode()})
    kind = "Parquet without pyarrow, install mivern-forge[pandas]"
    assert result.not_scanned == (NotScanned(kind, ("a.parquet",)),)
    assert "b.txt" in {match.path for match in result.matches}


def test_a_file_that_cannot_be_read_is_reported(tmp_path: Path) -> None:
    result = scan_files({"gone.txt": tmp_path / f"{TOKEN}.txt"})
    assert result == ScanResult((), (NotScanned("file that cannot be read", ("gone.txt",)),))


def test_the_result_depends_only_on_paths_and_bytes(tmp_path: Path) -> None:
    files = {
        "b.txt": f"{OTHER} {TOKEN}".encode(),
        "a.parquet": _parquet(pa.table({"text": [TOKEN, OTHER]})),
        "c.gz": gzip.compress(TOKEN.encode(), mtime=0),
    }
    for name, content in files.items():
        (tmp_path / name).write_bytes(content)
    result = scan_files(files)
    assert scan_files({name: tmp_path / name for name in reversed(files)}) == result
    label = "looks like a Hugging Face token (hf_...)"
    assert result.matches[0] == SecretMatch(
        "hugging-face-token", label, "a.parquet", "row 0, column text"
    )

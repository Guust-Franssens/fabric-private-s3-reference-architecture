"""Shortened error and log text still passes the secret scan, through the actual secrets-tools cell.

bounded_text masks and then shortens. Each case sweeps the cut across a mask (or a token-like shape) and requires a
result within the limit that the scan accepts, raw and JSON-serialized, without the raw value.
"""

import json

import pytest

from .support import run_flow

RAW = "RAWvalue123"
SECRET = "synthetic-cut-secret-0004"
TOKEN = "eyJhbGciOiJub25lIn0.eyJzdG9yYWdlIjoidGVzdCJ9.c2lnbmF0dXJl"
NAMES = ("X-Amz-Security-Token", "X-Amz-Credential", "X-Amz-Signature", "Signature", "sig")
# (text, raw value it must never show); None where the text holds nothing secret.
SHAPES = (
    *(pytest.param(f"https://b.s3.test/k?{name}={RAW}", RAW, id=f"query-{name}") for name in NAMES),
    *(pytest.param(f"https://b.s3.test/k?a=1&{name}={RAW}", RAW, id=f"and-{name}") for name in NAMES),
    pytest.param(
        f"Authorization: AWS4-HMAC-SHA256 Credential=c, SignedHeaders=host, Signature={RAW}", RAW, id="header"
    ),
    pytest.param(f"Authorization: Bearer {RAW}", RAW, id="bearer"),
    pytest.param(f"token {TOKEN}", TOKEN, id="jwt"),
    pytest.param(f"key {SECRET}", SECRET, id="known-secret"),
    # Not secret, but a cut right after it lets "..." supply the second dot of a JWT shape.
    pytest.param("id eyJabcdefgh.ijklmnop", None, id="jwt-like-text"),
    # Not secret, but a cut right after "Bearer " would leave "Bearer ...".
    pytest.param("token type Bearer (see the docs)", None, id="bearer-word"),
)


def accepted(helpers: dict, text: str) -> bool:
    """The scan accepts the text as written and inside a serialized receipt."""
    try:
        helpers["scan_for_secrets"](text, "the probe")
        helpers["scan_for_secrets"](json.dumps({"error": text}), "the receipt")
    except helpers["SanitizedError"]:
        return False
    return True


@pytest.mark.parametrize("caller", ["bounded_text", "sanitized_error"])
@pytest.mark.parametrize(("shape", "raw"), SHAPES)
def test_every_cut_through_a_mask_passes_the_scan(helpers: dict, caller: str, shape: str, raw: str | None) -> None:
    """Moving the cut across every character of the masked shape never yields text the scan refuses."""
    helpers["remember"](SECRET)
    limit = helpers["MAX_REPORTED_TEXT"]
    shorten = helpers["bounded_text"] if caller == "bounded_text" else lambda text: helpers[caller](OSError(text))
    width = len(helpers["scrub_text"](shape))
    for pad in range(limit - width - 20, limit + 2):
        text = "x" * pad + " " + shape + " " + "y" * limit
        assert accepted(helpers, helpers["scrub_text"](text)), "the uncut masked text must already pass"
        result = shorten(text)
        assert len(result) <= limit, pad
        assert accepted(helpers, result), (pad, result[-40:])
        assert raw is None or raw not in result, pad


@pytest.mark.parametrize("cut", range(5))
def test_onelake_error_cut_near_a_signed_url_keeps_the_receipt(
    make_run, capsys: pytest.CaptureFixture, cut: int
) -> None:
    """The reviewer's reproduction: a OneLake check error cut inside the mask must not block the receipt."""
    namespace = make_run()
    head = namespace["notebookutils"].fs.head
    url = "https://b.s3.test/k?X-Amz-Signature="

    def broken(path: str, max_bytes: int) -> str:
        if "/gold/gd_fct_replenishment/" in path:
            raise OSError("x" * (497 - len(url) - cut) + url + "abc123 " + "y" * 600)
        return head(path, max_bytes)

    namespace["notebookutils"].fs.head = broken
    run_flow(namespace)
    assert len(namespace["exits"]) == 1
    result = json.loads(namespace["exits"][0])["onelake_interop"]["tables"]["gold.gd_fct_replenishment"]
    assert result["status"] == "check_error" and len(result["error_details"]) <= 500
    assert "?X-Amz-Signature=***" in result["error_details"]
    output = capsys.readouterr()
    written = "".join(namespace["notebookutils"].fs.files.values())
    assert "abc123" not in namespace["exits"][0] + output.out + output.err + written

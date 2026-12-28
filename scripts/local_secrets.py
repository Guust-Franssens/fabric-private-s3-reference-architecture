"""
purpose: Store and read lab secrets as DPAPI-encrypted files that only the current Windows user can decrypt.
usage:   imported by scripts.deploy_lab; not a standalone command.

DPAPI is the encryption behind Windows Credential Manager, without its per-user size limit.
Files use CurrentUser scope and no extra entropy, so PowerShell can read them with
[Security.Cryptography.ProtectedData]::Unprotect(bytes, $null, 'CurrentUser').
The standard library is used so the project lock file needs no extra dependency.
"""

from __future__ import annotations

import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import sys
import tempfile

_CRYPTPROTECT_UI_FORBIDDEN = 0x1


class _Blob(ctypes.Structure):  # pylint: disable=too-few-public-methods
    _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]


def _libraries() -> tuple[ctypes.WinDLL, ctypes.WinDLL]:
    if sys.platform != "win32":
        raise RuntimeError("Lab secrets are protected with Windows DPAPI; run this helper on Windows.")
    crypt32 = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    signature = [
        ctypes.POINTER(_Blob),
        wintypes.LPCWSTR,
        ctypes.POINTER(_Blob),
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(_Blob),
    ]
    crypt32.CryptProtectData.argtypes = signature
    crypt32.CryptProtectData.restype = wintypes.BOOL
    crypt32.CryptUnprotectData.argtypes = [
        ctypes.POINTER(_Blob),
        ctypes.POINTER(wintypes.LPWSTR),
        *signature[2:],
    ]
    crypt32.CryptUnprotectData.restype = wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    return crypt32, kernel32


def _transform(data: bytes, *, protect: bool) -> bytes:
    crypt32, kernel32 = _libraries()
    buffer = ctypes.create_string_buffer(data, len(data))
    source = _Blob(cbData=len(data), pbData=ctypes.cast(buffer, ctypes.POINTER(ctypes.c_char)))
    result = _Blob()
    if protect:
        ok = crypt32.CryptProtectData(
            ctypes.byref(source), "lab secret", None, None, None, _CRYPTPROTECT_UI_FORBIDDEN, ctypes.byref(result)
        )
    else:
        ok = crypt32.CryptUnprotectData(
            ctypes.byref(source), None, None, None, None, _CRYPTPROTECT_UI_FORBIDDEN, ctypes.byref(result)
        )
    ctypes.memset(buffer, 0, len(data))
    if not ok:
        raise OSError(ctypes.get_last_error(), "Windows DPAPI could not process the lab secret.")
    try:
        return ctypes.string_at(result.pbData, result.cbData)
    finally:
        ctypes.memset(result.pbData, 0, result.cbData)
        kernel32.LocalFree(result.pbData)


def _protect(data: bytes) -> bytes:
    return _transform(data, protect=True)


def _unprotect(data: bytes) -> bytes:
    return _transform(data, protect=False)


def read_secret(path: Path) -> str | None:
    """Return the decrypted secret, or None when the file does not exist."""
    try:
        encrypted = path.read_bytes()
    except FileNotFoundError:
        return None
    return _unprotect(encrypted).decode("utf-8")


def write_secret(path: Path, value: str) -> None:
    """Encrypt the secret and atomically create or replace its file."""
    encrypted = _protect(value.encode("utf-8"))
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(encrypted)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def delete_secret(path: Path) -> bool:
    """Delete the secret file; return False when it did not exist."""
    try:
        path.unlink()
    except FileNotFoundError:
        return False
    return True

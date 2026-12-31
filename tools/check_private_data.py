"""Refuses what must never be published here: network addresses, e-mail addresses, home directories, keys, captures.

Generic patterns only. Names that would reveal a site are checked by the maintainer with a list kept elsewhere: a list
of private names has no place in a public repository.
"""
import re
import subprocess
import sys

PATTERNS = {
    "IPv4 address": r"\b(?!192\.0\.2\.|127\.0\.0\.1\b|1\.2\.3\.4\b)(?:\d{1,3}\.){3}\d{1,3}\b",
    "e-mail address": r"[\w.+-]+@[\w-]+\.[\w.-]*[a-z]\b",
    "home directory": r"/(?:Users|home)/\w+",
    "private key": r"-----BEGIN [A-Z ]*PRIVATE KEY",
    "token": r"\b(?:gh[pousr]_|github_pat_|pypi-|sk-)[\w-]{16,}",
}
FILES = re.compile(r"\.(?:pcap|pcapng|jsonl|lock|pdf|xlsx?|exe|dll|zip|png|jpe?g)$")

names = subprocess.run(["git", "ls-files", "-co", "--exclude-standard"], capture_output=True, text=True, check=True).stdout.splitlines()
found = [f"{n}: this kind of file is not published here" for n in names if FILES.search(n)]
for n in names:
    try:
        lines = open(n, encoding="utf-8").read().splitlines()
    except UnicodeDecodeError:
        found.append(f"{n}: not a text file")
        continue
    found += [f"{n}:{i}: {what}" for i, line in enumerate(lines, 1) for what, p in PATTERNS.items() if re.search(p, line)]
print("\n".join(found) or f"{len(names)} files, nothing private found")
sys.exit(bool(found))

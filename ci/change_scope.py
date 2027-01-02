import re
import sys


def classify(diff):
    paths = diff.removesuffix(b"\0").split(b"\0")
    docs = rb"(?:README|CHANGELOG|CONTRIBUTING|docs/[A-Za-z0-9_./-]+)\.md|docs/brand/logo-(?:dark|light)\.png"
    if diff.endswith(b"\0") and all(re.fullmatch(docs, path) for path in paths):
        return "docs"
    return "full"


if __name__ == "__main__":
    print(classify(sys.stdin.buffer.read()))

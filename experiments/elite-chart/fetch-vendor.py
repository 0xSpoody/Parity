"""Fetch the pinned public Android benchmark artifacts into ignored local storage."""
import argparse
from hashlib import sha256
from pathlib import Path
from urllib.request import urlopen

ARTIFACTS = {
    "lightweightcharts-5.2.1.aar": (
        "https://repo.maven.apache.org/maven2/com/tradingview/lightweightcharts/5.2.1/",
        "45c33bbb49b702168023e294a91b37ba53ba6e5a6e110f6bb02d930b851e7ef2"),
    "webkit-1.14.0.aar": (
        "https://dl.google.com/dl/android/maven2/androidx/webkit/webkit/1.14.0/",
        "265604786ea1c9679e3f860f7f13072375c141f46db9092ed8ef5ecd599a516d"),
    "gson-2.13.2.jar": (
        "https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.13.2/",
        "dd0ce1b55a3ed2080cb70f9c655850cda86c206862310009dcb5e5c95265a5e0"),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("target/chart-elite/vendor"))
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=True)
    for name, (url, expected) in ARTIFACTS.items():
        target = output / name
        if target.exists() and sha256(target.read_bytes()).hexdigest() == expected:
            print(name, expected)
            continue
        with urlopen(url + name, timeout=15) as reply:
            payload = reply.read(2_000_000)
        if sha256(payload).hexdigest() != expected:
            raise RuntimeError(f"Artifact hash mismatch for {name}")
        target.write_bytes(payload)
        print(name, expected)


if __name__ == "__main__":
    main()

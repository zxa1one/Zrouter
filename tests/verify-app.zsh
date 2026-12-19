#!/bin/zsh
set -euo pipefail
repo="${0:A:h:h}"
app_bundle="${1:-$repo/Zrouter.app}"
target="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$app_bundle")"
if pgrep -x zrouter >/dev/null; then
    print -u2 "请先退出正在运行的 Zrouter。"
    exit 1
fi
plist="$target/Contents/Info.plist"
binary="$target/Contents/MacOS/zrouter"
codesign --verify --deep --strict "$target"
codesign -dv "$target" 2>&1 | rg 'Identifier|Signature|Executable'
test "$(lipo -archs "$binary")" = arm64
file "$binary"
for field in CFBundleName CFBundleIdentifier CFBundleShortVersionString CFBundleExecutable; do
    /usr/libexec/PlistBuddy -c "Print :$field" "$plist"
done
test "$(/usr/libexec/PlistBuddy -c 'Print :CFBundleIdentifier' "$plist")" = com.zrouter.desktop
test -f "$target/Contents/Resources/mascot/README.txt"
test -f "$target/Contents/Resources/companion/README.txt"
if [[ "${ZROUTER_ALLOW_PERSONAL_ASSETS:-0}" != "1" ]]; then
    extra_media="$(find "$target/Contents/Resources/mascot" "$target/Contents/Resources/companion" -type f ! -name 'README.txt' ! -name '.gitkeep')"
    if [[ -n "$extra_media" ]]; then
        print -u2 "公开安装包禁止包含私人立绘/伴随素材："
        print -u2 "$extra_media"
        exit 1
    fi
fi

zrouter_fixture_home="$(mktemp -d "${TMPDIR:-/tmp}/zrouter-launch.XXXXXX")"
python3 - "$zrouter_fixture_home" <<'PY'
from pathlib import Path
from base64 import b64encode
import json, os, sqlite3, sys
root = Path(sys.argv[1])
manifest = root / ".cc-route/backups/zrouter-takeover"
manifest.mkdir(parents=True, mode=0o700)
cc_switch = root / ".cc-switch"
cc_switch.mkdir()
(cc_switch / "cc-switch.db").write_bytes(b"CC Switch data sentinel")
(cc_switch / "settings.json").write_bytes(b'{"owner":"CC Switch"}')
configs = {
    "claude": (".claude/settings.json", b'{ "env": { "KEEP": "original" } }\n'),
    "codex": (".codex/config.toml", b'# original\nmodel = "test"\n'),
    "gemini": (".gemini/.env", b'# original\nGEMINI_API_KEY=isolated-fixture\n'),
}
expected = {}
for app, (relative, original) in configs.items():
    file = root / relative
    file.parent.mkdir()
    file.write_bytes(b"fixture modified during previous run\n")
    (manifest / (app + ".json")).write_text(json.dumps([{
        "path": str(file), "contents": b64encode(original).decode(), "mode": 0o600,
    }]))
    expected[str(file)] = original.decode()
(root / "expected.json").write_text(json.dumps(expected))
db = sqlite3.connect(root / ".cc-route/cc-switch.db")
assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
db.execute("PRAGMA wal_autocheckpoint=0")
db.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
db.execute("INSERT INTO settings VALUES ('zrouter.test-migrated', 'from-legacy-wal')")
db.commit()
# Leave committed data exclusively in the prior version's WAL, like a crash.
os._exit(0)
PY
launch_log="$zrouter_fixture_home/startup.log"
touch "$launch_log"
open -gjn --env "CC_SWITCH_TEST_HOME=$zrouter_fixture_home" --stdout "$launch_log" --stderr "$launch_log" -a "$target"
zrouter_pid=''
cleanup() {
    if [[ -n "$zrouter_pid" ]]; then
        kill "$zrouter_pid" 2>/dev/null || true
    fi
    rm -rf -- "$zrouter_fixture_home"
}
trap cleanup EXIT
for i in {1..60}; do
    zrouter_pid="$(ps -axo pid=,command= | awk -v binary="$binary" 'index($0,binary) && $0 !~ / awk / && !found {print $1; found=1}')"
    if [[ -n "$zrouter_pid" && -f "$zrouter_fixture_home/.zrouter/cc-switch.db" && ! -f "$zrouter_fixture_home/.zrouter/backups/zrouter-takeover/gemini.json" ]]; then
        break
    fi
    sleep 0.25
done
sleep 2
test -n "$zrouter_pid"
kill -0 "$zrouter_pid"
database="$zrouter_fixture_home/.zrouter/cc-switch.db"
listen="$(sqlite3 -readonly "$database" "SELECT listen_address || ':' || listen_port FROM proxy_config WHERE app_type='claude';")"
print -r -- "$listen"
test "$listen" = 127.0.0.1:15722
test "$(sqlite3 -readonly "$database" "SELECT value FROM settings WHERE key='zrouter.test-migrated';")" = from-legacy-wal
test "$(sqlite3 -readonly "$database" "SELECT count(*) FROM pragma_table_info('proxy_request_logs') WHERE name IN ('reasoning_tokens','pricing_known');")" = 2
test "$(sqlite3 -readonly "$database" "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('zrouter_budget_days','zrouter_balances');")" = 2
python3 - "$zrouter_fixture_home" <<'PY'
from pathlib import Path
import json, sys
root = Path(sys.argv[1])
for filename, original in json.loads((root / "expected.json").read_text()).items():
    file = Path(filename)
    assert file.read_bytes() == original.encode(), filename
    assert file.stat().st_mode & 0o777 == 0o600, filename
assert not list((root / ".zrouter/backups/zrouter-takeover").glob("*.json"))
assert not (root / ".cc-route").exists()
cc_switch = root / ".cc-switch"
assert {p.name for p in cc_switch.iterdir()} == {"cc-switch.db", "settings.json"}
assert (cc_switch / "cc-switch.db").read_bytes() == b"CC Switch data sentinel"
assert (cc_switch / "settings.json").read_bytes() == b'{"owner":"CC Switch"}'
print("LaunchServices startup, legacy WAL migration, CC Switch storage isolation, and exact recovery of all three clients passed.")
PY
test ! -s "$launch_log" || tail -15 "$launch_log"
